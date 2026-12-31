//go:build integration

/*
Copyright 2026 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package integration

import (
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// Earlier builds of the module had a chunkProfile field in the thin pool
// entries of LVMVolumeGroup and of the LVMVolumeGroupSet template, and an
// upToDateLVMVolumeGroupsCount field in the status of LVMVolumeGroupSet.
// testdata/crd-with-profile holds the two CRDs of such a build. The objects
// such a build stored keep working under the current CRDs.
var _ = Describe("CRD upgrade from a schema with thin pool profiles", func() {
	It("keeps old objects and their duplicate pool names writable and drops the removed fields on write", func(ctx SpecContext) {
		// A separate API server starts with the stored earlier schemas, so neither
		// the suite's installed CRDs nor randomized spec order can hide the upgrade.
		withProfile := filepath.Join("testdata", "crd-with-profile")
		upgradeEnv := &envtest.Environment{
			CRDDirectoryPaths:     []string{withProfile},
			ErrorIfCRDPathMissing: true,
		}
		cfg, err := upgradeEnv.Start()
		DeferCleanup(func() { Expect(upgradeEnv.Stop()).To(Succeed()) })
		Expect(err).NotTo(HaveOccurred())
		Expect(upgradeEnv.CRDs).To(HaveLen(2))
		scheme := runtime.NewScheme()
		Expect(apiextensionsv1.AddToScheme(scheme)).To(Succeed())
		upgradeClient, err := client.New(cfg, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())

		By("checking that the installed schemas have both fields")
		for _, kind := range upgradeKinds {
			crd := &apiextensionsv1.CustomResourceDefinition{}
			Expect(upgradeClient.Get(ctx, client.ObjectKey{Name: kind.crd}, crd)).To(Succeed())
			Expect(crd.Spec.Names.Kind).To(Equal(kind.kind))
			Expect(crd.Spec.Versions).To(HaveLen(1))
			schema := crd.Spec.Versions[0].Schema.OpenAPIV3Schema
			Expect(schema).NotTo(BeNil())
			pools := schemaAt(*schema, kind.poolsPath)
			Expect(pools.Items).NotTo(BeNil())
			Expect(pools.Items.Schema.Properties).To(HaveKey("chunkProfile"), "%s schema of the earlier build", kind.kind)
			if kind.countsChildren {
				Expect(schema.Properties["status"].Properties).To(HaveKey("upToDateLVMVolumeGroupsCount"))
			}
		}

		// Each kind has a working object, which is updated after the upgrade,
		// and a control object, which is not. Both carry two pool entries of the
		// same name, as an object of an earlier build may, and a profile on each.
		type stored struct {
			kind             upgradeKind
			working, control *unstructured.Unstructured
		}
		var objects []stored
		By("writing objects with both fields under the earlier schemas")
		for _, kind := range upgradeKinds {
			var pair [2]*unstructured.Unstructured
			for i, role := range []string{"working", "control"} {
				obj := kind.object(role)
				Expect(unstructured.SetNestedSlice(obj.Object, poolsWithProfiles(), kind.poolsPath...)).To(Succeed())
				Expect(upgradeClient.Create(ctx, obj)).To(Succeed(), "the earlier schema must accept %s", obj.GetName())
				// The status of a set as the controller of an earlier build
				// wrote it: the removed count and the current one.
				isSet := obj.GetKind() == "LVMVolumeGroupSet"
				if isSet {
					Expect(unstructured.SetNestedField(obj.Object, int64(1), "status", "upToDateLVMVolumeGroupsCount")).To(Succeed())
					Expect(unstructured.SetNestedField(obj.Object, int64(earlierChildCount), "status", "currentLVMVolumeGroupsCount")).To(Succeed())
					Expect(upgradeClient.Status().Update(ctx, obj)).To(Succeed())
				}
				Expect(upgradeClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
				Expect(removedFields(obj, kind)).To(Equal(kind.allFields()), "%s as written", obj.GetName())
				if isSet {
					// Read on the object itself, not through the kind
					// description: the set must carry the removed count
					// whatever the description says.
					Expect(statusCount(obj, "upToDateLVMVolumeGroupsCount")).To(Equal(int64(1)), "%s carries the removed count as written", obj.GetName())
					Expect(statusCount(obj, "currentLVMVolumeGroupsCount")).To(Equal(int64(earlierChildCount)))
				}
				pair[i] = obj
			}
			objects = append(objects, stored{kind, pair[0], pair[1]})
		}
		// The checks below go over the objects written here, so each of the two
		// kinds must be among them.
		var written []string
		for _, o := range objects {
			written = append(written, o.working.GetKind(), o.control.GetKind())
		}
		Expect(written).To(ConsistOf("LVMVolumeGroup", "LVMVolumeGroup", "LVMVolumeGroupSet", "LVMVolumeGroupSet"))

		crds := filepath.Join("..", "..", "..", "..", "crds")
		current := []string{
			filepath.Join(crds, "storage.deckhouse.io_lvmvolumegroups.yaml"),
			filepath.Join(crds, "storage.deckhouse.io_lvmvolumegroupsets.yaml"),
		}
		By("installing the current schemas")
		_, err = envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: current, ErrorIfPathMissing: true})
		Expect(err).NotTo(HaveOccurred())
		for _, o := range objects {
			waitForServedSchema(ctx, upgradeClient, o.kind)
		}

		By("updating the working objects under the current schemas")
		for _, o := range objects {
			obj := o.working
			Expect(upgradeClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			Expect(removedFields(obj, o.kind)).To(Equal(fieldPresence{}), "a read of %s under the current schema shows neither field", obj.GetName())
			pools, found, err := unstructured.NestedSlice(obj.Object, o.kind.poolsPath...)
			Expect(err).NotTo(HaveOccurred())
			Expect(found).To(BeTrue())
			Expect(pools).To(HaveLen(2), "the current schema keeps both entries of the same name")
			Expect(pools[0].(map[string]any)["name"]).To(Equal(pools[1].(map[string]any)["name"]), "the entries of %s, as stored, share their name", obj.GetName())
			// Change the size of an entry: unlike a label edit, this changes the
			// validated list, duplicate names included. The size read must
			// differ from the new one, or the update would not change the list.
			Expect(pools[0].(map[string]any)["size"]).NotTo(Equal(upgradedSize), "the update of %s changes the size it reads", obj.GetName())
			pools[0].(map[string]any)["size"] = upgradedSize
			Expect(unstructured.SetNestedSlice(obj.Object, pools, o.kind.poolsPath...)).To(Succeed())
			Expect(upgradeClient.Update(ctx, obj)).To(Succeed(), "an old object with duplicate pool names must stay writable: %s", obj.GetName())
			isSet := obj.GetKind() == "LVMVolumeGroupSet"
			if isSet {
				// The status write must change what is stored: the count
				// differs from the one the earlier build wrote.
				Expect(statusCount(obj, "currentLVMVolumeGroupsCount")).To(Equal(int64(earlierChildCount)), "%s as read under the current schema", obj.GetName())
				Expect(unstructured.SetNestedField(obj.Object, int64(upgradedChildCount), "status", "currentLVMVolumeGroupsCount")).To(Succeed())
				Expect(upgradeClient.Status().Update(ctx, obj)).To(Succeed())
			}
			Expect(upgradeClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			want := poolsWithProfiles()
			want[0].(map[string]any)["size"] = upgradedSize
			for _, pool := range want {
				delete(pool.(map[string]any), "chunkProfile")
			}
			saved, _, err := unstructured.NestedSlice(obj.Object, o.kind.poolsPath...)
			Expect(err).NotTo(HaveOccurred())
			Expect(saved).To(Equal(want), "the entries are kept as written, without the removed field")
			Expect(removedFields(obj, o.kind)).To(Equal(fieldPresence{}), "%s after the update", obj.GetName())
			if isSet {
				Expect(statusCount(obj, "currentLVMVolumeGroupsCount")).To(Equal(int64(upgradedChildCount)), "the status write of %s reached storage", obj.GetName())
			}
		}

		// What a read under the current schema shows does not tell whether the
		// fields left storage: the API server may only hide them on read. Under
		// the earlier schemas again the control object, not written since,
		// shows them, and the working one does not.
		By("installing the earlier schemas again")
		_, err = envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: []string{withProfile}, ErrorIfPathMissing: true})
		Expect(err).NotTo(HaveOccurred())
		for _, o := range objects {
			waitForServedSchema(ctx, upgradeClient, o.kind)
		}
		for _, o := range objects {
			Expect(upgradeClient.Get(ctx, client.ObjectKeyFromObject(o.working), o.working)).To(Succeed())
			Expect(removedFields(o.working, o.kind)).To(Equal(fieldPresence{}), "the update of %s removed the fields from storage", o.working.GetName())
			Expect(upgradeClient.Get(ctx, client.ObjectKeyFromObject(o.control), o.control)).To(Succeed())
			Expect(removedFields(o.control, o.kind)).To(Equal(o.kind.allFields()), "%s, not written after the upgrade, keeps the fields", o.control.GetName())
		}
		By("checked a working and a control object of each of the two upgraded CRDs, under the current schemas and back")
	})
})

const (
	// upgradedSize is the size the update gives to the first pool entry; the
	// entries as written have other sizes.
	upgradedSize = "35%"
	// earlierChildCount is the current count of a set as the earlier build
	// wrote it, upgradedChildCount the one the status write after the upgrade
	// stores.
	earlierChildCount  = 1
	upgradedChildCount = 2
)

// statusCount is a count in the status of a raw object; the count must be
// there.
func statusCount(obj *unstructured.Unstructured, field string) int64 {
	GinkgoHelper()
	count, found, err := unstructured.NestedInt64(obj.Object, "status", field)
	Expect(err).NotTo(HaveOccurred())
	Expect(found).To(BeTrue(), "%s has status.%s", obj.GetName(), field)
	return count
}

type upgradeKind struct {
	kind, crd      string
	poolsPath      []string
	countsChildren bool
}

var upgradeKinds = []upgradeKind{
	{kind: "LVMVolumeGroup", crd: "lvmvolumegroups.storage.deckhouse.io", poolsPath: []string{"spec", "thinPools"}},
	{kind: "LVMVolumeGroupSet", crd: "lvmvolumegroupsets.storage.deckhouse.io", poolsPath: []string{"spec", "lvmVolumeGroupTemplate", "thinPools"}, countsChildren: true},
}

func (k upgradeKind) object(role string) *unstructured.Unstructured {
	template := map[string]any{
		"actualVGNameOnTheNode": "vg-data",
		"type":                  "Local",
		"blockDeviceSelector":   map[string]any{"matchLabels": map[string]any{"storage": "test"}},
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.deckhouse.io/v1alpha1",
		"kind":       k.kind,
		"metadata":   map[string]any{"name": "upgrade-" + role},
	}}
	if k.kind == "LVMVolumeGroup" {
		template["local"] = map[string]any{"nodeName": "node-0"}
		obj.Object["spec"] = template
		return obj
	}
	obj.Object["spec"] = map[string]any{
		"strategy":               "PerNode",
		"nodeSelector":           map[string]any{"matchLabels": map[string]any{"storage": "test"}},
		"lvmVolumeGroupTemplate": template,
	}
	return obj
}

// allFields is what an object of the kind carries when an earlier build
// wrote both removed fields.
func (k upgradeKind) allFields() fieldPresence {
	return fieldPresence{profiles: 2, count: k.countsChildren}
}

// poolsWithProfiles are two entries of the same name, each with a profile.
func poolsWithProfiles() []any {
	return []any{
		map[string]any{"name": "pool-data", "size": "25%", "allocationLimit": "150%", "chunkProfile": "Snapshots"},
		map[string]any{"name": "pool-data", "size": "30%", "allocationLimit": "150%", "chunkProfile": "Capacity"},
	}
}

func schemaAt(schema apiextensionsv1.JSONSchemaProps, path []string) apiextensionsv1.JSONSchemaProps {
	GinkgoHelper()
	for _, field := range path {
		Expect(schema.Properties).To(HaveKey(field))
		schema = schema.Properties[field]
	}
	return schema
}

// fieldPresence is what a raw object carries of the removed fields: how many
// of its pool entries have chunkProfile, and whether its status has
// upToDateLVMVolumeGroupsCount.
type fieldPresence struct {
	profiles int
	count    bool
}

func removedFields(obj *unstructured.Unstructured, kind upgradeKind) fieldPresence {
	GinkgoHelper()
	var presence fieldPresence
	pools, _, err := unstructured.NestedSlice(obj.Object, kind.poolsPath...)
	Expect(err).NotTo(HaveOccurred())
	for _, pool := range pools {
		if _, found := pool.(map[string]any)["chunkProfile"]; found {
			presence.profiles++
		}
	}
	_, presence.count, err = unstructured.NestedFieldNoCopy(obj.Object, "status", "upToDateLVMVolumeGroupsCount")
	Expect(err).NotTo(HaveOccurred())
	return presence
}

// waitForServedSchema waits until the API handler of the kind serves the
// schema installed for it, for each removed field: CRD discovery can already
// succeed while the handler still serves the previous schema, and a read under
// it would give a stale answer. What the handler has to keep of the fields is
// read from the installed CRD, not assumed, so a schema that keeps a field the
// current one should not have passes here and fails the checks that follow.
// The probes touch none of the objects under test: a dry-run creation of an
// object of the kind with one pool entry and its profile, and for the set a
// dry-run status write of the count to a probe set of its own.
func waitForServedSchema(ctx SpecContext, cl client.Client, kind upgradeKind) {
	GinkgoHelper()
	crd := &apiextensionsv1.CustomResourceDefinition{}
	Expect(cl.Get(ctx, client.ObjectKey{Name: kind.crd}, crd)).To(Succeed())
	Expect(crd.Spec.Versions).To(HaveLen(1))
	schema := crd.Spec.Versions[0].Schema.OpenAPIV3Schema
	Expect(schema).NotTo(BeNil())
	var want fieldPresence
	if _, found := schemaAt(*schema, kind.poolsPath).Items.Schema.Properties["chunkProfile"]; found {
		want.profiles = 1
	}
	var probeSet *unstructured.Unstructured
	if kind.countsChildren {
		_, want.count = schema.Properties["status"].Properties["upToDateLVMVolumeGroupsCount"]
		probeSet = kind.object("probe")
		probeSet.SetName("")
		probeSet.SetGenerateName("upgrade-probe-")
		Expect(cl.Create(ctx, probeSet)).To(Succeed())
		defer func() { Expect(cl.Delete(ctx, probeSet)).To(Succeed()) }()
	}
	Eventually(func(g Gomega) {
		obj := kind.object("probe")
		obj.SetName("")
		obj.SetGenerateName("upgrade-probe-")
		pools := []any{map[string]any{"name": "pool-probe", "size": "25%", "allocationLimit": "150%", "chunkProfile": "Snapshots"}}
		g.Expect(unstructured.SetNestedSlice(obj.Object, pools, kind.poolsPath...)).To(Succeed())
		g.Expect(cl.Create(ctx, obj, client.DryRunAll)).To(Succeed())
		got := fieldPresence{profiles: removedFields(obj, kind).profiles}
		if probeSet != nil {
			status := probeSet.DeepCopy()
			g.Expect(cl.Get(ctx, client.ObjectKeyFromObject(status), status)).To(Succeed())
			g.Expect(unstructured.SetNestedField(status.Object, int64(1), "status", "upToDateLVMVolumeGroupsCount")).To(Succeed())
			g.Expect(cl.Status().Update(ctx, status, client.DryRunAll)).To(Succeed())
			got.count = removedFields(status, kind).count
		}
		g.Expect(got).To(Equal(want), "%s handler", kind.kind)
	}).WithTimeout(10 * time.Second).Should(Succeed())
}
