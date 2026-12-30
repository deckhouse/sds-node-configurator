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

package bd

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// On arrays with an extended NAA identifier, ID_WWN alone can name the
// array. Only ID_WWN_WITH_EXTENSION identifies a LUN, even if only one
// of the array's LUNs happens to be visible on this pass.
func completeWWN(wwn, wwid string) string {
	if len(wwid) == 33 && strings.HasPrefix(wwid, "36") && len(strings.TrimPrefix(wwn, "0x")) != 32 {
		return ""
	}
	return wwn
}

func legacyClaims(old v1alpha1.BlockDevice, candidates []internal.BlockDeviceCandidate, maps []int) (matches, uncertain []int) {
	s := old.Status
	var reusedPaths []int
	for _, i := range maps {
		c := &candidates[i]
		if (c.Type != s.Type && s.Type != "dm") || c.PartUUID != s.PartUUID {
			continue
		}
		wwn, previous := completeWWN(c.GetWWN(), c.MultipathWWID), completeWWN(s.Wwn, c.MultipathWWID)
		sameWWN := wwn != "" && wwn == previous
		samePV := c.PVUuid != "" && c.PVUuid == s.PVUuid
		differentWWN := wwn != "" && previous != "" && !sameWWN
		differentPV := c.PVUuid != "" && s.PVUuid != "" && !samePV
		if pinned := old.Annotations[internal.MultipathWWIDAnnotation]; pinned != "" {
			switch {
			case pinned == c.MultipathWWID:
				matches = append(matches, i)
			case samePV || sameWWN:
				uncertain = append(uncertain, i)
			case s.Path == c.Path:
				reusedPaths = append(reusedPaths, i)
			}
			continue
		}
		switch {
		case sameWWN && differentPV, samePV && differentWWN:
			uncertain = append(uncertain, i)
		case sameWWN || samePV:
			matches = append(matches, i)
		case s.Consumable && s.Path == c.Path && (differentWWN || differentPV):
			reusedPaths = append(reusedPaths, i)
		case !differentWWN && !differentPV && (s.Path == c.Path || (s.Serial != "" && s.Serial == c.GetSerial()) || old.Name == legacyMultipathName(*c)):
			uncertain = append(uncertain, i)
		}
	}
	// A second map can take the previous alias while the original is
	// still present under a different one. Only the identity follows it.
	if len(matches) == 0 {
		uncertain = append(uncertain, reusedPaths...)
	}
	return matches, uncertain
}

// resolveMultipathNames decides all claims against one snapshot, before
// the first write. Neither scan order nor a newly created sibling can
// decide which LUN keeps a legacy name.
func (d *Discoverer) resolveMultipathNames(ctx context.Context, candidates []internal.BlockDeviceCandidate, existing map[string]v1alpha1.BlockDevice, unresolved bool) bool {
	byName := make(map[string][]int)
	var maps []int
	for i, c := range candidates {
		// During a sysfs outage only refresh an existing ordinary dm with
		// the same path and ordinary name. Never publish a guessed name.
		if old := existing[c.Name]; c.DMIdentityUnresolved && (old.Status.Type != "dm" || old.Status.Path != c.Path || old.Annotations[internal.MultipathWWIDAnnotation] != "") {
			candidates[i].Name = ""
			continue
		}
		byName[c.Name] = append(byName[c.Name], i)
		if c.MultipathWWID != "" {
			maps = append(maps, i)
		}
	}
	blocked := make(map[int]bool)
	keep := make(map[int]string)
	protect := make(map[string]bool)
	refuse := func(name, reason string, indices []int) {
		var ids []string
		for _, i := range indices {
			blocked[i] = true
			ids = append(ids, candidates[i].MultipathWWID)
		}
		protect[name] = true
		message := fmt.Sprintf("cannot assign BlockDevice %s: %s; WWIDs: %s", name, reason, strings.Join(ids, ", "))
		d.log.Warn(message)
		if old, ok := existing[name]; ok && d.cfg.Recorder != nil {
			d.cfg.Recorder.Eventf(&old, nil, corev1.EventTypeWarning, "MultipathIdentityConflict", "DiscoverBlockDevice", "%s", message)
		}
	}
	for name, indices := range byName {
		if len(indices) > 1 && strings.HasPrefix(name, internal.MultipathNamePrefix) {
			refuse(name, "multiple maps with the same identity", indices)
		}
		if pinned := existing[name].Annotations[internal.MultipathWWIDAnnotation]; pinned != "" && candidates[indices[0]].MultipathWWID == "" {
			refuse(name, "non-multipath device conflicts with pinned WWID "+pinned, indices)
		}
	}

	retire := make(map[string][]int)
	for name, old := range existing {
		s := old.Status
		if s.NodeName != d.cfg.NodeName || (s.Type != internal.MultiPathType && s.Type != "dm" && s.Type != internal.PartType) {
			continue
		}
		if strings.HasPrefix(name, internal.MultipathNamePrefix) {
			continue
		}
		matches, uncertain := legacyClaims(old, candidates, maps)
		claims := slices.Concat(matches, uncertain)
		if len(claims) == 0 {
			continue
		}
		if len(byName[name]) != 0 {
			refuse(name, "also claimed by a non-multipath device", append(claims, byName[name]...))
			continue
		}
		pinned := old.Annotations[internal.MultipathWWIDAnnotation]
		if pinned != "" && len(uncertain) != 0 {
			refuse(name, "conflict with pinned WWID "+pinned, claims)
			continue
		}
		if len(matches) != 1 || len(uncertain) != 0 {
			if !unresolved && s.Consumable && !slices.ContainsFunc(claims, func(i int) bool { return !candidates[i].Consumable }) {
				retire[name] = claims
			} else {
				refuse(name, fmt.Sprintf("ambiguous legacy identity (WWN %q, PV %q)", s.Wwn, s.PVUuid), claims)
			}
			continue
		}
		i := matches[0]
		if previous := keep[i]; previous != "" {
			protect[previous] = true
			refuse(name, "also matches "+previous, matches)
			continue
		}
		if _, found := existing[candidates[i].Name]; found || !old.DeletionTimestamp.IsZero() {
			refuse(name, "legacy object is terminating or a WWID-based object already exists", claims)
		} else {
			keep[i] = name
		}
	}
	for name, claims := range retire {
		old := existing[name]
		if slices.ContainsFunc(claims, func(i int) bool { return blocked[i] || candidates[i].SCSITargetUnresolved }) {
			refuse(old.Name, "replacement is not ready", claims)
			continue
		}
		d.warnLostMetadata(old, candidates[claims[0]])
		if err := d.retireMultipathDevice(ctx, &old); err != nil {
			refuse(old.Name, err.Error(), claims)
		}
		delete(existing, old.Name)
	}
	for i := range candidates {
		c := &candidates[i]
		if blocked[i] {
			protect[c.Name] = true
			protect[keep[i]] = true
			c.Name = ""
		} else if keep[i] != "" {
			c.Name = keep[i]
			byName[c.Name] = []int{i}
		}
	}
	// Do not mark an ambiguous object Missing, collect it, or let the
	// generic legacy fallback claim it by path or serial.
	for name := range protect {
		delete(existing, name)
	}
	if unresolved {
		// An alias can change during the outage. A path comparison cannot
		// distinguish an absent map from the one whose WWID we failed to read.
		for name, old := range existing {
			if old.Status.NodeName == d.cfg.NodeName && len(byName[name]) == 0 && internal.MayBeMultipath(old) {
				d.log.Warn(fmt.Sprintf("deferring cleanup of BlockDevice %s until all multipath identities are known", name))
				delete(existing, name)
			}
		}
	}
	return len(blocked) != 0
}

func (d *Discoverer) warnLostMetadata(old v1alpha1.BlockDevice, c internal.BlockDeviceCandidate) {
	labels := maps.Clone(old.Labels)
	for key := range c.AsAPIBlockDevice().Labels {
		delete(labels, key)
	}
	annotations := maps.Clone(old.Annotations)
	delete(annotations, internal.MultipathWWIDAnnotation)
	delete(annotations, v1alpha1.NodeMissingSinceAnnotation)
	var owners []string
	for _, owner := range old.OwnerReferences {
		owners = append(owners, owner.Kind+"/"+owner.Name)
	}
	if len(labels)+len(annotations)+len(owners) > 0 {
		d.log.Warn(fmt.Sprintf("deleting unidentified free BlockDevice %s without copying labels %v, annotations %v, owners %v",
			old.Name, slices.Sorted(maps.Keys(labels)), slices.Sorted(maps.Keys(annotations)), owners))
	}
}

func (d *Discoverer) retireMultipathDevice(ctx context.Context, old *v1alpha1.BlockDevice) error {
	if old.DeletionTimestamp.IsZero() {
		if err := d.deleteAPIBlockDevice(ctx, old); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("cannot retire the old consumable device: %w", err)
		}
	}
	err := d.cfg.APIReader.Get(ctx, client.ObjectKeyFromObject(old), &v1alpha1.BlockDevice{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot verify deletion: %w", err)
	}
	return fmt.Errorf("waiting for the old consumable device to disappear")
}
