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

package thinpoolusage

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestStoreCopiesChunkSize(t *testing.T) {
	chunk := resource.MustParse("128Ki")
	chunk.AsDec()
	key := PoolKey{VG: "vg", Pool: "pool"}
	pass := Pass{Pools: map[PoolKey]Pool{key: {LV: internal.LVData{ChunkSize: chunk}, Volumes: map[string]Volume{"v": {LV: internal.LVData{ChunkSize: chunk}}}}}}
	store := &Store{}
	store.put(pass, true)
	pool := pass.Pools[key]
	pool.LV.ChunkSize.Add(resource.MustParse("128Ki"))
	if got := store.Latest().Pools[key].LV.ChunkSize; got.Value() != 128<<10 {
		t.Fatalf("source chunk changed stored pool: %s", got.String())
	}
	latest := store.Latest()
	volume := latest.Pools[key].Volumes["v"]
	volume.LV.ChunkSize.Add(resource.MustParse("128Ki"))
	if got := store.Completed().Pools[key].Volumes["v"].LV.ChunkSize; got.Value() != 128<<10 {
		t.Fatalf("borrowed chunk changed completed volume: %s", got.String())
	}
}
