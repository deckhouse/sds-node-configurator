/*
Copyright 2025 Flant JSC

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

package cache

import (
	"bytes"
	"fmt"
	"iter"
	"maps"
	"reflect"
	"sync"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

const (
	lvcount = 50

	placeholderScansToExpire = 2
)

type Cache struct {
	m                 sync.RWMutex
	devices           []internal.Device
	deviceErrs        bytes.Buffer
	devicesIncomplete bool
	pvs               []internal.PVData
	pvsErrs           bytes.Buffer
	vgs               []internal.VGData
	vgsErrs           bytes.Buffer
	lvs               map[string]*LVData
	lvsErrs           bytes.Buffer
	// managedVGs contains VG names from LVMVolumeGroup resources on this node
	managedVGs map[string]struct{}
}

type LVData struct {
	Data  internal.LVData
	Exist bool

	unseenScans int
}

func New() *Cache {
	return &Cache{
		lvs: make(map[string]*LVData, lvcount),
	}
}

func (c *Cache) StoreDevices(devices []internal.Device, stdErr bytes.Buffer) {
	c.StoreDeviceScan(devices, stdErr, false)
}

func (c *Cache) StoreDeviceScan(devices []internal.Device, stdErr bytes.Buffer, incomplete bool) {
	c.m.Lock()
	defer c.m.Unlock()

	c.devices = devices
	c.deviceErrs = stdErr
	c.devicesIncomplete = incomplete
}

func (c *Cache) GetDevices() ([]internal.Device, bytes.Buffer) {
	devices, errs, _ := c.GetDeviceScan()
	return devices, errs
}

// GetDeviceScan returns the absence guard from the same scan as the devices.
func (c *Cache) GetDeviceScan() ([]internal.Device, bytes.Buffer, bool) {
	c.m.RLock()
	defer c.m.RUnlock()

	dst := make([]internal.Device, len(c.devices))
	copy(dst, c.devices)

	return dst, c.deviceErrs, c.devicesIncomplete
}

func (c *Cache) DevicesIncomplete() bool {
	c.m.RLock()
	defer c.m.RUnlock()
	return c.devicesIncomplete
}

func (c *Cache) StorePVs(pvs []internal.PVData, stdErr bytes.Buffer) {
	c.m.Lock()
	defer c.m.Unlock()

	c.pvs = pvs
	c.pvsErrs = stdErr
}

func (c *Cache) GetPVs() ([]internal.PVData, bytes.Buffer) {
	c.m.RLock()
	defer c.m.RUnlock()

	dst := make([]internal.PVData, len(c.pvs))
	copy(dst, c.pvs)

	return dst, c.pvsErrs
}

func (c *Cache) StoreVGs(vgs []internal.VGData, stdErr bytes.Buffer) {
	c.m.Lock()
	defer c.m.Unlock()

	c.vgs = vgs
	c.vgsErrs = stdErr
}

func (c *Cache) GetVGs() ([]internal.VGData, bytes.Buffer) {
	c.m.RLock()
	defer c.m.RUnlock()

	dst := make([]internal.VGData, len(c.vgs))
	copy(dst, c.vgs)

	return dst, c.vgsErrs
}

func (c *Cache) StoreLVs(lvs []internal.LVData, stdErr bytes.Buffer) {
	lvsOnNode := make(map[string]internal.LVData, len(lvs))
	for _, lv := range lvs {
		lvsOnNode[c.configureLVKey(lv.VGName, lv.LVName)] = lv
	}

	c.m.Lock()
	defer c.m.Unlock()

	for k, lv := range lvsOnNode {
		if cachedLV, exist := c.lvs[k]; !exist || cachedLV.Exist {
			c.lvs[k] = &LVData{
				Data:  lv,
				Exist: true,
			}
		}
	}

	for key, lv := range c.lvs {
		if _, exist := lvsOnNode[key]; exist {
			continue
		}

		if lv.Exist && reflect.ValueOf(lv.Data).IsZero() {
			lv.unseenScans++
			if lv.unseenScans < placeholderScansToExpire {
				continue
			}
		}

		delete(c.lvs, key)
	}

	c.lvsErrs = stdErr
}

func (c *Cache) GetLVs() ([]internal.LVData, bytes.Buffer) {
	c.m.RLock()
	defer c.m.RUnlock()

	dst := make([]internal.LVData, 0, len(c.lvs))
	for _, lv := range c.lvs {
		dst = append(dst, lv.Data)
	}

	return dst, c.lvsErrs
}

// FindLV returns a copy of the cached LV, so that a caller reading it does not
// race with MarkLVAsRemoved and StoreLVs, which change the cached entry.
func (c *Cache) FindLV(vgName, lvName string) *LVData {
	c.m.RLock()
	defer c.m.RUnlock()

	lv := c.lvs[c.configureLVKey(vgName, lvName)]
	if lv == nil {
		return nil
	}
	found := *lv
	return &found
}

func (c *Cache) AddLV(vgName, lvName string) {
	c.m.Lock()
	defer c.m.Unlock()
	c.lvs[c.configureLVKey(vgName, lvName)] = &LVData{
		Data:  internal.LVData{},
		Exist: true,
	}
}

// MarkLVAsRemoved marks the LV as removed, if the cache still has it: a scan
// that ran after the lvremove has already dropped it.
// SetLVTags records tags the agent has just written, ahead of the next scan.
func (c *Cache) SetLVTags(vgName, lvName, tags string) {
	c.m.Lock()
	defer c.m.Unlock()

	if lv := c.lvs[c.configureLVKey(vgName, lvName)]; lv != nil && lv.Data.LVName != "" {
		lv.Data.LvTags = tags
	}
}

func (c *Cache) MarkLVAsRemoved(vgName, lvName string) {
	c.m.Lock()
	defer c.m.Unlock()

	if lv := c.lvs[c.configureLVKey(vgName, lvName)]; lv != nil {
		lv.Exist = false
	}
}

// RemoveVG drops a Volume Group the agent has just removed from the node, with
// its Physical Volumes, so that the next pass does not take it for a live one
// before a scan notices. A scan that was already running may bring it back until
// the one after it.
func (c *Cache) RemoveVG(vgUUID string) {
	if vgUUID == "" {
		return
	}

	c.m.Lock()
	defer c.m.Unlock()

	vgs := make([]internal.VGData, 0, len(c.vgs))
	for _, vg := range c.vgs {
		if vg.VGUUID != vgUUID {
			vgs = append(vgs, vg)
		}
	}
	c.vgs = vgs

	pvs := make([]internal.PVData, 0, len(c.pvs))
	for _, pv := range c.pvs {
		if pv.VGUuid != vgUUID {
			pvs = append(pvs, pv)
		}
	}
	c.pvs = pvs
}

func (c *Cache) FindVG(vgName string) *internal.VGData {
	c.m.RLock()
	defer c.m.RUnlock()

	for _, vg := range c.vgs {
		if vg.VGName == vgName {
			return &vg
		}
	}

	return nil
}

func (c *Cache) FindThinPoolMappers(thinLvData *LVData) (tpool, poolMetadataMapper string, err error) {
	if thinLvData.Data.PoolName == "" {
		return "", "", fmt.Errorf("pool name is empty")
	}

	c.m.RLock()
	defer c.m.RUnlock()

	poolLv := c.lvs[c.configureLVKey(thinLvData.Data.VGName, thinLvData.Data.PoolName)]
	if poolLv == nil {
		return "", "", fmt.Errorf("can't find pool %s", thinLvData.Data.PoolName)
	}

	tpool = fmt.Sprintf("%s-tpool", poolLv.Data.LVDmPath)

	if poolLv.Data.MetadataLv == "" {
		return "", "", fmt.Errorf("metadata name is empty for pool %s", thinLvData.Data.PoolName)
	}

	metaLv := c.lvs[c.configureLVKey(thinLvData.Data.VGName, poolLv.Data.MetadataLv)]
	if metaLv == nil {
		return "", "", fmt.Errorf("can't find metadata %s", poolLv.Data.MetadataLv)
	}

	return tpool, metaLv.Data.LVDmPath, nil
}

func (c *Cache) PrintTheCache(log logger.Logger) {
	c.m.RLock()
	defer c.m.RUnlock()

	log.Trace("*****************CACHE BEGIN*****************")
	log.Trace("[Devices BEGIN]")
	for _, d := range c.devices {
		log.Trace(fmt.Sprintf("     Device Name: %s, size: %s, fsType: %s, serial: %s, wwn: %s", d.Name, d.Size.String(), d.FSType, d.Serial, d.Wwn))
	}
	log.Trace("[ERRS]")
	log.Trace(c.deviceErrs.String())
	log.Trace("[Devices ENDS]")
	log.Trace("[PVs BEGIN]")
	for _, pv := range c.pvs {
		log.Trace(fmt.Sprintf("     PV Name: %s, VG Name: %s, size: %s, vgTags: %s", pv.PVName, pv.VGName, pv.PVSize.String(), pv.VGTags))
	}
	log.Trace("[ERRS]")
	log.Trace(c.pvsErrs.String())
	log.Trace("[PVs ENDS]")
	log.Trace("[VGs BEGIN]")
	for _, vg := range c.vgs {
		log.Trace(fmt.Sprintf("     VG Name: %s, size: %s, free: %s, vgTags: %s", vg.VGName, vg.VGSize.String(), vg.VGFree.String(), vg.VGTags))
	}
	log.Trace("[ERRS]")
	log.Trace(c.vgsErrs.String())
	log.Trace("[VGs ENDS]")
	log.Trace("[LVs BEGIN]")

	for key, lv := range c.lvs {
		lvData := lv.Data
		log.Trace(fmt.Sprintf("     Key: %s, Exist: %t, Data Name: %s, VG name: %s, size: %s, tags: %s, attr: %s, pool: %s", key, lv.Exist, lvData.LVName, lvData.VGName, lvData.LVSize.String(), lvData.LvTags, lvData.LVAttr, lvData.PoolName))
	}

	log.Trace("[ERRS]")
	log.Trace(c.lvsErrs.String())
	log.Trace("[LVs ENDS]")
	log.Trace("*****************CACHE ENDS*****************")
}

func (c *Cache) configureLVKey(vgName, lvName string) string {
	return fmt.Sprintf("%s/%s", vgName, lvName)
}

// StoreManagedVGs stores the set of VG names that are managed by LVMVolumeGroup resources on this node.
// It accepts an iterator over VG names to avoid unnecessary allocations.
func (c *Cache) StoreManagedVGs(vgNames iter.Seq[string]) {
	c.m.Lock()
	defer c.m.Unlock()

	c.managedVGs = make(map[string]struct{})
	for name := range vgNames {
		c.managedVGs[name] = struct{}{}
	}
}

// GetManagedVGs returns the set of VG names that are managed by LVMVolumeGroup resources
func (c *Cache) GetManagedVGs() map[string]struct{} {
	c.m.RLock()
	defer c.m.RUnlock()

	if c.managedVGs == nil {
		return make(map[string]struct{})
	}

	return maps.Clone(c.managedVGs)
}
