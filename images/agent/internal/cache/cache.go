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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

const (
	lvcount = 50

	placeholderScansToExpire = 2
)

// Cache holds the scanner's view of the node's block devices and LVM objects.
//
// Every field is guarded by m, and nothing the cache holds is ever handed out:
// the Store* methods copy what they are given, and the Get*, Find* and *Snapshot
// methods return copies. A caller may therefore keep and change what it received
// without synchronization. Copies include the resource.Quantity values, whose
// String and AsDec methods write to their receiver, so a shallow copy of a
// struct that holds a Quantity is not an independent one.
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
	// vgsReadAt and lvsReadAt hold, by the name of a Volume Group, when the
	// row of the group and its volumes the cache holds were read. A read is
	// stored only when it is not older than what the cache holds of the
	// group: the scanner and the readback after a command both write here,
	// and a scan that read the group before a command and is stored after
	// the readback must not bring back what the command changed.
	vgsReadAt, lvsReadAt map[string]time.Time
	// scannedAt is when the lvs of the latest full scan stored started
	// (StoreLVsReadAt); a readback after a command does not change it.
	scannedAt time.Time
	// onScanned, when set, is called after a full scan of the volumes is
	// stored (NotifyLVsScanned).
	onScanned func()
	// outdated holds, by the name of a Volume Group, the end of a command that
	// changed the group: until a row and volumes read after it are stored,
	// readers find the group Outdated.
	outdated map[string]time.Time
}

// LVData is an observation of one logical volume in the cache. It is a copy:
// it does not change when the cache does, and changing it does not change the
// cache.
type LVData struct {
	Data  internal.LVData
	Exist bool

	unseenScans int
}

func New() *Cache {
	return &Cache{
		lvs:       make(map[string]*LVData, lvcount),
		vgsReadAt: map[string]time.Time{},
		lvsReadAt: map[string]time.Time{},
		outdated:  map[string]time.Time{},
	}
}

func (c *Cache) StoreDevices(devices []internal.Device, stdErr bytes.Buffer) {
	c.StoreDeviceScan(devices, stdErr, false)
}

func (c *Cache) StoreDeviceScan(devices []internal.Device, stdErr bytes.Buffer, incomplete bool) {
	c.m.Lock()
	defer c.m.Unlock()
	c.devices = cloneDevices(devices)
	c.deviceErrs = cloneBuffer(stdErr)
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

	return cloneDevices(c.devices), cloneBuffer(c.deviceErrs), c.devicesIncomplete
}

func (c *Cache) DevicesIncomplete() bool {
	c.m.RLock()
	defer c.m.RUnlock()
	return c.devicesIncomplete
}

func (c *Cache) StorePVs(pvs []internal.PVData, stdErr bytes.Buffer) {
	c.m.Lock()
	defer c.m.Unlock()
	c.pvs = clonePVs(pvs)
	c.pvsErrs = cloneBuffer(stdErr)
}

func (c *Cache) GetPVs() ([]internal.PVData, bytes.Buffer) {
	c.m.RLock()
	defer c.m.RUnlock()

	return clonePVs(c.pvs), cloneBuffer(c.pvsErrs)
}

// StoreVGs stores the Volume Groups as a list read now (StoreVGsReadAt).
func (c *Cache) StoreVGs(vgs []internal.VGData, stdErr bytes.Buffer) {
	c.StoreVGsReadAt(vgs, stdErr, time.Now())
}

// StoreVGsReadAt stores the list of the Volume Groups of the node a scan read
// at at. The row of a group the cache holds from a later read stays as it is,
// whether or not the list has the group: the scan read before that read.
func (c *Cache) StoreVGsReadAt(vgs []internal.VGData, stdErr bytes.Buffer, at time.Time) {
	c.m.Lock()
	defer c.m.Unlock()
	later := func(name string) bool { return c.vgsReadAt[name].After(at) }
	next := make([]internal.VGData, 0, len(vgs))
	readAt := map[string]time.Time{}
	for _, vg := range vgs {
		if !later(vg.VGName) {
			next = append(next, cloneVGData(vg))
			readAt[vg.VGName] = at
		}
	}
	for _, vg := range c.vgs {
		if later(vg.VGName) {
			next = append(next, vg)
			readAt[vg.VGName] = c.vgsReadAt[vg.VGName]
		}
	}
	c.vgs = next
	c.vgsReadAt = readAt
	c.vgsErrs = cloneBuffer(stdErr)
	for name := range c.outdated {
		if _, held := readAt[name]; !held {
			delete(c.outdated, name)
		}
	}
	c.settleOutdated()
}

func (c *Cache) GetVGs() ([]internal.VGData, bytes.Buffer) {
	c.m.RLock()
	defer c.m.RUnlock()

	return cloneVGs(c.vgs), cloneBuffer(c.vgsErrs)
}

// StoreLVs stores the logical volumes as a list read now (StoreLVsReadAt).
func (c *Cache) StoreLVs(lvs []internal.LVData, stdErr bytes.Buffer) {
	c.StoreLVsReadAt(lvs, stdErr, time.Now())
}

// StoreLVsReadAt stores the list of the logical volumes of the node a scan
// read at at. The volumes of a group the cache holds from a later read stay
// as they are (StoreVGsReadAt).
func (c *Cache) StoreLVsReadAt(lvs []internal.LVData, stdErr bytes.Buffer, at time.Time) {
	if scanned := c.storeLVsReadAt(lvs, stdErr, at); scanned != nil {
		scanned()
	}
}

// storeLVsReadAt is StoreLVsReadAt under the lock; it returns what is to be
// called once the lock is released (NotifyLVsScanned).
func (c *Cache) storeLVsReadAt(lvs []internal.LVData, stdErr bytes.Buffer, at time.Time) func() {
	lvsOnNode := make(map[string]internal.LVData, len(lvs))
	for _, lv := range lvs {
		lvsOnNode[c.configureLVKey(lv.VGName, lv.LVName)] = cloneLVData(lv)
	}

	c.m.Lock()
	defer c.m.Unlock()

	later := func(key string) bool { return c.lvsReadAt[groupOfKey(key)].After(at) }
	for k, lv := range lvsOnNode {
		if later(k) {
			continue
		}
		if cachedLV, exist := c.lvs[k]; !exist || cachedLV.Exist {
			c.lvs[k] = &LVData{
				Data:  lv,
				Exist: true,
			}
		}
	}

	for key, lv := range c.lvs {
		if _, exist := lvsOnNode[key]; exist || later(key) {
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

	readAt := map[string]time.Time{}
	for name, read := range c.lvsReadAt {
		if read.After(at) {
			readAt[name] = read
		}
	}
	for key := range lvsOnNode {
		if name := groupOfKey(key); !readAt[name].After(at) {
			readAt[name] = at
		}
	}
	for name := range c.outdated {
		if _, held := readAt[name]; !held {
			readAt[name] = at
		}
	}
	c.lvsReadAt = readAt
	c.lvsErrs = cloneBuffer(stdErr)
	c.settleOutdated()
	if at.After(c.scannedAt) {
		c.scannedAt = at
	}
	return c.onScanned
}

// NotifyLVsScanned sets fn to be called after every full scan of the logical
// volumes is stored (StoreLVsReadAt), outside of the lock of the cache. It is
// set before the scans start.
func (c *Cache) NotifyLVsScanned(fn func()) {
	c.m.Lock()
	defer c.m.Unlock()
	c.onScanned = fn
}

// MeasurementSnapshot returns, under one lock, what a measurement of the thin
// pools reads: the volumes the cache holds, except those marked removed since
// the last scan (ExistingLVs), the managed Volume Groups, and when the lvs of
// the latest full scan stored started. A readback after a command replaces
// the volumes of its group, but not that time: figures it brings are counted
// as old as the scan.
func (c *Cache) MeasurementSnapshot() ([]internal.LVData, map[string]struct{}, time.Time) {
	c.m.RLock()
	defer c.m.RUnlock()
	lvs := make([]internal.LVData, 0, len(c.lvs))
	for _, lv := range c.lvs {
		if lv.Exist {
			lvs = append(lvs, cloneLVData(lv.Data))
		}
	}
	managed := make(map[string]struct{}, len(c.managedVGs))
	for name := range c.managedVGs {
		managed[name] = struct{}{}
	}
	return lvs, managed, c.scannedAt
}

// groupOfKey is the name of the Volume Group of a key of c.lvs.
func groupOfKey(key string) string {
	group, _, _ := strings.Cut(key, "/")
	return group
}

// settleOutdated retires the mark of each group whose row and volumes were
// both read after the command it marks.
func (c *Cache) settleOutdated() {
	for name, since := range c.outdated {
		if !c.vgsReadAt[name].Before(since) && !c.lvsReadAt[name].Before(since) {
			delete(c.outdated, name)
		}
	}
}

// MarkVGOutdated marks the Volume Group named name outdated: a command that
// ended at since changed it, and what the cache holds of it was read before.
// Readers find it Outdated until a row and volumes read at or after since are
// stored, by a readback after the command or by a scan.
func (c *Cache) MarkVGOutdated(name string, since time.Time) {
	c.m.Lock()
	defer c.m.Unlock()
	if since.After(c.outdated[name]) {
		c.outdated[name] = since
	}
	c.settleOutdated()
}

// withOutdated returns vg with Outdated set by the marks; c.m is held.
func (c *Cache) withOutdated(vg internal.VGData) internal.VGData {
	_, vg.Outdated = c.outdated[vg.VGName]
	return vg
}

func (c *Cache) GetLVs() ([]internal.LVData, bytes.Buffer) {
	c.m.RLock()
	defer c.m.RUnlock()

	dst := make([]internal.LVData, 0, len(c.lvs))
	for _, lv := range c.lvs {
		dst = append(dst, cloneLVData(lv.Data))
	}

	return dst, cloneBuffer(c.lvsErrs)
}

// ExistingLVs returns the cached volumes except those marked removed since the
// last scan. GetLVs keeps such entries, as the scan enumerated them; the
// measurement of the thin pools takes this set (MeasurementSnapshot), since a
// removed volume has nothing to measure.
func (c *Cache) ExistingLVs() []internal.LVData {
	c.m.RLock()
	defer c.m.RUnlock()
	dst := make([]internal.LVData, 0, len(c.lvs))
	for _, lv := range c.lvs {
		if lv.Exist {
			dst = append(dst, cloneLVData(lv.Data))
		}
	}
	return dst
}

// FindLV returns a copy of the cached entry, or nil if there is none. The copy
// is not updated when the entry is marked as removed or replaced later: callers
// read Exist and Data outside the cache lock, and a pointer into the cache would
// make those reads race with MarkLVAsRemoved.
func (c *Cache) FindLV(vgName, lvName string) *LVData {
	return c.LVSnapshot(vgName, lvName)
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
			vg = c.withOutdated(cloneVGData(vg))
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
		// lv points at the cached entry itself. Quantity.String caches its result
		// in the receiver, so formatting lv.Data.LVSize would write into the entry
		// while other readers copy it under their own read locks. Format a copy:
		// the cached string then lands in the copy's own field.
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

// PoolSnapshot captures the topology used by a publication pass. Quantity values
// are copied so callers cannot change the scanner's cached representation.
func (c *Cache) PoolSnapshot() ([]internal.LVData, []internal.VGData) {
	c.m.RLock()
	defer c.m.RUnlock()
	lvs := make([]internal.LVData, 0, len(c.lvs))
	for _, entry := range c.lvs {
		lvs = append(lvs, cloneLVData(entry.Data))
	}
	vgs := cloneVGs(c.vgs)
	for i := range vgs {
		vgs[i] = c.withOutdated(vgs[i])
	}
	return lvs, vgs
}

// LVSnapshot returns a stable observation, including an AddLV placeholder.
func (c *Cache) LVSnapshot(vgName, lvName string) *LVData {
	c.m.RLock()
	defer c.m.RUnlock()
	entry := c.lvs[c.configureLVKey(vgName, lvName)]
	if entry == nil {
		return nil
	}
	return &LVData{Data: cloneLVData(entry.Data), Exist: entry.Exist}
}

// StoreVGReadAt replaces the Volume Group of the name and UUID of vg with vg,
// as a readback after a command read it at at, without replacing the other
// Volume Groups. A Volume Group the cache does not hold under that name and
// UUID is not added, and one the cache holds from a later read is not
// replaced.
func (c *Cache) StoreVGReadAt(vg internal.VGData, at time.Time) {
	c.m.Lock()
	defer c.m.Unlock()
	if c.vgsReadAt[vg.VGName].After(at) {
		return
	}
	for i := range c.vgs {
		if c.vgs[i].VGName == vg.VGName && c.vgs[i].VGUUID == vg.VGUUID {
			c.vgs[i] = cloneVGData(vg)
			c.vgsReadAt[vg.VGName] = at
		}
	}
	c.settleOutdated()
}

// StoreVGLogicalVolumes stores the volumes of one group as read now
// (StoreVGLogicalVolumesReadAt).
func (c *Cache) StoreVGLogicalVolumes(vg string, lvs []internal.LVData) {
	c.StoreVGLogicalVolumesReadAt(vg, lvs, time.Now())
}

// StoreVGLogicalVolumesReadAt updates one command readback, read at at,
// without replacing other VGs. The volumes of a group the cache holds from a
// later read stay as they are.
//
// The volumes are read by the name of the group, and under that name LVM may
// hold another group by now: one created again after the cache read the old
// one. While the cache holds a row of the name, it takes the list only as the
// volumes of the group of that row: a list in which every volume carries the
// UUID of a row of that name. A list of no volumes carries no UUID, so it is
// not taken either. A list not taken changes nothing, not even when the
// volumes of the group were last read: the group stays outdated, if it is,
// until a scan or a read the cache takes. The removal of a Volume Group
// decides by the row and by the volumes under its name together, so the
// volumes of one group under the row of another, or none, would let it remove
// a group that is not its own. Without a row of the name nothing decides by
// the volumes, and the list is taken as it is.
func (c *Cache) StoreVGLogicalVolumesReadAt(vg string, lvs []internal.LVData, at time.Time) {
	c.m.Lock()
	defer c.m.Unlock()
	if c.lvsReadAt[vg].After(at) {
		return
	}
	if !c.volumesOfHeldGroup(vg, lvs) {
		return
	}
	c.lvsReadAt[vg] = at
	defer c.settleOutdated()
	found := make(map[string]struct{}, len(lvs))
	for _, lv := range lvs {
		if lv.VGName != vg {
			continue
		}
		key := c.configureLVKey(vg, lv.LVName)
		found[key] = struct{}{}
		if previous, ok := c.lvs[key]; !ok || previous.Exist {
			c.lvs[key] = &LVData{Data: cloneLVData(lv), Exist: true}
		}
	}
	for key, lv := range c.lvs {
		if lv.Data.VGName == vg {
			if _, ok := found[key]; !ok {
				delete(c.lvs, key)
			}
		}
	}
}

// volumesOfHeldGroup reports whether lvs, read under the name vg, may be stored
// as the volumes of that name (StoreVGLogicalVolumesReadAt): with no row of the
// name in the cache, always; with one, when lvs is not empty and every volume
// in it carries the UUID of a row of the name. c.m is held.
func (c *Cache) volumesOfHeldGroup(vg string, lvs []internal.LVData) bool {
	var uuids []string
	for i := range c.vgs {
		if c.vgs[i].VGName == vg {
			uuids = append(uuids, c.vgs[i].VGUUID)
		}
	}
	if len(uuids) == 0 {
		return true
	}
	if len(lvs) == 0 {
		return false
	}
	for _, lv := range lvs {
		if !slices.Contains(uuids, lv.VGUuid) {
			return false
		}
	}
	return true
}

// The clone helpers copy a value together with its resource.Quantity fields:
// copying a Quantity by assignment keeps sharing its decimal representation, and
// its String method writes the cached string back to the receiver.

func cloneLVData(lv internal.LVData) internal.LVData {
	lv.LVSize = lv.LVSize.DeepCopy()
	lv.ChunkSize = lv.ChunkSize.DeepCopy()
	return lv
}

func cloneVGData(vg internal.VGData) internal.VGData {
	vg.VGFree = vg.VGFree.DeepCopy()
	vg.VGSize = vg.VGSize.DeepCopy()
	vg.VGExtentSize = vg.VGExtentSize.DeepCopy()
	return vg
}

func cloneVGs(vgs []internal.VGData) []internal.VGData {
	dst := make([]internal.VGData, len(vgs))
	for i, vg := range vgs {
		dst[i] = cloneVGData(vg)
	}
	return dst
}

func cloneDevices(devices []internal.Device) []internal.Device {
	dst := make([]internal.Device, len(devices))
	for i, device := range devices {
		device.Size = device.Size.DeepCopy()
		dst[i] = device
	}
	return dst
}

func clonePVs(pvs []internal.PVData) []internal.PVData {
	dst := make([]internal.PVData, len(pvs))
	for i, pv := range pvs {
		pv.PVSize = pv.PVSize.DeepCopy()
		dst[i] = pv
	}
	return dst
}

// cloneBuffer returns a buffer with its own backing array. A bytes.Buffer copied
// by assignment shares the array with the original, so a Reset and a Write on the
// copy would overwrite the original's content.
func cloneBuffer(b bytes.Buffer) bytes.Buffer {
	var dst bytes.Buffer
	dst.Write(b.Bytes())
	return dst
}
