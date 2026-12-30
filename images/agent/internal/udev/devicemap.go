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

package udev

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/pilebones/go-udev/crawler"
	"github.com/pilebones/go-udev/netlink"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

var ErrUnknownAction = errors.New("unknown action")

type DeviceMap struct {
	mu                sync.RWMutex
	devices           map[string]Properties
	udevDBPath        string
	resolver          *Resolver
	sysFsDataProvider *SysFSDataProvider
}

func NewDeviceMap(udevDBPath string) *DeviceMap {
	sysfsProvider := NewSysFSDataProvider(SysClassBlockPath, SysBlockPath)
	return &DeviceMap{
		devices:           make(map[string]Properties),
		udevDBPath:        udevDBPath,
		resolver:          NewResolver(sysfsProvider),
		sysFsDataProvider: sysfsProvider,
	}
}

func (dm *DeviceMap) HandleEvent(action netlink.KObjAction, env map[string]string) error {
	props, err := ParseProperties(env)
	if err != nil {
		return fmt.Errorf("handle event (action=%s, DEVNAME=%s): %w", action, env["DEVNAME"], err)
	}

	key := DeviceKey(props.Major, props.Minor)

	switch action {
	case netlink.ADD, netlink.CHANGE, netlink.BIND, netlink.MOVE, netlink.ONLINE:
		dm.mu.Lock()
		dm.devices[key] = props
		dm.mu.Unlock()
	case netlink.REMOVE, netlink.UNBIND, netlink.OFFLINE:
		dm.mu.Lock()
		delete(dm.devices, key)
		dm.mu.Unlock()
	default:
		return fmt.Errorf("handle event: %w %q for device %s", ErrUnknownAction, action, key)
	}

	return nil
}

func (dm *DeviceMap) All() map[string]Properties {
	dm.mu.RLock()
	defer dm.mu.RUnlock()

	cp := make(map[string]Properties, len(dm.devices))
	for k, v := range dm.devices {
		cp[k] = v
	}
	return cp
}

func (dm *DeviceMap) Len() int {
	dm.mu.RLock()
	defer dm.mu.RUnlock()
	return len(dm.devices)
}

func (dm *DeviceMap) FillFromCrawler(ctx context.Context, devices []crawler.Device) error {
	if devices == nil {
		return errors.New("FillFromCrawler: nil devices slice")
	}

	newDevices := make(map[string]Properties, len(devices))
	errs := make([]error, 0, len(devices))

	for _, dev := range devices {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}

		env, enrichErr := EnrichWithUdevDB(dm.udevDBPath, dev.Env)
		if enrichErr != nil && !errors.Is(enrichErr, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("crawler device %s: %w", dev.KObj, enrichErr))
		}

		props, err := ParseProperties(env)
		if err != nil {
			errs = append(errs, fmt.Errorf("crawler device %s: %w", dev.KObj, err))
			continue
		}

		key := DeviceKey(props.Major, props.Minor)
		newDevices[key] = props
	}

	dm.mu.Lock()
	defer dm.mu.Unlock()
	dm.devices = newDevices

	return errors.Join(errs...)
}

// Snapshot builds the device list from the map, leaving out loop devices the
// agent does not own (utils.OwnedLoops) and everything stacked on them — the same
// list commands.GetBlockDevices produces with lsblk. See
// utils/blockdevices_loops.go for why.
//
// The map itself keeps every device: it mirrors the kernel's event stream, and
// which loop is the agent's own changes from one pass to the next, so the
// decision is taken here, on output.
func (dm *DeviceMap) Snapshot(mounts map[string]string) ([]internal.Device, []error) {
	return dm.snapshot(mounts, utils.OwnedLoops())
}

// onlyOnForeignLoops returns the predicate snapshot steers dm and md parents with:
// true for a device that stands on foreign loops alone — a foreign loop or its
// partition itself, or a holder (at any depth) whose every slave does. Such a
// parent is dropped together with the loops below it, so a holder that also has a
// leg on a real disk has to name that leg instead: dm-1 on [dm-0, sdb] with dm-0
// on loop100 must name sdb. Answers are memoised per snapshot, and a slave cycle,
// which sysfs should never present, ends the walk as "not only on foreign loops" —
// the direction that keeps a device rather than losing it.
func (dm *DeviceMap) onlyOnForeignLoops(owned map[string]struct{}) func(name string) bool {
	known := make(map[string]bool)
	var walk func(name string, visiting map[string]struct{}) bool
	walk = func(name string, visiting map[string]struct{}) bool {
		name = dm.sysFsDataProvider.SysfsDevName(name)
		if answer, ok := known[name]; ok {
			return answer
		}
		if utils.IsForeignLoopName(name, owned) {
			known[name] = true
			return true
		}
		if _, cycle := visiting[name]; cycle {
			return false
		}
		visiting[name] = struct{}{}
		defer delete(visiting, name)

		if dm.sysFsDataProvider.IsPartition(name) {
			parent := dm.sysFsDataProvider.ParentFromSysfs(name)
			if parent == "" {
				known[name] = false
				return false
			}
			answer := walk(parent, visiting)
			known[name] = answer
			return answer
		}
		slaves, err := dm.sysFsDataProvider.ReadSysfsSlaves(name)
		if err != nil || len(slaves) == 0 {
			known[name] = false
			return false
		}
		for _, slave := range slaves {
			if !walk(slave, visiting) {
				known[name] = false
				return false
			}
		}
		known[name] = true
		return true
	}
	return func(name string) bool { return walk(name, make(map[string]struct{})) }
}

func (dm *DeviceMap) snapshot(mounts map[string]string, ownedLoops []string) ([]internal.Device, []error) {
	all := dm.All()
	var errs []error
	result := make([]internal.Device, 0, len(all))
	owned := utils.OwnedLoopSet(ownedLoops)
	isForeignLoop := dm.onlyOnForeignLoops(owned)

	for devID, props := range all {
		sysName := dm.sysFsDataProvider.SysfsDevName(props.DevName)
		if sysName == "" {
			errs = append(errs, fmt.Errorf("skipping device %s: no DEVNAME", devID))
			continue
		}

		// A foreign loop and its partitions are known by name alone, so they leave
		// before the three sysfs reads below — on a node with thousands of image
		// layer loops those reads are most of what this function would do.
		if utils.IsForeignLoopName(sysName, owned) {
			continue
		}

		sizeBytes, err := dm.sysFsDataProvider.ReadSysfsSize(sysName)
		if err != nil {
			errs = append(errs, fmt.Errorf("skipping device %s (%s): %w", devID, sysName, err))
			continue
		}

		name := dm.resolver.DeviceName(props)
		if name == "" {
			errs = append(errs, fmt.Errorf("skipping device %s (%s): resolved name is empty", devID, sysName))
			continue
		}

		rota, rotaErr := dm.sysFsDataProvider.ReadSysfsRotational(sysName)
		if rotaErr != nil {
			errs = append(errs, fmt.Errorf("device %s (%s): %w", devID, sysName, rotaErr))
		}
		hotplug, hotplugErr := dm.sysFsDataProvider.ReadSysfsHotplug(sysName)
		if hotplugErr != nil {
			errs = append(errs, fmt.Errorf("device %s (%s): %w", devID, sysName, hotplugErr))
		}

		dev := internal.Device{
			Name:       name,
			MountPoint: mounts[devID],
			PartUUID:   props.PartUUID,
			PartLabel:  props.PartLabel,
			HotPlug:    hotplug,
			Model:      props.Model,
			Serial:     props.Serial,
			Size:       *resource.NewQuantity(sizeBytes, resource.BinarySI),
			Type:       dm.resolver.DeviceType(props, props.DevName),
			Wwn:        props.WWN,
			KName:      dm.resolver.KernelName(sysName),
			DMUUID:     props.DMUUID,
			PkName:     dm.resolver.ParentDeviceAvoiding(sysName, isForeignLoop),
			FSType:     props.FSType,
			Rota:       rota,

			PartTableType: props.PartTableType,
		}
		result = append(result, dev)
	}

	// A device-mapper target on a foreign loop is only recognisable through its
	// parent, which the loop above already left out of the list.
	return utils.DropForeignLoopDevices(result, ownedLoops), errs
}
