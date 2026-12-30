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
	"maps"
	"os"
	"path/filepath"
	"sync"

	"github.com/pilebones/go-udev/netlink"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/udev/crawler"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

var ErrUnknownAction = errors.New("unknown action")

type DeviceMap struct {
	mu       sync.RWMutex
	devices  map[string]Properties
	unknown  map[string]string
	crawling bool
	// Keys changed during the current walk, including removals of devices
	// that were never in the map.
	touched           map[string]struct{}
	udevDBPath        string
	resolver          *Resolver
	sysFsDataProvider *SysFSDataProvider
}

func NewDeviceMap(udevDBPath string) *DeviceMap {
	return NewDeviceMapWithSysfs(udevDBPath, NewSysFSDataProvider(SysClassBlockPath, SysBlockPath))
}

func NewDeviceMapWithSysfs(udevDBPath string, sysfsProvider *SysFSDataProvider) *DeviceMap {
	return &DeviceMap{
		devices:           make(map[string]Properties),
		udevDBPath:        udevDBPath,
		resolver:          NewResolver(sysfsProvider),
		sysFsDataProvider: sysfsProvider,
	}
}

// A failed uevent read can leave only the sysfs name, without major:minor.
func nameKey(devName string) string {
	return "name:" + utils.SysfsBlockName(devName)
}

func (dm *DeviceMap) HandleEvent(action netlink.KObjAction, env map[string]string) error {
	props, err := ParseProperties(env)
	if err != nil {
		return fmt.Errorf("handle event (action=%s, DEVNAME=%s): %w", action, env["DEVNAME"], err)
	}

	key := DeviceKey(props.Major, props.Minor)

	dm.mu.Lock()
	defer dm.mu.Unlock()
	switch action {
	case netlink.ADD, netlink.CHANGE, netlink.BIND, netlink.MOVE, netlink.ONLINE:
		if props.DevName == "" {
			return fmt.Errorf("handle event: missing DEVNAME for %s", key)
		}
		dm.devices[key] = props
	case netlink.REMOVE, netlink.UNBIND, netlink.OFFLINE:
		if props.DevName == "" {
			props.DevName = dm.devices[key].DevName
		}
		delete(dm.devices, key)
	default:
		return fmt.Errorf("handle event: %w %q for device %s", ErrUnknownAction, action, key)
	}
	delete(dm.unknown, key)
	delete(dm.unknown, nameKey(props.DevName))
	if dm.touched != nil {
		dm.touched[key] = struct{}{}
		dm.touched[nameKey(props.DevName)] = struct{}{}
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

// FillFromCrawler collects and parses the whole snapshot off the event path. An
// event received since the start of the walk wins over the crawled value.
func (dm *DeviceMap) FillFromCrawler(ctx context.Context, collect func(context.Context) ([]crawler.Device, error)) (bool, error) {
	dm.mu.Lock()
	if dm.crawling {
		dm.mu.Unlock()
		return false, errors.New("a device crawl is already running")
	}
	dm.crawling = true
	dm.touched = make(map[string]struct{})
	dm.mu.Unlock()

	// A blocked read may outlive its deadline. Stop tracking events then,
	// but keep the walk slot until the read and its cleanup have both ended.
	cleared := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		dm.mu.Lock()
		dm.touched = nil
		dm.mu.Unlock()
		close(cleared)
	})
	devices, err := collect(ctx)
	var next map[string]Properties
	var unknown map[string]string
	if err == nil {
		next, unknown, err = dm.parseCrawl(ctx, devices)
	}
	if !stop() {
		<-cleared
	}
	dm.mu.Lock()
	defer dm.mu.Unlock()
	dm.crawling = false
	touched := dm.touched
	dm.touched = nil
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	for key := range touched {
		delete(unknown, key)
		if props, ok := dm.devices[key]; ok {
			next[key] = props
		} else {
			delete(next, key)
		}
	}
	// Keep the last known properties for an unreadable disk, without
	// presenting those properties as a fresh observation in Snapshot.
	for key, props := range dm.devices {
		if unknown[key] != "" || unknown[nameKey(props.DevName)] != "" {
			if _, found := next[key]; !found {
				next[key] = props
			}
		}
	}
	changed := !maps.Equal(dm.devices, next) || !maps.Equal(dm.unknown, unknown)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	dm.devices = next
	dm.unknown = unknown
	return changed, nil
}

func (dm *DeviceMap) parseCrawl(ctx context.Context, devices []crawler.Device) (map[string]Properties, map[string]string, error) {
	if devices == nil {
		return nil, nil, errors.New("FillFromCrawler: nil devices slice")
	}
	newDevices := make(map[string]Properties, len(devices))
	unknown := make(map[string]string)

	for _, dev := range devices {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		name := filepath.Base(dev.KObj)
		if dev.Err != nil {
			unknown[nameKey(name)] = fmt.Sprintf("%s: %v", name, dev.Err)
			continue
		}
		env, enrichErr := EnrichWithUdevDB(dm.udevDBPath, dev.Env)
		props, err := ParseProperties(env)
		if err != nil {
			unknown[nameKey(name)] = fmt.Sprintf("%s: %v", name, err)
			continue
		}
		key := DeviceKey(props.Major, props.Minor)
		switch {
		case unknown[key] != "" || newDevices[key].DevName != "":
			delete(newDevices, key)
			unknown[key] = fmt.Sprintf("%s: duplicate device number %s", name, key)
		case props.DevName == "":
			unknown[key] = fmt.Sprintf("%s: missing DEVNAME for %s", name, key)
		case enrichErr != nil && !errors.Is(enrichErr, os.ErrNotExist):
			unknown[key] = fmt.Sprintf("%s: %v", name, enrichErr)
		default:
			newDevices[key] = props
		}
	}
	return newDevices, unknown, nil
}

// Snapshot builds the device list from the map, leaving out loop devices the
// agent does not own (utils.OwnedLoops) and everything stacked on them — the same
// list commands.GetBlockDevices produces with lsblk. See
// utils/blockdevices_loops.go for why.
//
// The map itself keeps every device: it mirrors the kernel's event stream, and
// which loop is the agent's own changes from one pass to the next, so the
// decision is taken here, on output.
func (dm *DeviceMap) Snapshot(mounts map[string]string) ([]internal.Device, []error, map[string]string) {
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

func (dm *DeviceMap) snapshot(mounts map[string]string, ownedLoops []string) ([]internal.Device, []error, map[string]string) {
	dm.mu.RLock()
	all := maps.Clone(dm.devices)
	unknown := maps.Clone(dm.unknown)
	dm.mu.RUnlock()
	if unknown == nil {
		unknown = make(map[string]string)
	}
	var errs []error
	result := make([]internal.Device, 0, len(all))
	owned := utils.OwnedLoopSet(ownedLoops)
	isForeignLoop := dm.onlyOnForeignLoops(owned)

	for devID, props := range all {
		if unknown[devID] != "" || unknown[nameKey(props.DevName)] != "" {
			continue
		}
		sysName := dm.sysFsDataProvider.SysfsDevName(props.DevName)
		if sysName == "" {
			unknown[devID] = fmt.Sprintf("skipping device %s: no DEVNAME", devID)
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
			if errors.Is(err, os.ErrNotExist) && dm.sysFsDataProvider.deviceGone(sysName) {
				continue
			}
			unknown[devID] = fmt.Sprintf("skipping device %s (%s): %v", devID, sysName, err)
			continue
		}

		name := dm.resolver.DeviceName(props)
		if name == "" {
			unknown[devID] = fmt.Sprintf("skipping device %s (%s): resolved name is empty", devID, sysName)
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
			KName:      dm.resolver.KernelName(props.DevName),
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
	return utils.DropForeignLoopDevices(result, ownedLoops), errs, unknown
}
