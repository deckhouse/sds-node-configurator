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
	"fmt"
	"math/bits"
	"strconv"
	"strings"
)

// Percent is a percentage as LVM prints it in data_percent and
// metadata_percent, in hundredths: 3418 for "34.18".
type Percent uint32

// PercentFull is 100.00 %.
const PercentFull Percent = 10000

func (p Percent) String() string { return fmt.Sprintf("%d.%02d", p/100, p%100) }

// ParsePercent reads a percentage LVM prints with two decimals. An empty
// string, which LVM prints for a device whose usage it does not report,
// returns false.
func ParsePercent(s string) (Percent, bool, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false, nil
	}
	whole, frac, ok := strings.Cut(s, ".")
	if !ok || len(frac) != 2 || whole == "" {
		return 0, false, fmt.Errorf("percentage %q does not have two decimals", s)
	}
	w, err := strconv.ParseUint(whole, 10, 32)
	if err != nil {
		return 0, false, fmt.Errorf("percentage %q: %w", s, err)
	}
	f, err := strconv.ParseUint(frac, 10, 32)
	if err != nil {
		return 0, false, fmt.Errorf("percentage %q: %w", s, err)
	}
	p := w*100 + f
	if p > uint64(PercentFull) {
		return 0, false, fmt.Errorf("percentage %q is above 100", s)
	}
	return Percent(p), true, nil
}

// Units bounds the whole units k of n that LVM prints as p: every k that
// prints as p lies within lo <= k <= hi, and no k outside does. A k within the
// bounds need not print as p, a bound itself among them: the bounds allow a
// margin wider than the rounding (below), and 2185 of 9984 units, the upper
// bound of 21.88, prints as 21.89. lo > hi says that no k of n prints as p:
// the percentage does not come from a denominator of n units.
//
// LVM computes the percentage of k units of n with libdevmapper
// (dm_make_percent) and prints it rounded to two decimals; only 0 prints as
// 0.00, only n as 100.00, and a k between n-1 and n that would round to 100.00
// prints as 99.99, like one that would round to 0.00 prints as 0.01. Rounding
// to two decimals moves the exact percentage by at most 0.005; the bounds allow
// 0.0051, which covers the resolution of dm_make_percent as well. For n up to
// 9803 the bounds are then narrower than one unit, so a printed percentage
// tells k exactly; above that they hold the exact k with a few units around
// it.
func Units(p Percent, n uint64) (lo, hi uint64) {
	if n == 0 {
		if p == 0 {
			return 0, 0
		}
		return 1, 0
	}
	switch p {
	case 0:
		return 0, 0
	case PercentFull:
		return n, n
	}
	const scale = 100000000 // 100.00 % in units of the margin below
	// hi: floor(n * (p + 0.0051) / 100), at most n-1; n-1 for 99.99.
	if p == PercentFull-1 {
		hi = n - 1
	} else {
		hi = mulDiv(n, uint64(p)*10000+5100, scale, false)
		hi = min(hi, n-1)
	}
	// lo: ceil(n * (p - 0.0051) / 100), at least 1; 1 for 0.01.
	if p == 1 {
		lo = 1
	} else {
		lo = max(mulDiv(n, uint64(p)*10000-5100, scale, true), 1)
	}
	return lo, hi
}

// mulDiv returns a*b/d rounded down, or up when up is set, without overflow.
func mulDiv(a, b, d uint64, up bool) uint64 {
	h, l := bits.Mul64(a, b)
	if h >= d {
		return ^uint64(0)
	}
	q, r := bits.Div64(h, l, d)
	if up && r != 0 {
		q++
	}
	return q
}
