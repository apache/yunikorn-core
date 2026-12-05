/*
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
*/

// Native fuzz targets: FuzzResourceArithmetic checks the saturating, union, nil-safe and comparison
// contracts of resources.go against a big-int model; FuzzParseQuantity checks quantity.go.
// Run: go test -run '^$' -fuzz '^FuzzResourceArithmetic$' -fuzztime 60s ./pkg/common/resources/
// Not asserted: Sub and SubErrorNegative with a MinInt64 right operand (0 - MinInt64 wraps to MinInt64), and MultiplyBy and
// MultiplyTo (the float to int64 conversion at 2^63 depends on the architecture).

package resources

import (
	"encoding/binary"
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"
)

var fuzzKeys = []string{"a", "b", "c"}

var fuzzEdges = []int64{0, 1, -1, 2, -2, 7, -7, 1000, math.MaxInt64, math.MinInt64, math.MaxInt64 - 1, math.MinInt64 + 1}

// fuzzReader hands out input bytes and zeros once the input is used up, so every input decodes.
type fuzzReader struct {
	data []byte
	pos  int
}

func (d *fuzzReader) next() byte {
	if d.pos >= len(d.data) {
		return 0
	}
	b := d.data[d.pos]
	d.pos++
	return b
}

func (d *fuzzReader) value() Quantity {
	b := d.next()
	switch {
	case b == 0xfe:
		var raw [8]byte
		for i := range raw {
			raw[i] = d.next()
		}
		return Quantity(int64(binary.BigEndian.Uint64(raw[:]))) //nolint:gosec
	case int(b) < len(fuzzEdges):
		return Quantity(fuzzEdges[b])
	default:
		return Quantity(int8(b)) //nolint:gosec
	}
}

func (d *fuzzReader) resource() *Resource {
	mask := d.next()
	if mask == 0xff {
		return nil
	}
	res := NewResource()
	for i, k := range fuzzKeys {
		if mask&(1<<i) != 0 {
			res.Resources[k] = d.value()
		}
	}
	return res
}

func fuzzHas(r *Resource, k string) bool {
	if r == nil {
		return false
	}
	_, ok := r.Resources[k]
	return ok
}

func fuzzGet(r *Resource, k string) Quantity {
	if r == nil {
		return 0
	}
	return r.Resources[k]
}

func fuzzClamp(v *big.Int) Quantity {
	switch {
	case v.IsInt64():
		return Quantity(v.Int64())
	case v.Sign() > 0:
		return math.MaxInt64
	default:
		return math.MinInt64
	}
}

func fuzzBigAdd(a, b Quantity) Quantity {
	return fuzzClamp(new(big.Int).Add(big.NewInt(int64(a)), big.NewInt(int64(b))))
}

func fuzzBigSub(a, b Quantity) Quantity {
	return fuzzClamp(new(big.Int).Sub(big.NewInt(int64(a)), big.NewInt(int64(b))))
}

func fuzzCheckUnion(t *testing.T, op string, res, l, r *Resource) {
	t.Helper()
	for _, k := range fuzzKeys {
		if fuzzHas(res, k) != (fuzzHas(l, k) || fuzzHas(r, k)) {
			t.Fatalf("%s: key %s not the union: l=%v r=%v res=%v", op, k, l, r, res)
		}
	}
}

func fuzzCheckAddSub(t *testing.T, l, r *Resource) {
	t.Helper()
	sum, diff := Add(l, r), Sub(l, r)
	fuzzCheckUnion(t, "Add", sum, l, r)
	fuzzCheckUnion(t, "Sub", diff, l, r)
	for _, k := range fuzzKeys {
		a, b := fuzzGet(l, k), fuzzGet(r, k)
		if got, want := sum.Resources[k], fuzzBigAdd(a, b); fuzzHas(sum, k) && got != want {
			t.Fatalf("Add %s: %d + %d = %d, want %d", k, a, b, got, want)
		}
		if b == math.MinInt64 {
			continue
		}
		if got, want := diff.Resources[k], fuzzBigSub(a, b); fuzzHas(diff, k) && got != want {
			t.Fatalf("Sub %s: %d - %d = %d, want %d", k, a, b, got, want)
		}
	}
}

func fuzzCheckSubErrorNegative(t *testing.T, l, r *Resource) {
	t.Helper()
	res, err := SubErrorNegative(l, r)
	fuzzCheckUnion(t, "SubErrorNegative", res, l, r)
	anyNegative, minSeen := false, false
	for _, k := range fuzzKeys {
		a := fuzzGet(l, k)
		want := a
		if fuzzHas(r, k) {
			b := fuzzGet(r, k)
			if b == math.MinInt64 {
				minSeen = true
				continue
			}
			want = fuzzBigSub(a, b)
			if want < 0 {
				anyNegative = true
				want = 0
			}
		}
		if fuzzHas(res, k) && res.Resources[k] != want {
			t.Fatalf("SubErrorNegative %s: l=%v r=%v got %d, want %d", k, l, r, res.Resources[k], want)
		}
	}
	if anyNegative && err == nil {
		t.Fatalf("SubErrorNegative: l=%v r=%v: no error for a negative result", l, r)
	}
	if !anyNegative && !minSeen && err != nil {
		t.Fatalf("SubErrorNegative: l=%v r=%v: unexpected error %v", l, r, err)
	}
}

func fuzzCheckMinMax(t *testing.T, l, r *Resource) {
	t.Helper()
	minRes, maxRes := ComponentWiseMin(l, r), ComponentWiseMax(l, r)
	switch {
	case l == nil && r == nil:
		if minRes != nil {
			t.Fatalf("ComponentWiseMin(nil, nil) = %v, want nil", minRes)
		}
	case l == nil && !DeepEquals(minRes, r), r == nil && !DeepEquals(minRes, l):
		t.Fatalf("ComponentWiseMin with one nil: l=%v r=%v got %v", l, r, minRes)
	}
	if l == nil || r == nil {
		if maxRes == nil || len(maxRes.Resources) != 0 {
			t.Fatalf("ComponentWiseMax with a nil: l=%v r=%v got %v, want empty", l, r, maxRes)
		}
		return
	}
	fuzzCheckUnion(t, "ComponentWiseMin", minRes, l, r)
	fuzzCheckUnion(t, "ComponentWiseMax", maxRes, l, r)
	for _, k := range fuzzKeys {
		a, b := fuzzGet(l, k), fuzzGet(r, k)
		wantMin := min(a, b)
		switch {
		case !fuzzHas(l, k):
			wantMin = b
		case !fuzzHas(r, k):
			wantMin = a
		}
		if fuzzHas(minRes, k) && minRes.Resources[k] != wantMin {
			t.Fatalf("ComponentWiseMin %s: l=%v r=%v got %d, want %d", k, l, r, minRes.Resources[k], wantMin)
		}
		if fuzzHas(maxRes, k) && maxRes.Resources[k] != max(a, b) {
			t.Fatalf("ComponentWiseMax %s: l=%v r=%v got %d, want %d", k, l, r, maxRes.Resources[k], max(a, b))
		}
	}
}

func fuzzCheckComparisons(t *testing.T, l, r, x *Resource) {
	t.Helper()
	gte := StrictlyGreaterThanOrEquals(l, r)
	if StrictlyGreaterThan(l, r) != (gte && !EqualsOrEmpty(l, r)) {
		t.Fatalf("StrictlyGreaterThan disagrees with OrEquals and EqualsOrEmpty: l=%v r=%v", l, r)
	}
	if !l.HasNegativeValue() && !r.HasNegativeValue() && l.FitIn(r) != gte {
		t.Fatalf("FitIn disagrees with StrictlyGreaterThanOrEquals: l=%v r=%v", l, r)
	}
	fits := true
	if r != nil {
		for k, v := range r.Resources {
			fits = fits && v <= max(0, fuzzGet(l, k))
		}
	}
	if l.FitIn(r) != fits {
		t.Fatalf("FitIn: l=%v r=%v got %v, want %v", l, r, !fits, fits)
	}
	if Equals(l, r) != Equals(r, l) {
		t.Fatalf("Equals is not symmetric: l=%v r=%v", l, r)
	}
	if DeepEquals(l, r) && !Equals(l, r) {
		t.Fatalf("DeepEquals without Equals: l=%v r=%v", l, r)
	}
	for _, in := range []*Resource{l, r, x} {
		if StrictlyGreaterThanZero(in) && IsZero(in) {
			t.Fatalf("StrictlyGreaterThanZero and IsZero both true: %v", in)
		}
	}
}

func fuzzCheckShares(t *testing.T, l, r, x *Resource) {
	t.Helper()
	for _, total := range []*Resource{x, nil} {
		if CompUsageRatio(l, r, total) != -CompUsageRatio(r, l, total) {
			t.Fatalf("CompUsageRatio not antisymmetric: l=%v r=%v total=%v", l, r, total)
		}
		shares := [][]float64{GetShares(l, total), GetShares(r, total), GetShares(x, total)}
		for _, p := range [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
			a, b, c := shares[p[0]], shares[p[1]], shares[p[2]]
			if CompareShares(a, b) <= 0 && CompareShares(b, c) <= 0 && CompareShares(a, c) > 0 {
				t.Fatalf("CompareShares not transitive: %v %v %v", a, b, c)
			}
		}
	}
}

func fuzzCheckAbsUsed(t *testing.T, capacity, used *Resource) {
	t.Helper()
	res := CalculateAbsUsedCapacity(capacity, used)
	for _, k := range fuzzKeys {
		got, ok := res.Resources[k]
		if ok != (fuzzHas(capacity, k) && fuzzHas(used, k)) {
			t.Fatalf("CalculateAbsUsedCapacity key %s: capacity=%v used=%v res=%v", k, capacity, used, res)
		}
		if !ok {
			continue
		}
		c, u := fuzzGet(capacity, k), fuzzGet(used, k)
		switch {
		case got < 0 || got > math.MaxInt32,
			u <= 0 && got != 0,
			u > 0 && c <= 0 && got != 100,
			u > c && c > 0 && got < 100,
			u > 0 && u <= c && got > 100:
			t.Fatalf("CalculateAbsUsedCapacity %s: capacity=%d used=%d got %d", k, c, u, got)
		}
	}
}

func FuzzResourceArithmetic(f *testing.F) {
	f.Add([]byte{7, 0, 0, 0, 7, 0, 0, 0, 7, 0, 0, 0})
	f.Add([]byte{0xff, 0xff, 0xff})
	f.Add([]byte{7, 8, 9, 10, 7, 9, 8, 11, 3, 8, 9})
	f.Add([]byte{7, 1, 2, 5, 5, 2, 6, 6, 7, 3})
	f.Add([]byte{1, 5, 2, 7, 0xff})
	f.Add([]byte{7, 0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 1, 2, 7, 0xfe, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 3, 4, 3, 6, 6})
	f.Fuzz(func(t *testing.T, data []byte) {
		d := &fuzzReader{data: data}
		l, r, x := d.resource(), d.resource(), d.resource()
		checks := map[string]func(){
			"AddSub":           func() { fuzzCheckAddSub(t, l, r) },
			"SubErrorNegative": func() { fuzzCheckSubErrorNegative(t, l, r) },
			"MinMax":           func() { fuzzCheckMinMax(t, l, r) },
			"Comparisons":      func() { fuzzCheckComparisons(t, l, r, x) },
			"Shares":           func() { fuzzCheckShares(t, l, r, x) },
			"AbsUsed":          func() { fuzzCheckAbsUsed(t, l, r) },
		}
		for name, check := range checks {
			before := []*Resource{l.Clone(), r.Clone(), x.Clone()}
			check()
			for i, in := range []*Resource{l, r, x} {
				if !DeepEquals(before[i], in) {
					t.Fatalf("%s changed input %d: was %v now %v", name, i, before[i], in)
				}
			}
		}
	})
}

// fuzzScale is the multiplier a suffix stands for, kept apart from the production table.
func fuzzScale(suffix string, milli bool) (*big.Int, bool) {
	scale := big.NewInt(1)
	if suffix == "" {
		return scale.Mul(scale, fuzzMilli(milli)), true
	}
	if suffix == "m" {
		return scale, milli
	}
	exps := map[string][2]int64{
		"k": {10, 3}, "M": {10, 6}, "G": {10, 9}, "T": {10, 12}, "P": {10, 15}, "E": {10, 18},
		"Ki": {2, 10}, "Mi": {2, 20}, "Gi": {2, 30}, "Ti": {2, 40}, "Pi": {2, 50}, "Ei": {2, 60},
	}
	e, ok := exps[suffix]
	if !ok {
		return nil, false
	}
	scale.Exp(big.NewInt(e[0]), big.NewInt(e[1]), nil)
	return scale.Mul(scale, fuzzMilli(milli)), true
}

func fuzzMilli(milli bool) *big.Int {
	if milli {
		return big.NewInt(1000)
	}
	return big.NewInt(1)
}

func fuzzQuantity(s string, milli bool) (Quantity, bool) {
	parts := legal.FindStringSubmatch(strings.TrimSpace(s))
	if parts == nil {
		return 0, false
	}
	n, ok := new(big.Int).SetString(parts[1], 10)
	scale, scaleOK := fuzzScale(parts[2], milli)
	if !ok || !scaleOK {
		return 0, false
	}
	n.Mul(n, scale)
	if !n.IsInt64() {
		return 0, false
	}
	return Quantity(n.Int64()), true
}

func FuzzParseQuantity(f *testing.F) {
	for _, s := range []string{"", "0", "1k", "10Mi", "100m", "9223372036854775807", "1Ei"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		for _, milli := range []bool{false, true} {
			parse := ParseQuantity
			if milli {
				parse = ParseVCore
			}
			got, err := parse(s)
			want, ok := fuzzQuantity(s, milli)
			if (err == nil) != ok || (ok && got != want) {
				t.Fatalf("parse(%q, milli=%v) = %d, %v; model %d, %v", s, milli, got, err, want, ok)
			}
			if err != nil {
				continue
			}
			if got < 0 {
				t.Fatalf("parse(%q, milli=%v) = %d, negative", s, milli, got)
			}
			if back, err := ParseQuantity(strconv.FormatInt(int64(got), 10)); err != nil || back != got {
				t.Fatalf("round trip of %d gave %d, %v", got, back, err)
			}
		}
	})
}
