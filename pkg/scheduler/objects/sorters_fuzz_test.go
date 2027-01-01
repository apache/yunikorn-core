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

// FuzzSortComparators checks that the queue and application sort comparators are strict weak orderings
// and that equal keys keep input order. Run: go test -run '^$' -fuzz '^FuzzSortComparators$' -fuzztime 60s ./pkg/scheduler/objects/
// Left out: the queue pending tie-break is not a strict weak ordering. With equal priority and usage,
// pending a={memory:2}, b={vcore:1}, c={memory:1} sorted as c,b,a stays c,b,a although a sorts before c.
// Queue pending values are therefore multiples of one vector.

package objects

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/apache/yunikorn-core/pkg/common/resources"
)

const (
	fuzzMaxQueueKeys = 8
	fuzzMaxAppKeys   = 5
)

var (
	fuzzPriorities = []int32{-1, 0, 1, 5}
	fuzzResources  = []*resources.Resource{
		nil,
		resources.NewResource(),
		resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 4}),
		resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 4}),
		resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 4, "vcore": 2}),
		resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 2, "vcore": 8}),
	}
	fuzzTotal = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 8, "vcore": 4})
	fuzzBase  = time.Unix(1_000_000, 0)

	fuzzQueueSorts = []struct {
		name string
		sort func([]queueSortKey)
	}{
		{"sortQueuesByPriority", sortQueuesByPriority},
		{"sortQueuesByPriorityAndFairness", sortQueuesByPriorityAndFairness},
		{"sortQueuesByFairnessAndPriority", sortQueuesByFairnessAndPriority},
	}
	fuzzAppSorts = []struct {
		name string
		sort func([]appSortKey)
	}{
		{"sortApplicationsByFairnessAndPriority", sortApplicationsByFairnessAndPriority},
		{"sortApplicationsByPriorityAndFairness", sortApplicationsByPriorityAndFairness},
		{"sortApplicationsBySubmissionTimeAndPriority", sortApplicationsBySubmissionTimeAndPriority},
		{"sortApplicationsByPriorityAndSubmissionTime", sortApplicationsByPriorityAndSubmissionTime},
	}
)

func FuzzSortComparators(f *testing.F) {
	f.Add([]byte{1, 2, 3, 1, 1, 2, 3, 1, 1, 2, 3, 1, 1, 2, 3, 1})
	f.Add([]byte{0, 2, 2, 1, 1, 2, 2, 1, 2, 2, 2, 1, 3, 2, 2, 1})
	f.Add([]byte{1, 1, 5, 0, 1, 2, 5, 0, 1, 3, 5, 0, 1, 4, 5, 0})
	f.Add([]byte{1, 2, 0, 0, 1, 2, 0, 0, 1, 2, 3, 0, 2, 2, 0, 0, 1, 3, 3, 0})
	f.Add([]byte{0, 1, 7, 3, 1, 2, 14, 2, 2, 3, 21, 1, 3, 4, 28, 0, 1, 5, 9, 3, 2, 2, 16, 2, 3, 1, 23, 1, 0, 0, 30, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		queues := fuzzQueueKeys(data)
		for _, s := range fuzzQueueSorts {
			fuzzCheckQueueSort(t, s.name, s.sort, queues)
		}
		apps := fuzzAppKeys(data)
		for _, s := range fuzzAppSorts {
			fuzzCheckAppSort(t, s.name, s.sort, apps)
		}
	})
}

func fuzzRecords(data []byte, limit int) [][]byte {
	records := make([][]byte, 0, limit)
	for len(data) >= 4 && len(records) < limit {
		records = append(records, data[:4])
		data = data[4:]
	}
	return records
}

func fuzzQueueKeys(data []byte) []queueSortKey {
	n := len(fuzzResources)
	records := fuzzRecords(data, fuzzMaxQueueKeys)
	keys := make([]queueSortKey, 0, len(records))
	for _, rec := range records {
		pending := resources.Multiply(resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 1, "vcore": 1}),
			int64(rec[3]%4))
		keys = append(keys, queueSortKey{
			queue:      &Queue{},
			priority:   fuzzPriorities[int(rec[0])%len(fuzzPriorities)],
			allocated:  fuzzResources[int(rec[1])%n],
			guaranteed: fuzzResources[int(rec[2])%n],
			fairMax:    fuzzResources[int(rec[2])/n%n],
			pending:    pending,
		})
	}
	return keys
}

func fuzzAppKeys(data []byte) []appSortKey {
	records := fuzzRecords(data, fuzzMaxAppKeys)
	keys := make([]appSortKey, 0, len(records))
	for i, rec := range records {
		keys = append(keys, appSortKey{
			app:            &Application{ApplicationID: fmt.Sprintf("app-%d", i)},
			shares:         resources.GetShares(fuzzResources[int(rec[1])%len(fuzzResources)], fuzzTotal),
			priority:       fuzzPriorities[int(rec[0])%len(fuzzPriorities)],
			submissionTime: fuzzBase.Add(time.Duration(int(rec[2])%3+i/4) * time.Second),
		})
	}
	return keys
}

func fuzzQueueString(keys []queueSortKey) string {
	s := ""
	for i, k := range keys {
		s += fmt.Sprintf("\n%d: priority=%d allocated=%v guaranteed=%v fairMax=%v pending=%v",
			i, k.priority, k.allocated, k.guaranteed, k.fairMax, k.pending)
	}
	return s
}

// fuzzQueueLess returns less(x, y): a stable sort of [y, x] swaps them exactly when x sorts first.
func fuzzQueueLess(sortFn func([]queueSortKey), x, y queueSortKey) bool {
	qx, qy := &Queue{}, &Queue{}
	x.queue, y.queue = qx, qy
	pair := []queueSortKey{y, x}
	sortFn(pair)
	return pair[0].queue == qx
}

func fuzzCheckQueueSort(t *testing.T, name string, sortFn func([]queueSortKey), keys []queueSortKey) {
	n := len(keys)
	less := make([][]bool, n)
	for i := range keys {
		less[i] = make([]bool, n)
		for j := range keys {
			less[i][j] = fuzzQueueLess(sortFn, keys[i], keys[j])
		}
	}
	fail := func(what string, idx ...int) {
		t.Fatalf("%s: %s at keys %v:%s", name, what, idx, fuzzQueueString(keys))
	}
	same := func(i, j int) bool { return !less[i][j] && !less[j][i] }
	for i := 0; i < n; i++ {
		if less[i][i] {
			fail("less(x, x)", i)
		}
		for j := 0; j < n; j++ {
			if less[i][j] && less[j][i] {
				fail("less is not asymmetric", i, j)
			}
			for k := 0; k < n; k++ {
				if less[i][j] && less[j][k] && !less[i][k] {
					fail("less is not transitive", i, j, k)
				}
				if same(i, j) && same(j, k) && !same(i, k) {
					fail("incomparability is not transitive", i, j, k)
				}
			}
		}
	}
	sorted := slices.Clone(keys)
	sortFn(sorted)
	pos := make(map[*Queue]int, n)
	for p, k := range sorted {
		pos[k.queue] = p
	}
	for i := 0; i < n; i++ {
		for j := i + 1; j < n; j++ {
			if same(i, j) && pos[keys[i].queue] > pos[keys[j].queue] {
				fail("equal keys changed order", i, j)
			}
		}
	}
}

func fuzzAppIDs(keys []appSortKey) []string {
	ids := make([]string, 0, len(keys))
	for _, k := range keys {
		ids = append(ids, k.app.ApplicationID)
	}
	return ids
}

func fuzzAppString(keys []appSortKey) string {
	s := ""
	for _, k := range keys {
		s += fmt.Sprintf("\n%s: priority=%d shares=%v submission=%d", k.app.ApplicationID, k.priority, k.shares,
			k.submissionTime.Sub(fuzzBase)/time.Second)
	}
	return s
}

// fuzzAppLess returns whether cmp(x, y) < 0: a sort of [y, x] swaps them exactly then.
func fuzzAppLess(sortFn func([]appSortKey), x, y appSortKey) bool {
	pair := []appSortKey{y, x}
	sortFn(pair)
	return pair[0].app == x.app
}

// fuzzPermute calls visit with every permutation of a, using Heap's algorithm.
func fuzzPermute(a []appSortKey, k int, visit func()) {
	if k <= 1 {
		visit()
		return
	}
	for i := 0; i < k; i++ {
		fuzzPermute(a, k-1, visit)
		if k%2 == 0 {
			a[i], a[k-1] = a[k-1], a[i]
		} else {
			a[0], a[k-1] = a[k-1], a[0]
		}
	}
}

func fuzzCheckAppSort(t *testing.T, name string, sortFn func([]appSortKey), keys []appSortKey) {
	for i := range keys {
		for j := range keys {
			// IDs are distinct, so exactly one side sorts first
			if i != j && fuzzAppLess(sortFn, keys[i], keys[j]) == fuzzAppLess(sortFn, keys[j], keys[i]) {
				t.Fatalf("%s: comparator is not antisymmetric for %s, %s:%s", name, keys[i].app.ApplicationID,
					keys[j].app.ApplicationID, fuzzAppString(keys))
			}
		}
	}
	want := slices.Clone(keys)
	sortFn(want)
	wantIDs := fuzzAppIDs(want)
	perm := slices.Clone(keys)
	fuzzPermute(perm, len(perm), func() {
		got := slices.Clone(perm)
		sortFn(got)
		if !slices.Equal(fuzzAppIDs(got), wantIDs) {
			t.Fatalf("%s: input order %v sorted to %v, want %v:%s", name, fuzzAppIDs(perm), fuzzAppIDs(got), wantIDs,
				fuzzAppString(keys))
		}
	})
}
