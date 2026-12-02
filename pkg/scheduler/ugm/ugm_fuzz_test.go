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

package ugm

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/apache/yunikorn-core/pkg/common"
	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/common/resources"
	"github.com/apache/yunikorn-core/pkg/common/security"
	"github.com/apache/yunikorn-core/pkg/log"
)

// FuzzUGMUsage drives a fresh Manager with config updates, usage changes and probes and checks the
// tracked usage against a model: user usage, group usage over the linked apps, parent = sum of children.
// Run: go test -fuzz=FuzzUGMUsage -fuzzminimizetime=5s -parallel 2 ./pkg/scheduler/ugm/
// Not checked: reload equivalence (headroom after UpdateConfig equals a fresh manager given the same
// config and live usage; leads R3, R4). Group limits are never removed by a later config: removal wipes
// ancestor usage (R3) and relinks apps to another group, which the group model does not follow.

const (
	fuzzMaxRecords = 64
	fuzzApps       = 4
)

var (
	fuzzQueues = []string{"root.a", "root.p.c", "root.b"} // root.b is not in the config
	fuzzUsers  = []security.UserGroup{
		{User: "u0", Groups: []string{"g0"}},
		{User: "u1", Groups: []string{"g0", "g1"}},
		{User: "u2"},
	}
	fuzzGroupNames = []string{"g0", "g1", common.Wildcard}
	fuzzLimitQs    = []string{"root", "root.a", "root.p", "root.p.c"}
	fuzzLimitRes   = []map[string]string{nil, {"r0": "6"}, {"r0": "20", "r1": "10"}, {"r1": "3"}}
)

// fuzzSlot is an application with the user and queue it was first used with and its live usage.
type fuzzSlot struct {
	bound bool
	queue int
	user  int
	live  [2]int64
}

func (s *fuzzSlot) isLive() bool {
	return s.live[0] > 0 || s.live[1] > 0
}

func fuzzAppID(i int) string {
	return "app" + strconv.Itoa(i)
}

func fuzzResource(v [2]int64) *resources.Resource {
	return resources.NewResourceFromMap(map[string]resources.Quantity{
		"r0": resources.Quantity(v[0]),
		"r1": resources.Quantity(v[1]),
	})
}

// fuzzConfig builds the queue tree root -> {a, p -> {c}} with one limit per byte.
func fuzzConfig(limits []byte) configs.QueueConfig {
	perQueue := make([][]configs.Limit, len(fuzzLimitQs))
	for _, x := range limits {
		q := int(x & 3)
		l := configs.Limit{MaxResources: fuzzLimitRes[(x>>5)&3]}
		if x&0x80 != 0 {
			l.MaxApplications = 2
		}
		switch p := (x >> 2) & 7; p {
		case 0, 1, 2:
			l.Users = []string{fuzzUsers[p].User}
		case 3:
			l.Users = []string{common.Wildcard}
		case 4, 5:
			l.Groups = []string{fuzzGroupNames[p-4]}
		case 6:
			l.Groups = []string{common.Wildcard}
		default:
			l.Users = []string{fuzzUsers[0].User}
			l.Groups = []string{fuzzGroupNames[0]}
		}
		perQueue[q] = append(perQueue[q], l)
	}
	return configs.QueueConfig{
		Name:   "root",
		Parent: true,
		Limits: perQueue[0],
		Queues: []configs.QueueConfig{
			{Name: "a", Limits: perQueue[1]},
			{Name: "p", Parent: true, Limits: perQueue[2], Queues: []configs.QueueConfig{
				{Name: "c", Limits: perQueue[3]},
			}},
		},
	}
}

// fuzzValidate runs the production validator; only configs it accepts reach the manager.
func fuzzValidate(root configs.QueueConfig) (configs.QueueConfig, bool) {
	conf := &configs.SchedulerConfig{Partitions: []configs.PartitionConfig{{Name: "default", Queues: []configs.QueueConfig{root}}}}
	if err := configs.Validate(conf); err != nil {
		return root, false
	}
	return conf.Partitions[0].Queues[0], true
}

func orEmpty(r *resources.Resource) *resources.Resource {
	if r == nil {
		return resources.NewResource()
	}
	return r
}

// checkChildSums asserts parent usage equals the sum of its children; nil counts as zero.
func checkChildSums(qt *QueueTracker, owner string) error {
	if len(qt.childQueueTrackers) > 0 {
		sum := resources.NewResource()
		for _, child := range qt.childQueueTrackers {
			sum.AddTo(orEmpty(child.resourceUsage))
		}
		if !resources.Equals(orEmpty(qt.resourceUsage), sum) {
			return fmt.Errorf("%s queue %s usage %v != sum of children %v", owner, qt.queuePath, qt.resourceUsage, sum)
		}
	}
	for _, child := range qt.childQueueTrackers {
		if err := checkChildSums(child, owner); err != nil {
			return err
		}
	}
	return nil
}

// checkUGM compares the manager with the model. A nil resource counts as zero and resources.Equals
// treats a missing key as zero, so only a different non-zero value fails.
func checkUGM(m *Manager, slots *[fuzzApps]fuzzSlot) error {
	for ui, u := range fuzzUsers {
		var want [2]int64
		for _, s := range slots {
			if s.bound && s.user == ui {
				want[0] += s.live[0]
				want[1] += s.live[1]
			}
		}
		if got := orEmpty(m.GetUserResources(u.User)); !resources.Equals(got, fuzzResource(want)) {
			return fmt.Errorf("user %s usage %v, model %v", u.User, got, want)
		}
	}
	for _, g := range fuzzGroupNames {
		var want [2]int64
		for ai, s := range slots {
			if !s.bound {
				continue
			}
			ut := m.GetUserTracker(fuzzUsers[s.user].User)
			if ut != nil && ut.getGroupForApp(fuzzAppID(ai)) == g {
				want[0] += s.live[0]
				want[1] += s.live[1]
			}
		}
		if got := orEmpty(m.GetGroupResources(g)); !resources.Equals(got, fuzzResource(want)) {
			return fmt.Errorf("group %s usage %v, linked apps %v", g, got, want)
		}
	}
	for _, ut := range m.GetUserTrackers() {
		if err := checkChildSums(ut.queueTracker, "user "+ut.userName); err != nil {
			return err
		}
	}
	for _, gt := range m.GetGroupTrackers() {
		if err := checkChildSums(gt.queueTracker, "group "+gt.groupName); err != nil {
			return err
		}
	}
	return nil
}

func runUGMFuzz(t *testing.T, data []byte) {
	m := newManager()
	var slots [fuzzApps]fuzzSlot
	bind := func(s *fuzzSlot, q, u byte) {
		if !s.bound {
			s.bound, s.queue, s.user = true, int(q)%len(fuzzQueues), int(u)%len(fuzzUsers)
		}
	}
	var kept [4][8]byte
	var has [4][8]bool
	n := min(len(data)/4, fuzzMaxRecords)
	for i := 0; i < n; i++ {
		op, a, b, c := data[4*i], data[4*i+1], data[4*i+2], data[4*i+3]
		s := &slots[int(a)%fuzzApps]
		appID := fuzzAppID(int(a) % fuzzApps)
		switch op % 4 {
		case 0:
			k, h := kept, has
			var limits []byte
			for _, x := range []byte{a, b, c} {
				if q, p := x&3, (x>>2)&7; p >= 4 {
					k[q][p], h[q][p] = x, true
				} else {
					limits = append(limits, x)
				}
			}
			for q := range k {
				for p := range k[q] {
					if h[q][p] {
						limits = append(limits, k[q][p])
					}
				}
			}
			conf, ok := fuzzValidate(fuzzConfig(limits))
			if !ok {
				continue
			}
			kept, has = k, h
			if err := m.UpdateConfig(conf, "root"); err != nil {
				t.Logf("config rejected: %v", err)
			}
		case 1:
			bind(s, a/4, b)
			inc := [2]int64{1 + int64(c%16), 1 + int64(c>>4)}
			m.IncreaseTrackedResource(fuzzQueues[s.queue], appID, fuzzResource(inc), fuzzUsers[s.user])
			s.live[0] += inc[0]
			s.live[1] += inc[1]
		case 2:
			if !s.isLive() {
				continue
			}
			var dec [2]int64
			for k, x := range []byte{b, c} {
				dec[k] = min(int64(x%17), s.live[k])
				if x&0x80 != 0 {
					dec[k] = s.live[k]
				}
			}
			s.live[0] -= dec[0]
			s.live[1] -= dec[1]
			m.DecreaseTrackedResource(fuzzQueues[s.queue], appID, fuzzResource(dec), fuzzUsers[s.user], !s.isLive())
		default:
			bind(s, b>>1, b>>3)
			if b&1 == 0 {
				m.Headroom(fuzzQueues[s.queue], appID, fuzzUsers[s.user])
			} else {
				m.CanRunApp(fuzzQueues[s.queue], appID, fuzzUsers[s.user])
			}
		}
		if err := checkUGM(m, &slots); err != nil {
			t.Fatalf("after record %d %v of %x: %v", i, []byte{op, a, b, c}, data[:4*n], err)
		}
	}
}

func FuzzUGMUsage(f *testing.F) {
	log.UpdateLoggingConfig(map[string]string{"log.level": "WARN"})
	defer log.UpdateLoggingConfig(nil)

	// increase then full decrease with removeApp
	f.Add([]byte{1, 0, 0, 0x33, 2, 0, 0x80, 0x80})
	// two apps of one user in two queues
	f.Add([]byte{1, 0, 0, 0x22, 1, 5, 0, 0x11, 2, 1, 3, 0})
	// user in two groups with group limits at root and root.a
	f.Add([]byte{0, 53, 48, 0, 1, 0, 1, 0x44, 1, 1, 1, 0x22, 2, 0, 0x80, 0x80})
	// config update between increases
	f.Add([]byte{1, 0, 0, 0x33, 0, 1<<5 | 3<<2, 0, 0, 1, 0, 0, 0x11, 2, 0, 0x80, 0x80})
	// config with a limit that has no values, which the validator rejects
	f.Add([]byte("0\x107A1A1070\"01#0027001000"))
	f.Fuzz(runUGMFuzz)
}
