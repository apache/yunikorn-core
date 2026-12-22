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

// FuzzPlacement submits one application to a partition with a fuzzed rule chain and checks that placement
// does not panic, that an accepted app sits in an existing leaf queue it may submit to (unless forced), and
// that a rejected app is not in the partition and its queue path names no existing queue. Run: go test -fuzz '^FuzzPlacement$' -parallel 2 ./pkg/scheduler/

package scheduler

import (
	"strings"
	"testing"

	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/common/security"
	"github.com/apache/yunikorn-core/pkg/log"
	"github.com/apache/yunikorn-core/pkg/scheduler/objects"
	"github.com/apache/yunikorn-core/pkg/scheduler/placement/types"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

var (
	placementLongName = strings.Repeat("q", 65)
	placementACLs     = []string{"*", "", "testuser", "other"}
	placementUsers    = []string{"testuser", "other", "build$", "system:serviceaccount:kube-system:sa", "a.b", "", placementLongName}
	placementNS       = []string{"", "leaf", "dev", "root.leaf", "root.dev.team", "root.default", "root.new", "Bad Name", placementLongName, "dev.team", "root.dev"}
	placementQueues   = []string{"", "root.leaf", "root.default", "root.dev.x", "root.leaf.x", "leaf", "root.dev", "root.new.q", "ROOT.LEAF", placementLongName}
	placementKinds    = []string{types.Provided, types.User, types.Fixed, types.Tag, types.Recovery}
	placementValues   = []string{"root.leaf", "leaf", "dev", "dev.team", "root.dev.team", "root.default", "root.new", "namespace", "missing", "build$", placementLongName, "default", "rootx", "root"}
	placementFilters  = [][]string{nil, {"testuser"}, {"other"}, {"^test.*"}, {"testuser", "other"}, {"build$"}, {"("}, {"system:serviceaccount:kube-system:sa"}}
)

type placementReader struct{ data []byte }

// next returns 0 once the input is exhausted so any byte string decodes.
func (r *placementReader) next() byte {
	if len(r.data) == 0 {
		return 0
	}
	b := r.data[0]
	r.data = r.data[1:]
	return b
}

func placementPick[T any](pool []T, b byte) T {
	return pool[int(b)%len(pool)]
}

func placementRule(kind, value, flags, filter byte) configs.PlacementRule {
	rule := configs.PlacementRule{
		Name:   placementPick(placementKinds, kind),
		Value:  placementPick(placementValues, value),
		Create: flags&1 == 1,
		Filter: configs.Filter{
			Type:  placementPick([]string{"", "allow", "deny"}, filter),
			Users: placementPick(placementFilters, filter>>2),
		},
	}
	switch (flags >> 1) % 4 {
	case 1:
		rule.Parent = &configs.PlacementRule{Name: types.User}
	case 2:
		rule.Parent = &configs.PlacementRule{Name: types.Fixed, Value: "dev"}
	case 3:
		rule.Parent = &configs.PlacementRule{Name: types.Tag, Value: "namespace"}
	}
	return rule
}

func FuzzPlacement(f *testing.F) {
	// header: root ACL, leaf ACL, root.default, user, namespace, forced, requested queue, spare; then rules
	f.Add([]byte{0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0})                                  // provided into root.leaf
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 0})                                  // user rule with create
	f.Add([]byte{0, 0, 0, 0, 2, 0, 0, 0, 3, 7, 7, 0})                                  // tag rule, parent tag
	f.Add([]byte{2, 1, 0, 1, 0, 1, 1, 0, 0, 0, 0, 0})                                  // forced, denying ACLs
	f.Add([]byte{2, 3, 1, 0, 3, 0, 1, 0, 3, 7, 0, 0, 2, 0, 1, 0, 0, 0, 0, 0, 1, 0, 0}) // three-rule chain
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 2, 12, 1, 0})                                 // fixed value rootx with create (YUNIKORN-3643)

	log.UpdateLoggingConfig(map[string]string{"log.level": "WARN"})
	defer log.UpdateLoggingConfig(nil)

	f.Fuzz(func(t *testing.T, data []byte) {
		r := &placementReader{data: data}
		rootACL, leafACL := placementPick(placementACLs, r.next()), placementPick(placementACLs, r.next())
		hasDefault := r.next()&1 == 1
		user := placementPick(placementUsers, r.next())
		namespace := placementPick(placementNS, r.next())
		forced := r.next()&1 == 1
		requested := placementPick(placementQueues, r.next())
		r.next()

		var rules []configs.PlacementRule
		for i := 0; i < 3 && len(r.data) >= 4; i++ {
			rules = append(rules, placementRule(r.next(), r.next(), r.next(), r.next()))
		}

		enabled := false
		root := configs.QueueConfig{
			Name:      "root",
			Parent:    true,
			SubmitACL: rootACL,
			Queues: []configs.QueueConfig{
				{Name: "leaf", SubmitACL: leafACL},
				{Name: "dev", Parent: true},
			},
		}
		if hasDefault {
			root.Queues = append(root.Queues, configs.QueueConfig{Name: "default"})
		}
		conf := &configs.SchedulerConfig{Partitions: []configs.PartitionConfig{{
			Name:           "test",
			Queues:         []configs.QueueConfig{root},
			PlacementRules: rules,
			Preemption:     configs.PartitionPreemptionConfig{Enabled: &enabled},
		}}}
		if err := configs.Validate(conf); err != nil {
			t.Skip()
		}

		setupUGM()
		pc, err := newPartitionContext(conf.Partitions[0], rmID, nil, false)
		if err != nil {
			t.Fatalf("validated config failed to load: %v", err)
		}

		tags := map[string]string{"namespace": namespace}
		if forced {
			tags[siCommon.AppTagCreateForce] = "true"
		}
		ugi := security.UserGroup{User: user, Groups: []string{"testgroup"}}
		app := objects.NewApplication(&si.AddApplicationRequest{
			ApplicationID: "app-1",
			QueueName:     requested,
			PartitionName: "test",
			Tags:          tags,
		}, ugi, nil, rmID)

		if err = pc.AddApplication(app); err != nil {
			path := app.GetQueuePath()
			if pc.GetApplication(app.ApplicationID) != nil || (path != "" && pc.GetQueue(path) != nil) {
				t.Fatalf("rejected app (%v): in partition %v, queue path %q", err, pc.GetApplication(app.ApplicationID) != nil, path)
			}
			return
		}
		queue := pc.GetQueue(app.GetQueuePath())
		switch {
		case pc.GetApplication(app.ApplicationID) != app:
			t.Fatal("accepted app is not in the partition")
		case queue == nil || app.GetQueue() != queue:
			t.Fatalf("accepted app queue %q does not exist in the partition", app.GetQueuePath())
		case !queue.IsLeafQueue():
			t.Fatalf("accepted app placed in non-leaf queue %s", queue.GetQueuePath())
		case !forced && !queue.CheckSubmitAccess(ugi):
			t.Fatalf("app placed in %s without submit access", queue.GetQueuePath())
		}
	})
}
