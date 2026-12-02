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

// FuzzConfigLoad checks that a config accepted by ParseAndValidateConfig also loads and reloads.
// Run: go test -tags deadlock -fuzz=FuzzConfigLoad -fuzztime=60s -parallel 2 ./pkg/scheduler/
// Not generated: ACLs like " u g", "u  g" and "u g ". Validation accepts them but NewACL rejects them when the
// queue is created.

package scheduler

import (
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/log"
)

const maxTapeRecords = 8

var (
	fuzzRootNames = []string{"root", "a", "Root", "ROOT", ""}
	fuzzNames     = []string{
		"a", "b", "c", "A", "a_b", "a:b", "a b", "a.b", "é", "", // invalid: space, dot, non-ASCII, empty
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", // 65 characters
		"default", "rootx",
	}
	fuzzACLs = []string{"*", " ", "u g", "u1,u2 g1", ""}
	fuzzMax  = []map[string]string{
		nil, {"memory": "100"}, {"memory": "10"}, {"vcores": "10"},
		{"memory": "100", "vcores": "10"}, {"memory": "5"}, {"memory": "100", "vcores": "1"}, {"memory": "bad"},
	}
	fuzzGuaranteed = []map[string]string{
		nil, {"memory": "5"}, {"memory": "50"}, {"memory": "200"},
		{"vcores": "5"}, {"memory": "5", "vcores": "5"}, {"gpu": "1"}, {"memory": "0"},
	}
	fuzzLimits = [][]configs.Limit{
		nil,
		{{Limit: "l1", Users: []string{"u1"}, MaxResources: map[string]string{"memory": "5"}, MaxApplications: 2}},
		{{Limit: "l2", Groups: []string{"g1"}, MaxApplications: 1}},
		{{Limit: "l3", Users: []string{"*"}, MaxResources: map[string]string{"memory": "1000"}}},
	}
	fuzzProperties = []map[string]string{
		nil, {"sample": "value"}, {"application.sort.policy": "fifo"}, {"application.sort.policy": "fair"},
	}
	fuzzRules = []*configs.PlacementRule{
		nil,
		{Name: "fixed", Value: "a"},
		{Name: "fixed", Value: "a", Create: true},
		{Name: "fixed", Value: "root.a.b", Create: true},
		{Name: "user", Create: true},
		{Name: "tag", Value: "namespace", Create: true},
		{Name: "provided", Create: true},
		{Name: "fixed", Value: "a", Create: true, Parent: &configs.PlacementRule{Name: "user", Create: true}},
		{Name: "user", Create: true, Filter: configs.Filter{Type: "deny", Users: []string{"u1"}}},
	}
)

func pick[T any](pool []T, b byte) T {
	return pool[int(b)%len(pool)]
}

// renderTape turns any byte string into a one-partition config: [rootName, rule|rootACL<<4], then
// records [parent, name, acl|max<<4, guaranteed|limit<<4|property<<6], each adding one queue.
func renderTape(tape []byte) ([]byte, error) {
	at := func(i int) byte {
		if i < len(tape) {
			return tape[i]
		}
		return 0
	}
	nodes := []*configs.QueueConfig{{Name: pick(fuzzRootNames, at(0)), SubmitACL: pick(fuzzACLs, at(1)>>4)}}
	parents := []int{-1}
	for i := range maxTapeRecords {
		base := 2 + 4*i
		if base >= len(tape) {
			break
		}
		parent := int(at(base)) % len(nodes)
		q := &configs.QueueConfig{
			Name:       pick(fuzzNames, at(base+1)),
			Resources:  configs.Resources{Max: pick(fuzzMax, at(base+2)>>4), Guaranteed: pick(fuzzGuaranteed, at(base+3)&0x0f)},
			Limits:     pick(fuzzLimits, (at(base+3)>>4)&3),
			Properties: pick(fuzzProperties, at(base+3)>>6),
		}
		if acl := pick(fuzzACLs, at(base+2)&7); at(base+2)&8 == 0 {
			q.SubmitACL = acl
		} else {
			q.AdminACL = acl
		}
		nodes = append(nodes, q)
		parents = append(parents, parent)
	}
	// children are attached last to first so each node is complete before it is copied into its parent
	for i := len(nodes) - 1; i > 0; i-- {
		p := nodes[parents[i]]
		p.Queues = append([]configs.QueueConfig{*nodes[i]}, p.Queues...)
		p.Parent = true
	}
	no := false
	conf := configs.SchedulerConfig{Partitions: []configs.PartitionConfig{{
		Name:       "default",
		Queues:     []configs.QueueConfig{*nodes[0]},
		Preemption: configs.PartitionPreemptionConfig{Enabled: &no},
	}}}
	if rule := pick(fuzzRules, at(1)&0x0f); rule != nil {
		conf.Partitions[0].PlacementRules = []configs.PlacementRule{*rule}
	}
	return yaml.Marshal(conf)
}

func FuzzConfigLoad(f *testing.F) {
	log.UpdateLoggingConfig(map[string]string{"log.level": "WARN"})
	defer log.UpdateLoggingConfig(nil)

	f.Add([]byte{0, 0})
	f.Add([]byte{2, 0}) // root queue named Root (YUNIKORN-3644)
	f.Add([]byte{
		0, 0x34,
		0, 0, 0x10, 0x51, 1, 1, 0x2a, 0x81, 0, 2, 0x33, 0xe4, 3, 4, 0x44, 0x44,
		0, 5, 0x58, 0x07, 0, 11, 0, 0, 0, 12, 0, 0, 0, 1, 0, 0,
	})
	f.Add([]byte{0, 0x02, 0, 0, 0x10, 0x11, 0, 1, 0x00, 0x30})

	f.Fuzz(func(t *testing.T, tape []byte) {
		setupUGM()
		content, err := renderTape(tape)
		if err != nil {
			t.Fatalf("rendering failed: %v", err)
		}
		conf, err := configs.ParseAndValidateConfig(content)
		if err != nil {
			t.Skip("rejected by validation")
		}
		partConf := conf.Partitions[0]
		if _, err = newPartitionContext(partConf, rmID, nil, false); err != nil {
			t.Fatalf("validated config failed to load: %v\n%s", err, content)
		}
		base, err := newBasePartition()
		if err != nil {
			t.Fatalf("base partition failed: %v", err)
		}
		if err = base.updatePartitionDetails(partConf); err != nil {
			t.Fatalf("validated config failed to reload: %v\n%s", err, content)
		}
	})
}
