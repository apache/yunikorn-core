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

package objects

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gotest.tools/v3/assert"

	"github.com/apache/yunikorn-core/pkg/common"
	"github.com/apache/yunikorn-core/pkg/common/resources"
	evtMock "github.com/apache/yunikorn-core/pkg/events/mock"
	"github.com/apache/yunikorn-core/pkg/mock"
	"github.com/apache/yunikorn-core/pkg/plugins"
	"github.com/apache/yunikorn-core/pkg/rmproxy/rmevent"
	schedEvt "github.com/apache/yunikorn-core/pkg/scheduler/objects/events"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

const alloc = "alloc"

var testBaseTime = time.Date(2026, 1, 1, 12, 30, 0, 0, time.UTC)

func creatApp1(
	childQ1 *Queue,
	node1 *Node,
	node2 *Node,
	app1Rec map[string]resources.Quantity,
	appQueueMapping *AppQueueMapping,
) (*Allocation, *Allocation, error) {
	return creatApp1WithTwoDifferentAllocations(childQ1, node1, node2, app1Rec, app1Rec, appQueueMapping)
}

func creatApp1WithTwoDifferentAllocations(
	childQ1 *Queue,
	node1 *Node,
	node2 *Node,
	app1Rec map[string]resources.Quantity,
	app2Rec map[string]resources.Quantity, appQueueMapping *AppQueueMapping,
) (*Allocation, *Allocation, error) {
	app1 := newApplication(appID1, "default", childQ1.QueuePath)
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(app1Rec))
	ask1.createTime = time.Now().Add(-1 * time.Hour)
	if err := app1.AddAllocationAsk(ask1); err != nil {
		return nil, nil, err
	}
	ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(app2Rec))
	ask2.createTime = time.Now()
	if err := app1.AddAllocationAsk(ask2); err != nil {
		return nil, nil, err
	}

	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(app1Rec))
	alloc1.createTime = ask1.createTime
	if err := app1.AddAllocation(alloc1); err != nil {
		return nil, nil, err
	}
	if !node1.TryAddAllocation(alloc1) {
		return nil, nil, fmt.Errorf("node alloc1 failed")
	}
	var alloc2 *Allocation
	if node2 != nil {
		alloc2 = newAllocationWithKey("alloc2", appID1, nodeID2, resources.NewResourceFromMap(app2Rec))
		alloc2.createTime = ask2.createTime
		if err := app1.AddAllocation(alloc2); err != nil {
			return nil, nil, err
		}
		if !node2.TryAddAllocation(alloc2) {
			return nil, nil, fmt.Errorf("node alloc2 failed")
		}
	} else {
		alloc2 = newAllocationWithKey("alloc2", appID1, nodeID1, resources.NewResourceFromMap(app2Rec))
		alloc2.createTime = ask2.createTime
		err := app1.AddAllocation(alloc2)
		if err != nil {
			return nil, nil, err
		}
		if !node1.TryAddAllocation(alloc2) {
			return nil, nil, fmt.Errorf("node alloc2 failed")
		}
	}

	if err := childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()); err != nil {
		return nil, nil, err
	}
	if err := childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()); err != nil {
		return nil, nil, err
	}

	return alloc1, alloc2, nil
}

func creatApp2(
	childQ2 *Queue,
	app2Res map[string]resources.Quantity,
	allocID string,
	appQueueMapping *AppQueueMapping,
) (*Application, *Allocation, error) {
	app2 := newApplication(appID2, "default", childQ2.QueuePath)
	app2.SetQueue(childQ2)
	childQ2.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ2)
	ask3 := newAllocationAsk(allocID, appID2, resources.NewResourceFromMap(app2Res))
	if err := app2.AddAllocationAsk(ask3); err != nil {
		return nil, nil, err
	}

	return app2, ask3, nil
}

func resetNode(node *Node) {
	for _, v := range node.allocations {
		node.RemoveAllocation(v.allocationKey)
	}
	node.reservations = make(map[string]*reservation)
}

func resetQ(t *testing.T, queue *Queue) {
	for _, v := range queue.GetCopyOfApps() {
		for _, a := range v.allocations {
			v.RemoveAllocation(a.allocationKey, si.TerminationType_STOPPED_BY_RM)
			err := queue.DecAllocatedResource(a.GetAllocatedResource())
			assert.NilError(t, err)
		}
		for _, req := range v.requests {
			v.RemoveAllocationAsk(req.allocationKey)
		}
		for _, r := range v.reservations {
			v.unReserveInternal(r)
		}
		v.queue.UnReserve(v.ApplicationID, len(v.reservations))
		queue.RemoveApplication(v)
	}
	queue.applications = make(map[string]*Application)
}

func TestCheckPreconditions(t *testing.T) {
	node := newNode("node1", map[string]resources.Quantity{"first": 5})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "5"})
	assert.NilError(t, err)
	childQ, err := createManagedQueueGuaranteed(rootQ, "child", false, map[string]string{"first": "5"}, map[string]string{"first": "5"}, nil)
	assert.NilError(t, err)
	app := newApplication(appID1, "default", "root.child")
	app.SetQueue(childQ)
	childQ.AddApplication(app)
	ask := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	ask.allowPreemptOther = true
	ask.createTime = time.Now().Add(-1 * time.Minute)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err)
	// the checks run without a preemptor: they only need the ask, its queue and the delay
	preemptionDelay := 30 * time.Second

	// success case
	assert.Assert(t, CheckPreconditions(ask, childQ, preemptionDelay), "preconditions failed")
	ask.preemptCheckTime = time.Now().Add(-1 * time.Minute)

	// verify that an ask without a guarantee on its queue path is disqualified, a guarantee on a parent is enough
	noGuaranteeQ, err := createManagedQueue(rootQ, "noguarantee", false, map[string]string{"first": "5"})
	assert.NilError(t, err)
	assert.Assert(t, !CheckPreconditions(ask, noGuaranteeQ, preemptionDelay), "preconditions succeeded without a guarantee on the queue path")
	guaranteedParentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "5"}, map[string]string{"first": "5"}, nil)
	assert.NilError(t, err)
	leafQ, err := createManagedQueue(guaranteedParentQ, "leaf", false, map[string]string{"first": "5"})
	assert.NilError(t, err)
	assert.Assert(t, CheckPreconditions(ask, leafQ, preemptionDelay), "preconditions failed with a guarantee on the parent queue")
	ask.preemptCheckTime = time.Now().Add(-1 * time.Minute)

	// verify ask which opted-out of preempting others is disqualified
	ask.allowPreemptOther = false
	assert.Assert(t, !CheckPreconditions(ask, childQ, preemptionDelay), "preconditions succeeded when ask doesn't allow preempt other")
	ask.allowPreemptOther = true
	assert.Assert(t, CheckPreconditions(ask, childQ, preemptionDelay), "preconditions failed")
	ask.preemptCheckTime = time.Now().Add(-1 * time.Minute)

	// verify previously triggered preemption disqualifies ask
	ask.MarkTriggeredPreemption()
	assert.Assert(t, !CheckPreconditions(ask, childQ, preemptionDelay), "preconditions succeeded when ask has already triggered preemption")
	ask.preemptionTriggered = false
	assert.Assert(t, CheckPreconditions(ask, childQ, preemptionDelay), "preconditions failed")
	ask.preemptCheckTime = time.Now().Add(-1 * time.Minute)

	// verify that ask requiring a specific node is disqualified
	ask.SetRequiredNode("node1")
	assert.Assert(t, !CheckPreconditions(ask, childQ, preemptionDelay), "preconditions succeeded with ask requiring a specific node")
	ask.SetRequiredNode("")
	assert.Assert(t, CheckPreconditions(ask, childQ, preemptionDelay), "preconditions failed")
	ask.preemptCheckTime = time.Now().Add(-1 * time.Minute)

	// verify that recently created ask is disqualified
	ask.createTime = time.Now()
	assert.Assert(t, !CheckPreconditions(ask, childQ, preemptionDelay), "preconditions succeeded with newly-created ask")
	ask.createTime = time.Now().Add(-1 * time.Minute)
	assert.Assert(t, CheckPreconditions(ask, childQ, preemptionDelay), "preconditions failed")
	ask.preemptCheckTime = time.Now().Add(-1 * time.Minute)

	// verify that recently checked ask is disqualified
	ask.preemptCheckTime = time.Now()
	assert.Assert(t, !CheckPreconditions(ask, childQ, preemptionDelay), "preconditions succeeded with recently tried ask")
	getNode := func(nodeID string) *Node {
		return node
	}
	preemptionAttemptsRemaining := 1
	result := app.tryAllocate(resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}), true, 1*time.Second, &preemptionAttemptsRemaining, iterator, iterator, getNode)
	assert.Check(t, result == nil, "unexpected result")
	assertAllocationLog(t, ask, []string{common.PreemptionPreconditionsFailed, common.PreemptionDoesNotHelp})
	ask.preemptCheckTime = time.Now().Add(-1 * time.Minute)
	assert.Assert(t, CheckPreconditions(ask, childQ, preemptionDelay), "preconditions failed")
	assert.Assert(t, !CheckPreconditions(ask, childQ, preemptionDelay), "preconditions succeeded on successive run")
}

func TestCheckPreemptionQueueGuarantees(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode("node1", map[string]resources.Quantity{"first": 20})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node, nil, map[string]resources.Quantity{"first": 5}, appQueueMapping)
	assert.NilError(t, err)
	assert.Assert(t, alloc1 != nil, "alloc1 should not be nil")
	assert.Assert(t, alloc2 != nil, "alloc2 should not be nil")

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	childQ2.incPendingResource(ask3.GetAllocatedResource())
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// positive case
	assert.Assert(t, preemptor.checkPreemptionQueueGuarantees(), "queue guarantees fail")

	// verify too large of a resource will not succeed
	ask3.allocatedResource = resources.NewResourceFromMap(map[string]resources.Quantity{"first": 25})
	assert.Assert(t, !preemptor.checkPreemptionQueueGuarantees(), "queue guarantees did not fail")
	result, _ := preemptor.TryPreemption()
	assert.Assert(t, result == nil, "no result")
	assert.Equal(t, ask3.GetAllocationLog()[0].Message, common.PreemptionDoesNotGuarantee)
}

func TestCheckPreemptionQueueGuaranteesWithNoGuaranteedResources(t *testing.T) {
	var tests = []struct {
		testName         string
		expected         bool
		parentGuaranteed map[string]string
		childGuaranteed  map[string]string
		expectedLog      []string
	}{
		{"NoGuaranteed", false, map[string]string{}, map[string]string{}, []string{common.PreemptionDoesNotGuarantee}},
		// Parent is already at its guaranteed quota (10/10) and child2 has no guaranteed quota of its own,
		// so shared ancestor exemption does not apply and child1's allocations cannot be preempted.
		{"ParentGuaranteed", false, map[string]string{"first": "10"}, map[string]string{}, []string{}},
		{"ChildGuaranteed", true, map[string]string{}, map[string]string{"first": "5"}, []string{}},
		{"BothGuaranteed", true, map[string]string{"first": "10"}, map[string]string{"first": "5"}, []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.testName, func(t *testing.T) {
			appQueueMapping := NewAppQueueMapping()
			node := newNode("node1", map[string]resources.Quantity{"first": 20})
			node2 := newNode("node2", map[string]resources.Quantity{"first": 20})
			iterator := getNodeIteratorFn(node, node2)
			rootQ, err := createRootQueue(map[string]string{"first": "20"})
			assert.NilError(t, err)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{}, tt.parentGuaranteed, appQueueMapping)
			assert.NilError(t, err)
			childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{}, map[string]string{"first": "5"}, appQueueMapping)
			assert.NilError(t, err)
			childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{}, tt.childGuaranteed, appQueueMapping)
			assert.NilError(t, err)

			alloc1, alloc2, err := creatApp1(childQ1, node, node2, map[string]resources.Quantity{"first": 5}, appQueueMapping)
			assert.NilError(t, err)
			assert.Assert(t, alloc1 != nil, "alloc1 should not be nil")
			assert.Assert(t, alloc2 != nil, "alloc2 should not be nil")

			app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5}, "alloc3", appQueueMapping)
			assert.NilError(t, err)

			childQ2.incPendingResource(ask3.GetAllocatedResource())
			headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
			preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)
			result, ok := preemptor.TryPreemption()
			assert.Equal(t, tt.expected, ok, "unexpected resultType")
			assert.Equal(t, tt.expected, result != nil, "unexpected resultType")
			gotLogs := make([]string, 0, len(ask3.GetAllocationLog()))
			for _, entry := range ask3.GetAllocationLog() {
				gotLogs = append(gotLogs, entry.Message)
			}
			assert.DeepEqual(t, tt.expectedLog, gotLogs)
		})
	}
}

func TestIsAskQueueUnderGuaranteed(t *testing.T) {
	var tests = []struct {
		testName    string
		askResource *resources.Resource
		askQueue    *resources.Resource
		expected    bool
	}{
		{"matching res types with +ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}), true},
		{"matching res types with zero value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 0}), true},
		{"matching res types with -ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": -10}), false},
		{"matching res types, one with -ve value and another with +ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1, "second": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "second": -10}), false},
		{"both matching res types  with +ve value and non matching res types with -ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "second": -10}), true},
		{"both matching res types  with -ve value and non matching res types with +ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": -10, "second": 10}), false},
		{"both matching res types  with +ve value and non matching res types", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1, "third": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}), true},
		{"both matching res types  with -ve value and non matching res types", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1, "third": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": -10}), false},
	}

	for _, tt := range tests {
		t.Run(tt.testName, func(t *testing.T) {
			assert.Equal(t, isAskQueueUnderGuaranteed(tt.askResource, tt.askQueue), tt.expected)
		})
	}
}

func TestIsVictimQueueOverGuaranteed(t *testing.T) {
	var tests = []struct {
		testName    string
		askResource *resources.Resource
		victimQueue *resources.Resource
		expected    bool
	}{
		{"matching res types with +ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}), false},
		{"matching res types with zero value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 0}), false},
		{"matching res types with -ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": -10}), true},
		{"matching res types, one with -ve value and another with +ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1, "second": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "second": -10}), true},
		{"both matching res types  with +ve value and non matching res types with -ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "second": -10}), false},
		{"both matching res types  with -ve value and non matching res types with +ve value", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": -10, "second": 10}), true},
		{"both matching res types  with +ve value and non matching res types", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1, "third": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}), false},
		{"both matching res types  with -ve value and non matching res types", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1, "third": 1}), resources.NewResourceFromMap(map[string]resources.Quantity{"first": -10}), true},
	}

	for _, tt := range tests {
		t.Run(tt.testName, func(t *testing.T) {
			assert.Equal(t, isVictimQueueOverGuaranteed(tt.askResource, tt.victimQueue), tt.expected)
		})
	}
}

func TestSortVictimsForPreemption(t *testing.T) {
	res := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	createTime := time.Unix(1700000000, 0)
	newVictim := func(key string, allowPreemptSelf, originator bool, priority int32, created time.Time) *Allocation {
		victim := createAllocation(key, "app1", nodeID1, allowPreemptSelf, originator, priority, false, res)
		victim.createTime = created
		return victim
	}
	tests := []struct {
		name     string
		input    []*Allocation
		expected []string
	}{
		{
			name: "originator, allow-preempt-self and priority ordering",
			input: []*Allocation{
				newVictim("optedOutPod", false, false, 10, createTime),
				newVictim("originatorPod", true, true, 10, createTime),
				newVictim("regularPod", true, false, 10, createTime),
				newVictim("regularLowOlder", true, false, 5, createTime.Add(-2*time.Minute)),
				newVictim("regularLowNewer", true, false, 5, createTime.Add(-time.Minute)),
				newVictim("optedOutOriginatorPod", false, true, 10, createTime),
			},
			expected: []string{"regularLowNewer", "regularLowOlder", "regularPod", "optedOutPod", "originatorPod", "optedOutOriginatorPod"},
		},
		{
			name: "originator and allow-preempt-self before creation time",
			input: []*Allocation{
				newVictim("optedOutPod", false, false, 10, createTime.Add(time.Second)),
				newVictim("originatorPod", true, true, 10, createTime.Add(2*time.Second)),
				newVictim("regularPod", true, false, 10, createTime),
				newVictim("optedOutOriginatorPod", false, true, 10, createTime.Add(3*time.Second)),
			},
			expected: []string{"regularPod", "optedOutPod", "originatorPod", "optedOutOriginatorPod"},
		},
		{
			name: "creation time before allocation key",
			input: []*Allocation{
				newVictim("alloc-c", true, false, 10, createTime),
				newVictim("alloc-z", true, false, 10, createTime.Add(time.Second)),
				newVictim("alloc-a", true, false, 10, createTime),
				newVictim("alloc-b", true, false, 10, createTime),
			},
			expected: []string{"alloc-z", "alloc-a", "alloc-b", "alloc-c"},
		},
		{
			name: "same ordering with different input order",
			input: []*Allocation{
				newVictim("alloc-b", true, false, 10, createTime),
				newVictim("alloc-c", true, false, 10, createTime),
				newVictim("alloc-a", true, false, 10, createTime),
				newVictim("alloc-z", true, false, 10, createTime.Add(time.Second)),
			},
			expected: []string{"alloc-z", "alloc-a", "alloc-b", "alloc-c"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			allocationsByNode := map[string][]*Allocation{
				nodeID1: tt.input,
			}
			sortVictimsForPreemption(allocationsByNode)

			allocations := allocationsByNode[nodeID1]
			keys := make([]string, len(allocations))
			for i, allocation := range allocations {
				keys[i] = allocation.GetAllocationKey()
			}
			assert.DeepEqual(t, keys, tt.expected)
		})
	}
}

func TestTryPreemption(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "pods": 5})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20", "pods": "5"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc2"}, 0, 0),
	}
	wrongNodes := make(map[string]int, 1)
	wrongNodes[nodeID2] = 10
	rightNodes := make(map[string]int, 1)
	rightNodes[nodeID1] = 10
	tests := []struct {
		name            string
		mockPlugin      *mock.PreemptionPredicatePlugin
		result          bool
		mockPluginError error
	}{
		{"prefilter fails", mock.NewPreemptionPredicatePlugin(preemptions, nil, true, false), false, errors.New("fail")},
		{"prefilter passes but none of the node from iterator is available in feasible nodes", mock.NewPreemptionPredicatePlugin(preemptions, wrongNodes, false, false), false, nil},
		{"prefilter pass with expected feasible nodes, filter fails", mock.NewPreemptionPredicatePlugin(preemptions, rightNodes, false, true), false, errors.New("fail")},
		{"both prefilter and filter passes with correct feasible nodes", mock.NewPreemptionPredicatePlugin(preemptions, rightNodes, false, false), true, nil},
		{"both prefilter and filter passes with empty feasible nodes", mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false), true, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			alloc1, alloc2, err := creatApp1(childQ1, node, nil, map[string]resources.Quantity{"first": 5, "pods": 1}, appQueueMapping)
			assert.NilError(t, err)
			app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5, "pods": 1}, "alloc3", appQueueMapping)
			assert.NilError(t, err)
			childQ2.incPendingResource(ask3.GetAllocatedResource())
			eventSystem := evtMock.NewEventSystem()
			ask3.askEvents = schedEvt.NewAskEvents(eventSystem)
			headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
			preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)
			plugins.RegisterSchedulerPlugin(tt.mockPlugin)
			result, ok := preemptor.TryPreemption()
			if tt.result {
				assert.Assert(t, result != nil, "no result")
				assert.NilError(t, tt.mockPlugin.GetPredicateError())
				assert.Assert(t, ok, "no victims found")
				assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
				assert.Check(t, !alloc1.IsPreempted(), "alloc1 not preempted")
				assert.Check(t, alloc2.IsPreempted(), "alloc2 preempted")
				childQ1.DecPreemptingResource(alloc1.GetAllocatedResource())
				assert.Equal(t, len(ask3.GetAllocationLog()), 0)
			} else {
				assert.Assert(t, result == nil, "no result")
			}
			if tt.mockPluginError != nil {
				assert.ErrorContains(t, tt.mockPlugin.GetPredicateError(), tt.mockPluginError.Error())
				assert.Equal(t, 1, len(eventSystem.Events))
				event := eventSystem.Events[0]
				assert.Assert(t, strings.Contains(event.Message, "plugin failed"))
			}
			// reset
			resetNode(node)
			resetQ(t, childQ1)
			resetQ(t, childQ2)
			plugins.UnregisterSchedulerPlugins()
		})
	}
}

func TestTryPreemption_SendEvent(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "pods": 5})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20", "pods": "5"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node, nil, map[string]resources.Quantity{"first": 5, "pods": 1}, appQueueMapping)
	assert.NilError(t, err)

	eventSystem := evtMock.NewEventSystem()
	events := schedEvt.NewAskEvents(eventSystem)
	alloc2.askEvents = events

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5, "pods": 1}, "alloc3", appQueueMapping)
	assert.NilError(t, err)
	childQ2.incPendingResource(ask3.GetAllocatedResource())

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc2"}, 0, 0),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.NilError(t, plugin.GetPredicateError())
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 not preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 preempted")
	assert.Equal(t, 1, len(eventSystem.Events))
	event := eventSystem.Events[0]
	assert.Equal(t, alloc2.applicationID, event.ReferenceID)
	assert.Equal(t, alloc2.allocationKey, event.ObjectID)
	assert.Equal(t, si.EventRecord_NONE, event.EventChangeType)
	assert.Equal(t, si.EventRecord_DETAILS_NONE, event.EventChangeDetail)
	assert.Equal(t, si.EventRecord_REQUEST, event.Type)
	assert.Equal(t, fmt.Sprintf("Preempted by %s from application %s in %s", "alloc3", appID2, "root.parent.child2"), event.Message)
	assert.Equal(t, len(ask3.GetAllocationLog()), 0)
}

func TestTryAllocateDoesNotWaitForPreemptionRMReply(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "pods": 2})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20", "pods": "4"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20", "pods": "4"}, map[string]string{"first": "10", "pods": "2"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{"first": "10", "pods": "2"}, map[string]string{"first": "5", "pods": "1"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "10", "pods": "2"}, map[string]string{"first": "5", "pods": "1"}, appQueueMapping)
	assert.NilError(t, err)

	_, _, err = creatApp1(childQ1, node, nil, map[string]resources.Quantity{"first": 5, "pods": 1}, appQueueMapping)
	assert.NilError(t, err)
	app, ask, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5, "pods": 1}, "alloc3", appQueueMapping)
	assert.NilError(t, err)
	ask.allowPreemptOther = true

	plugin := mock.NewPreemptionPredicatePlugin([]mock.Preemption{
		mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc2"}, 0, 0),
	}, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	releaseReceived := make(chan *rmevent.RMReleaseAllocationEvent, 1)
	app.rmEventHandler = &mockAppEventHandler{callback: func(ev any) {
		if releaseEvent, ok := ev.(*rmevent.RMReleaseAllocationEvent); ok {
			releaseReceived <- releaseEvent
		}
	}}

	resultReceived := make(chan *AllocationResult, 1)
	remaining := 1
	go func() {
		resultReceived <- app.tryAllocate(
			resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 2}),
			true, 0, &remaining, iterator, iterator, func(string) *Node { return node })
	}()
	releaseEvent := waitForRMReleaseEvent(t, releaseReceived)
	var result *AllocationResult
	select {
	case result = <-resultReceived:
	case <-time.After(time.Second):
		t.Fatal("allocation waited for a preemption RM reply")
	}

	assert.Assert(t, result != nil)
	assert.Equal(t, result.ResultType, Reserved)
	assert.Assert(t, ask.HasTriggeredPreemption())
	assert.Equal(t, len(releaseEvent.ReleasedAllocations), 1)
	assert.Equal(
		t,
		releaseEvent.ReleasedAllocations[0].TerminationType,
		si.TerminationType_PREEMPTED_BY_SCHEDULER,
	)
}

// TestTryPreemptionOnNode Test try preemption on node with simple queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed and Max resource set on both victim queue path and preemptor queue path in 2 levels. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with all resource types of the victim. But Guaranteed set only on specific resource type. 2 Victims are available, but 1 should be preempted because further preemption would make usage go below the guaranteed quota
// Setup:
// Nodes are Node1 and Node2. Nodes are full. No space to accommodate the ask.
// root.parent. Guaranteed set on parent, first: 10
// root.parent.child1. Guaranteed set, first: 5. 2 Allocations (belongs to single app) are running. Each Allocation usage is first:5, pods: 1. Total usage is first:10, pods: 2.
// root.parent.child2. Guaranteed set, first: 5. Request of first:5 is waiting for resources.
// 1 Allocation on root.parent.child1 should be preempted to free up resources for ask arrived in root.parent.child2.
func TestTryPreemptionOnNode(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 5, "pods": 1})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 5, "pods": 1})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "10", "pods": "2"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 5, "pods": 1}, appQueueMapping)
	assert.NilError(t, err)

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5, "pods": 1}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "alloc3", nodeID2, []string{"alloc2"}, 0, 0),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID2, result.NodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Equal(t, len(ask3.GetAllocationLog()), 0)
}

// TestTryPreemption_OnNode_ScoresReorderedVictims Node selection must score the victim list sent to the shim. On node1
// regular-2 no longer reduces the shortfall once regular-1 is freed, so the shim receives [regular-1, originator,
// regular-2] and answers index 1: node1 costs an originator, node2 only an opted-out pod, and node2 must win. Scored on
// the sorted allocations, node1 would be charged for two regular pods and the originator would be preempted.
func TestTryPreemption_OnNode_ScoresReorderedVictims(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 2, "second": 1})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 1, "second": 1})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "10", "second": "10"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "5", "second": "5"}, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	first := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	second := resources.NewResourceFromMap(map[string]resources.Quantity{"second": 1})
	both := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1, "second": 1})
	regular1 := createAllocation("regular-1", appID1, nodeID1, true, false, 0, false, first)
	regular1.createTime = testBaseTime.Add(time.Minute)
	regular2 := createAllocation("regular-2", appID1, nodeID1, true, false, 0, false, first)
	regular2.createTime = testBaseTime
	originator := createAllocation("originator", appID1, nodeID1, true, true, 0, false, second)
	optedOut := createAllocation("opted-out", appID1, nodeID2, false, false, 0, false, both)
	nodes := map[string]*Node{nodeID1: node1, nodeID2: node2}
	for _, victim := range []*Allocation{regular1, regular2, originator, optedOut} {
		assert.NilError(t, app1.AddAllocation(victim))
		assert.Check(t, nodes[victim.GetNodeID()].TryAddAllocation(victim), "node %s failed", victim.GetAllocationKey())
		assert.NilError(t, childQ1.TryIncAllocatedResource(victim.GetAllocatedResource()))
	}

	app2, ask, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 1, "second": 1}, "ask", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "second": 5})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "ask", nodeID1, []string{"regular-1", "originator", "regular-2"}, 1, 1),
		mock.NewPreemption(true, "ask", nodeID2, []string{"opted-out"}, 0, 0),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.NilError(t, plugin.GetPredicateError())
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, nodeID2, result.NodeID, "wrong node")
	assert.Check(t, optedOut.IsPreempted(), "opted-out not preempted")
	assert.Check(t, !regular1.IsPreempted(), "regular-1 preempted")
	assert.Check(t, !regular2.IsPreempted(), "regular-2 preempted")
	assert.Check(t, !originator.IsPreempted(), "originator preempted")
}

// TestTryPreemption_OnQueue_EmptyNodeBeatsOriginatorNode verifies that an empty node that fits the ask beats a node
// whose only eligible victim is the originator. The regular allocation on the unschedulable node3 can be selected as a
// queue victim instead, without preempting the originator.
func TestTryPreemption_OnQueue_EmptyNodeBeatsOriginatorNode(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 5})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 5})
	node3 := newNode(nodeID3, map[string]resources.Quantity{"first": 5})
	iterator := getNodeIteratorFn(node1, node2, node3)
	rootQ, err := createRootQueue(map[string]string{"first": "100"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "10"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5})
	originator := createAllocation("originator", appID1, nodeID1, true, true, 0, false, res)
	regular := createAllocation("regular", appID1, nodeID3, true, false, 0, false, res)
	nodes := map[string]*Node{nodeID1: node1, nodeID3: node3}
	for _, victim := range []*Allocation{originator, regular} {
		assert.NilError(t, app1.AddAllocation(victim))
		assert.Check(t, nodes[victim.GetNodeID()].TryAddAllocation(victim), "node %s failed", victim.GetAllocationKey())
		assert.NilError(t, childQ1.TryIncAllocatedResource(victim.GetAllocatedResource()))
	}
	node3.SetSchedulable(false)

	app2, ask, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5}, "ask", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 0})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "ask", nodeID1, []string{"originator"}, 0, 0),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.NilError(t, plugin.GetPredicateError())
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, nodeID2, result.NodeID, "wrong node")
	assert.Check(t, regular.IsPreempted(), "regular not preempted")
	assert.Check(t, !originator.IsPreempted(), "originator preempted")
}

// TestCheckPreemptionPredicates_SatisfactoryCheckUsesVictimList The early exit between batches must score the victim
// list sent to the shim. Every node sorts a regular allocation first, but the shim is sent a single originator on all
// nodes except the last, which falls into the second batch, so no node of the first batch may be satisfactory.
func TestCheckPreemptionPredicates_SatisfactoryCheckUsesVictimList(t *testing.T) {
	res := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	allocationsByNode := make(map[string][]*Allocation)
	victimsByNode := make(map[string][]*Allocation)
	checks := make([]*si.PreemptionPredicatesArgs, 0)
	preemptions := make([]mock.Preemption, 0)
	for i := 0; i <= preemptCheckConcurrency; i++ {
		nodeID := fmt.Sprintf("node-%02d", i)
		regular := createAllocation(fmt.Sprintf("regular-%02d", i), appID1, nodeID, true, false, 0, false, res)
		originator := createAllocation(fmt.Sprintf("originator-%02d", i), appID1, nodeID, true, true, 0, false, res)
		allocationsByNode[nodeID] = []*Allocation{regular, originator}
		victim := originator
		if i == preemptCheckConcurrency {
			victim = regular
		}
		victimsByNode[nodeID] = []*Allocation{victim}
		checks = append(checks, &si.PreemptionPredicatesArgs{
			AllocationKey:         "ask",
			NodeID:                nodeID,
			PreemptAllocationKeys: []string{victim.GetAllocationKey()},
			StartIndex:            0,
		})
		preemptions = append(preemptions, mock.NewPreemption(true, "ask", nodeID, []string{victim.GetAllocationKey()}, 0, 0))
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	preemptor := &Preemptor{allocationsByNode: allocationsByNode}
	result, predicateErrors := preemptor.checkPreemptionPredicates(checks, victimsByNode)
	assert.NilError(t, plugin.GetPredicateError())
	assert.Equal(t, 0, len(predicateErrors), "unexpected predicate errors")
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, result.success, "check failed")
	assert.Equal(t, "node-10", result.nodeID, "wrong node")
	assert.Equal(t, 1, len(result.victims), "wrong victim count")
	assert.Equal(t, "regular-10", result.victims[0].GetAllocationKey(), "wrong victim")
}

// countingPreemptionPlugin accepts every check at its start index and counts the checks; node-00 answers last so the
// answer order differs from the check order.
type countingPreemptionPlugin struct {
	mock.ResourceManagerCallback
	checks atomic.Int32
}

func (p *countingPreemptionPlugin) PreemptionPredicates(args *si.PreemptionPredicatesArgs) *si.PreemptionPredicatesResponse {
	p.checks.Add(1)
	if args.NodeID == "node-00" {
		time.Sleep(time.Millisecond)
	}
	return &si.PreemptionPredicatesResponse{Success: true, Index: args.StartIndex}
}

// TestCheckPreemptionPredicates_ResultOrder A better score wins wherever the node sorts, equal scores resolve in check
// order, a satisfactory batch ends the checks and an unsatisfactory one runs the next. Each node is sent one victim at
// start index 0, R regular or O originator, and the node IDs sort in the listed order.
func TestCheckPreemptionPredicates_ResultOrder(t *testing.T) {
	res := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	tests := []struct {
		name       string
		victims    string
		wantNode   string
		wantChecks int
	}{
		{"better score beats check order", "OOR", "node-02", 3},
		{"equal scores resolve in check order", strings.Repeat("R", preemptCheckConcurrency), "node-00", preemptCheckConcurrency},
		{"satisfactory batch ends the checks", strings.Repeat("R", preemptCheckConcurrency+1), "node-00", preemptCheckConcurrency},
		{"unsatisfactory batch runs the next batch", strings.Repeat("O", preemptCheckConcurrency) + "R", "node-10", preemptCheckConcurrency + 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			victimsByNode := make(map[string][]*Allocation)
			checks := make([]*si.PreemptionPredicatesArgs, 0, len(tt.victims))
			for i, kind := range tt.victims {
				nodeID := fmt.Sprintf("node-%02d", i)
				victim := createAllocation(fmt.Sprintf("victim-%02d", i), appID1, nodeID, true, kind == 'O', 0, false, res)
				victimsByNode[nodeID] = []*Allocation{victim}
				checks = append(checks, &si.PreemptionPredicatesArgs{
					AllocationKey:         "ask",
					NodeID:                nodeID,
					PreemptAllocationKeys: []string{victim.GetAllocationKey()},
					StartIndex:            0,
				})
			}
			plugin := &countingPreemptionPlugin{}
			plugins.RegisterSchedulerPlugin(plugin)
			defer plugins.UnregisterSchedulerPlugins()

			result, predicateErrors := (&Preemptor{}).checkPreemptionPredicates(checks, victimsByNode)
			assert.Equal(t, 0, len(predicateErrors), "unexpected predicate errors")
			assert.Assert(t, result != nil, "no result")
			assert.Assert(t, result.success, "check failed")
			assert.Equal(t, tt.wantNode, result.nodeID, "wrong node")
			assert.Equal(t, tt.wantChecks, int(plugin.checks.Load()), "wrong number of checks")
		})
	}
}

// TestTryPreemption_NodeWithCapacityLesserThanAsk Test try preemption on node whose capacity is lesser than ask resource requirements with simple queue hierarchy. Since Node won't accommodate the ask even after preempting all allocations, there is no use in considering the node.
// Guaranteed and Max resource set on both victim queue path and preemptor queue path in 2 levels. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with all resource types of the victim. But Guaranteed set only on specific resource type. 2 Victims are available, but 1 should be preempted because further preemption would make usage go below the guaranteed quota
// Setup:
// Nodes are Node1 and Node2. Nodes are full. No space to accommodate the ask.
// root.parent. Guaranteed set on parent, first: 10
// root.parent.child1. Guaranteed set, first: 5. 2 Allocations (belongs to single app) are running. Each Allocation usage is first:5, pods: 1. Total usage is first:10, pods: 2.
// root.parent.child2. Guaranteed set, first: 6. Request of first:6 is waiting for resources.
// Nome of the node would be considered for preemption as ask requirements is higher than the node capacity. Hence, no results.
func TestTryPreemption_NodeWithCapacityLesserThanAsk(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 5, "pods": 1})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 5, "pods": 1})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "10", "pods": "2"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "10"}, map[string]string{"first": "6"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 5, "pods": 1}, appQueueMapping)
	assert.NilError(t, err)

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 6, "pods": 1}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)
	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result == nil, "unexpected result")
	assert.Equal(t, ok, false, "no victims found")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, !alloc2.IsPreempted(), "alloc2 preempted")
	assert.Equal(t, len(ask3.GetAllocationLog()), 0)
}

// TestTryPreemptionOnNodeWithOGParentAndUGPreemptor Test try preemption on node with simple queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed and Max resource set on both victim queue path and preemptor queue path in 2 levels. victim and preemptor queue are siblings.
// Parent is over guaranteed whereas preemptor is under guaranteed with pending pods. Parent is over guaranteed because of another child.
// Setup:
// Nodes are Node1 and Node2. Nodes are full. No space to accommodate the ask.
// root.parent. Guaranteed set on parent, first: 2. Usage is first: 6. So over guaranteed.
// root.parent.child1. No Guaranteed set. Usage is first: 6. 6 Allocations (belongs to single app) are running. Each Allocation usage is first:1. Total usage is first:6.
// root.parent.child2. Guaranteed set, first: 1. Ask of first:1 is waiting for resources.
// 1 Allocation on root.parent.child1 should be preempted to free up resources for ask arrived in root.parent.child2.
func TestTryPreemptionOnNodeWithOGParentAndUGPreemptor(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 3, "pods": 1})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 3, "pods": 1})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "6", "pods": "2"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "2"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "10"}, map[string]string{"first": "1"}, appQueueMapping)
	assert.NilError(t, err)
	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	for i := 1; i <= 6; i++ {
		ask1 := newAllocationAsk("alloc"+strconv.Itoa(i), appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}))
		ask1.createTime = time.Now().Add(time.Duration(i*-1) * time.Minute)
		assert.NilError(t, app1.AddAllocationAsk(ask1))
		if i%2 == 0 {
			alloc1 := newAllocationWithKey(ask1.allocationKey, appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}))
			alloc1.createTime = ask1.createTime
			err1 := app1.AddAllocation(alloc1)
			assert.NilError(t, err1)
			assert.Check(t, node1.TryAddAllocation(alloc1), "node alloc1 failed")
			assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))
		} else {
			alloc1 := newAllocationWithKey(ask1.allocationKey, appID1, nodeID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}))
			alloc1.createTime = ask1.createTime
			err2 := app1.AddAllocation(alloc1)
			assert.NilError(t, err2)
			assert.Check(t, node2.TryAddAllocation(alloc1), "node alloc1 failed")
			assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))
		}
	}

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 1}, "alloc7", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "alloc7", nodeID2, []string{"alloc1", "alloc3", "alloc5"}, 0, 0),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc7", result.Request.allocationKey, "wrong alloc")
	assert.Equal(t, nodeID2, result.NodeID, "wrong node")
	assert.Check(t, node2.GetAllocation("alloc1").IsPreempted(), "alloc1 preempted")
	assert.Equal(t, len(ask3.GetAllocationLog()), 0)
}

// TestTryPreemptionOnQueue Test try preemption on queue with simple queue hierarchy. Since Node has enough resources to accomodate, preemption happens because of queue resource constraint.
// Guaranteed and Max resource set on both victim queue path and preemptor queue path in 2 levels. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with all resource types of the victim. But Guaranteed set only on specific resource type. 2 Victims are available, but 1 should be preempted because further preemption would make usage go below the guaranteed quota
// Setup:
// Nodes are Node1 and Node2. Node has enough space to accommodate the new ask.
// root.parent. Guaranteed set on parent, first: 10
// root.parent.child1. Guaranteed set, first: 5. 2 Allocations (belongs to single app) are running. Each Allocation usage is first:5, pods: 1. Total usage is first:10, pods: 2.
// root.parent.child2. Guaranteed set, first: 5. Request of first:5 is waiting for resources.
// 1 Allocation on root.parent.child1 should be preempted to free up resources for ask arrived in root.parent.child2.
func TestTryPreemptionOnQueue(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "pods": 2})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 10, "pods": 2})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "20", "pods": "4"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "10"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	wrongNodes := make(map[string]int, 1)
	wrongNodes[nodeID3] = 10
	rightNodes := make(map[string]int, 1)
	rightNodes[nodeID1] = 10
	tests := []struct {
		name            string
		mockPlugin      *mock.PreemptionPredicatePlugin
		result          bool
		mockPluginError error
	}{
		{"prefilter fails", mock.NewPreemptionPredicatePlugin(nil, nil, true, false), false, errors.New("fail")},
		{"prefilter passes but none of the node from iterator is available in feasible nodes", mock.NewPreemptionPredicatePlugin(nil, wrongNodes, false, false), false, nil},
		{"prefilter pass with expected feasible nodes, filter fails", mock.NewPreemptionPredicatePlugin(nil, rightNodes, false, true), false, errors.New("fail")},
		{"both prefilter and filter passes with correct feasible nodes", mock.NewPreemptionPredicatePlugin(nil, rightNodes, false, false), true, nil},
		{"both prefilter and filter passes with empty feasible nodes", mock.NewPreemptionPredicatePlugin(nil, nil, false, false), true, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 5, "pods": 1}, appQueueMapping)
			assert.NilError(t, err)
			app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5, "pods": 1}, "alloc3", appQueueMapping)
			assert.NilError(t, err)
			eventSystem := evtMock.NewEventSystem()
			ask3.askEvents = schedEvt.NewAskEvents(eventSystem)
			headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
			preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)
			plugins.RegisterSchedulerPlugin(tt.mockPlugin)
			result, ok := preemptor.TryPreemption()
			if tt.result {
				assert.Assert(t, result != nil, "no result")
				assert.Assert(t, ok, "no victims found")
				assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
				nodes := make(map[string]int)
				nodes[nodeID1] = 1
				nodes[nodeID2] = 1
				_, ok = nodes[result.NodeID]
				assert.Check(t, ok == true, "either node1 or node2 chosen")
				assert.Check(t, alloc1.IsPreempted() || alloc2.IsPreempted(), "either alloc1 or alloc2 preempted, but not both")
				assert.Check(t, !alloc1.IsPreempted() || !alloc2.IsPreempted(), "either alloc1 or alloc2 not preempted, but not both")
				childQ1.DecPreemptingResource(alloc1.GetAllocatedResource())
				assert.Equal(t, len(ask3.GetAllocationLog()), 0)
			} else {
				assert.Assert(t, result == nil, "no result")
			}
			if tt.mockPluginError != nil {
				assert.ErrorContains(t, tt.mockPlugin.GetPredicateError(), tt.mockPluginError.Error())
				assert.Equal(t, 1, len(eventSystem.Events))
				event := eventSystem.Events[0]
				assert.Assert(t, strings.Contains(event.Message, "plugin failed"))
			}
			// reset
			resetNode(node1)
			resetNode(node2)
			resetQ(t, childQ1)
			resetQ(t, childQ2)
			plugins.UnregisterSchedulerPlugins()
		})
	}
}

// TestTryPreemption_VictimsAvailable_InsufficientResource Test try preemption on queue with simple queue hierarchy. Since Node has enough resources to accomodate, preemption happens because of queue resource constraint.
// Guaranteed and Max resource set on both victim queue path and preemptor queue path. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with 1 resource type of the victim. Guaranteed also set on specific resource type. 2 Victims are available, but total resource usage is lesser than ask requirement.
// Setup:
// Nodes are Node1 and Node2. Node has enough space to accommodate the new ask.
// root.parent.Max set on parent, first: 8
// root.parent.child1. Guaranteed not set. 2 Allocations (belongs to single app) are running. Each Allocation usage is first:2, pods: 1. Total usage is first:4, pods: 2.
// root.parent.child2. Guaranteed set, first: 5. Request of first:5 is waiting for resources.
// 2 Allocation on root.parent.child1 has been found and considered as victims. Since victims total resource usage (first: 4) is lesser than ask requirment (first: 5), preemption won't help. Hence, victims are dropped.
func TestTryPreemption_VictimsAvailable_InsufficientResource(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "pods": 2})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 10, "pods": 2})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "20", "pods": "4"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "8"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 2, "pods": 1}, appQueueMapping)
	assert.NilError(t, err)

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5, "pods": 1}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 0, "pods": 1})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result == nil, "unexpected result")
	assert.Equal(t, ok, false, "no victims found")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, !alloc2.IsPreempted(), "alloc2 preempted")
	assertAllocationLog(t, ask3, []string{common.PreemptionShortfall})
}

// TestTryPreemption_VictimsOnDifferentNodes_InsufficientResource Test try preemption on queue with simple queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed and Max resource set on both victim queue path and preemptor queue path. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with 1 resource type of the victim. Guaranteed also set on specific resource type. 2 Victims are available, but total resource usage is lesser than ask requirement.
// Setup:
// Nodes are Node1 and Node2. Both Nodes are almost full. No space to accommodate the ask.
// root.parent.Max set on parent, first: 6
// root.parent.child1. Guaranteed not set. 2 Allocations (belongs to single app) are running. Each Allocation usage is first:2, pods: 1. Total usage is first:4, pods: 2.
// root.parent.child2. Guaranteed set, first: 5. Request of first:5 is waiting for resources.
// 2 Allocation on root.parent.child1 has been found and considered as victims. Since victims total resource usage (first: 4) is lesser than ask requirment (first: 5), preemption won't help. Hence, victims are dropped.
func TestTryPreemption_VictimsOnDifferentNodes_InsufficientResource(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 5, "pods": 1})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 5, "pods": 1})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "10", "pods": "2"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "6"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 2, "pods": 1}, appQueueMapping)
	assert.NilError(t, err)

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2, "pods": 1})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc1"}, 0, 0),
		mock.NewPreemption(true, "alloc3", nodeID2, []string{"alloc2"}, 0, 0),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result == nil, "unexpected result")
	assert.Equal(t, ok, false, "no victims found")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, !alloc2.IsPreempted(), "alloc2 preempted")
	assertAllocationLog(t, ask3, []string{common.PreemptionShortfall})
}

// TestTryPreemption_VictimReleased_InsufficientResource  Test try preemption on queue with simple queue hierarchy. Since Node has enough resources to accommodate, preemption happens because of queue resource constraint.xw
// Guaranteed and Max resource set on both victim queue path and preemptor queue paths. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with all resource types of the victim. Guaranteed set only on that specific resource type.
// Setup:
// Nodes are Node1 and Node2. Node has enough space to accommodate the new ask.
// root.parent. Max set on parent, first: 18
// root.parent.child1. Guaranteed not set. 2 Allocations (belongs to single app) are running on node1 and node2. Each Allocation usage is first:5. Total usage is first:10.
// root.parent.child2. Guaranteed set 5. Request of first:5 is waiting for resources.
// root.parent.child3. Guaranteed not set. 1 Allocation is running on node2. Total usage is first:5.
// Preemption options are 1. 2 Alloc running on Node 2 but on child 1 and child 3 queues.  2. 2 Alloc running on Node 2 and child 1 queue. 3. All three 3 allocs.
// option 1 >> option 2 >> option 3. In option 3, preempting third allocation is unnecessary, should avoid this option.
// Either option 1 or option2 is fine, but not option 3.
// Though victims are available in the beginning, some of those are "released" in the meantime. Hence, preemption process is halted and cannot proceed with the remaining victims
func TestTryPreemption_VictimReleased_InsufficientResource(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 30})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 30})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "60"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "18"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "15"}, appQueueMapping)
	assert.NilError(t, err)
	childQ3, err := createManagedQueueGuaranteed(parentQ, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 5}, appQueueMapping)
	assert.NilError(t, err)

	app3 := newApplication(appID3, "default", "root.parent.child3")
	app3.SetQueue(childQ3)
	childQ3.AddApplication(app3)
	appQueueMapping.AddAppQueueMapping(app3.ApplicationID, childQ3)

	ask4 := newAllocationAsk("alloc4", appID3, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	ask4.createTime = time.Now()
	assert.NilError(t, app3.AddAllocationAsk(ask4))

	alloc4 := newAllocationWithKey("alloc4", appID3, nodeID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	alloc4.createTime = ask4.createTime
	err1 := app3.AddAllocation(alloc4)
	assert.NilError(t, err1)
	assert.Check(t, node2.TryAddAllocation(alloc4), "node alloc2 failed")
	assert.NilError(t, childQ3.TryIncAllocatedResource(ask4.GetAllocatedResource()))

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 10}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// Init Queue snapshots before in hand so that victims collection process does not miss "alloc4"
	preemptor.initQueueSnapshots()

	// Now that this has been included in the victims list, release it so that it preemption fail at the end.
	err = alloc4.SetReleased(true)
	assert.NilError(t, err)

	plugin := mock.NewPreemptionPredicatePlugin(nil, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()

	assert.Assert(t, result == nil, "unexpected result")
	assert.Equal(t, ok, false, "no victims found")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, !alloc2.IsPreempted(), "alloc2 preempted")
	assert.Check(t, !alloc4.IsPreempted(), "alloc2 preempted")
	assertAllocationLog(t, ask3, []string{common.PreemptionVictimsReleased})
}

// TestTryPreemption_VictimsAvailableOnDifferentNodes Test try preemption on queue with simple queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed and Max resource set on both victim queue path and preemptor queue path. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with 1 resource type of the victim. Guaranteed also set on specific resource type. 2 Victims are available, but total resource usage is lesser than ask requirement.
// Setup:
// Nodes are Node1 and Node2. Both Nodes are almost full. No space to accommodate the ask. Node 2 won't even fit because max capacity itself is lesser than ask requirement. Hence, Node 1 only is eligible.
// root.parent.Max set on parent, first: 6
// root.parent.child1. Guaranteed not set. 2 Allocations (belongs to single app) are running. 1st Allocation usage is first:4, pods: 1. 2nd Allocation usage is first:2, pods: 1. Total usage is first:6, pods: 2.
// root.parent.child2. Guaranteed set, first: 5. Request of first:5 is waiting for resources.
// 2 Allocation on root.parent.child1 has been found and considered as victims and preempted to free up resources for ask.
func TestTryPreemption_VictimsAvailableOnDifferentNodes(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 5, "pods": 1})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 4, "pods": 1})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "9", "pods": "2"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "6"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)
	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 4, "pods": 1}))
	ask1.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2, "pods": 1}))
	ask2.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 4, "pods": 1}))
	alloc1.createTime = ask1.createTime
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)
	assert.Check(t, node1.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID1, nodeID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2, "pods": 1}))
	alloc2.createTime = ask2.createTime
	err2 := app1.AddAllocation(alloc2)
	assert.NilError(t, err2)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)
	assert.Check(t, node2.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc1"}, 0, 0),
		mock.NewPreemption(true, "alloc3", nodeID2, []string{"alloc2"}, 0, 0),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "expected non-nil result")
	assert.Equal(t, ok, true, "preemption should succeed: node-1 available (1) + alloc1 (4) = 5 >= 5")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey())
	assert.Equal(t, nodeID1, result.NodeID)
	assert.Check(t, alloc1.IsPreempted(), "alloc1 should be preempted")
	assert.Check(t, !alloc2.IsPreempted(), "alloc2 should not be preempted")
}

// TestTryPreemption_OnQueue_VictimsOnDifferentNodes Test try preemption on queue with simple queue hierarchy. Since Node has enough resources to accomodate, preemption happens because of queue resource constraint.xw
// Guaranteed and Max resource set on both victim queue path and preemptor queue paths. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with all resource types of the victim. Guaranteed set only on that specific resource type.
// Setup:
// Nodes are Node1 and Node2. Node has enough space to accommodate the new ask.
// root.parent. Max set on parent, first: 18
// root.parent.child1. Guaranteed not set. 2 Allocations (belongs to single app) are running on node1 and node2. Each Allocation usage is first:5. Total usage is first:10.
// root.parent.child2. Guaranteed set 5. Request of first:5 is waiting for resources.
// root.parent.child3. Guaranteed not set. 1 Allocation is running on node2. Total usage is first:5.
// Preemption options are 1. 2 Alloc running on Node 2 but on child 1 and child 3 queues.  2. 2 Alloc running on Node 2 and child 1 queue. 3. All three 3 allocs.
// option 1 >> option 2 >> option 3. In option 3, preempting third allocation is unnecessary, should avoid this option.
// Either option 1 or option2 is fine, but not option 3.
func TestTryPreemption_OnQueue_VictimsOnDifferentNodes(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 30})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 30})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "60"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "18"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "15"}, appQueueMapping)
	assert.NilError(t, err)
	childQ3, err := createManagedQueueGuaranteed(parentQ, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 5}, appQueueMapping)
	assert.NilError(t, err)

	app3 := newApplication(appID3, "default", "root.parent.child3")
	app3.SetQueue(childQ3)
	childQ3.AddApplication(app3)
	appQueueMapping.AddAppQueueMapping(app3.ApplicationID, childQ3)

	ask4 := newAllocationAsk("alloc4", appID3, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	ask4.createTime = time.Now()
	assert.NilError(t, app3.AddAllocationAsk(ask4))

	alloc4 := newAllocationWithKey("alloc4", appID3, nodeID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	alloc4.createTime = ask4.createTime
	err1 := app3.AddAllocation(alloc4)
	assert.NilError(t, err1)
	assert.Check(t, node2.TryAddAllocation(alloc4), "node alloc2 failed")
	assert.NilError(t, childQ3.TryIncAllocatedResource(ask4.GetAllocatedResource()))

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 10}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	feasibleNodes := map[string]int{}
	feasibleNodes[nodeID2] = 1
	plugin := mock.NewPreemptionPredicatePlugin(nil, feasibleNodes, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID2, result.NodeID, "wrong alloc")
	assert.Equal(t, nodeID1, alloc1.nodeID, "wrong node")
	assert.Equal(t, nodeID2, alloc2.nodeID, "wrong node")
	assert.Equal(t, nodeID2, alloc4.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Check(t, alloc4.IsPreempted(), "alloc2 not preempted")
	assert.Equal(t, len(ask3.GetAllocationLog()), 0)
}

// TestTryPreemption_OnQueue_VictimsAvailable_LowerPriority Test try preemption on queue with simple queue hierarchy. Since Node has enough resources to accomodate, preemption happens because of queue resource constraint.
// Guaranteed and Max resource set on both victim queue path and preemptor queue paths. victim and preemptor queue are siblings.
// Request (Preemptor) resource type matches with all resource types of the victim. Guaranteed set only on that specific resource type.
// Setup:
// Nodes are Node1 and Node2. Node has enough space to accommodate the new ask.
// root.parent. Max set on parent, first: 18
// root.parent.child1. Guaranteed not set. 2 Allocations (belongs to single app) are running on node1 and node2. Each Allocation usage is first:5. Total usage is first:10.
// root.parent.child2. Guaranteed set 5. Request of first:5 is waiting for resources.
// root.parent.child3. Guaranteed not set. 1 Allocation is running on node2. Total usage is first:5.
// High priority ask should not be touched and remaining 2 allocs should be preempted to free up resources
// Both nodes fit the ask without node preemption and score the same, so node1 is chosen by the check order (lower node ID).
func TestTryPreemption_OnQueue_VictimsAvailable_LowerPriority(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 30})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 30})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "60"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "18"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "15"}, appQueueMapping)
	assert.NilError(t, err)
	childQ3, err := createManagedQueueGuaranteed(parentQ, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	ask1.createTime = time.Now().Add(-2 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	// High priority ask, should not be considered as victim
	ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	ask2.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	alloc1.createTime = ask1.createTime
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	assert.Check(t, node1.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	alloc2.createTime = ask2.createTime
	err2 := app1.AddAllocation(alloc2)
	assert.NilError(t, err2)
	assert.Check(t, node1.TryAddAllocation(alloc2), "node alloc2 failed")

	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

	app3 := newApplication(appID3, "default", "root.parent.child3")
	app3.SetQueue(childQ3)
	childQ3.AddApplication(app3)
	appQueueMapping.AddAppQueueMapping(app3.ApplicationID, childQ3)

	ask4 := newAllocationAskPriority("alloc4", appID3, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}), 1000)
	ask4.createTime = time.Now()
	assert.NilError(t, app3.AddAllocationAsk(ask4))

	alloc4 := newAllocationAll("alloc4", appID3, nodeID2, "", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}), false, 1000)
	alloc4.createTime = ask4.createTime
	err3 := app3.AddAllocation(alloc4)
	assert.NilError(t, err3)
	assert.Check(t, node2.TryAddAllocation(alloc4), "node alloc2 failed")
	assert.NilError(t, childQ3.TryIncAllocatedResource(ask4.GetAllocatedResource()))

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 10}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	plugin := mock.NewPreemptionPredicatePlugin(nil, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc1.nodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Equal(t, nodeID2, alloc4.nodeID, "wrong node")
	assert.Check(t, alloc1.IsPreempted(), "alloc1 not preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Check(t, !alloc4.IsPreempted(), "alloc4 preempted")
	assert.Equal(t, len(ask3.GetAllocationLog()), 0)
}

// TestTryPreemption_AskResTypesDifferent_GuaranteedSetOnPreemptorSide Test try preemption with 2 level queue hierarchy.
// Guaranteed set only on preemptor queue path, but not on the victim queue path.
// Request (Preemptor) resource type matches with one of the victim's resource types.  Still, needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node has enough space to accommodate the new ask.
// root.parent.parent1.child1. Guaranteed set on root.parent.parent1, vcores: 1. Request of vcores: 1 is waiting for resources.
// root.parent.parent2.child2. 2 Allocations (belongs to single app) are running. Each Allocation usage is vcores:1, mem: 200. Total usage is vcores:2, mem: 400
// root.parent.parent2.child3. No usage, no guaranteed set
// 1 Allocation on root.parent.parent1.child2 should be preempted to free up resources for ask arrived in root.parent.parent1.child1.
func TestTryPreemption_AskResTypesDifferent_GuaranteedSetOnPreemptorSide(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 3, "mem": 400})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "3", "mem": "400"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"vcores": "2"}, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.parent2.child2")
	app1.SetQueue(childQ2)
	childQ2.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ2)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 200}))
	ask1.createTime = time.Now().Add(-1 * time.Hour)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 200}))
	ask2.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 200}))
	alloc1.createTime = ask1.createTime
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 200}))
	alloc2.createTime = ask2.createTime
	err2 := app1.AddAllocation(alloc2)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask2.GetAllocatedResource()))
	app2 := newApplication(appID2, "default", "root.parent.parent1.child1")
	app2.SetQueue(childQ1)
	childQ1.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ1)
	ask3 := newAllocationAsk("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	assert.NilError(t, app2.AddAllocationAsk(ask3))
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	plugin := mock.NewPreemptionPredicatePlugin(nil, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Equal(t, len(ask3.GetAllocationLog()), 0)
}

// TestTryPreemption_OnNode_AskResTypesDifferent_GuaranteedSetOnPreemptorSide Test try preemption with 2 level queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed set only on preemptor queue path, but not on the victim queue path.
// Request (Preemptor) resource type matches with one of the victim's resource types.  Still, needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node is full, doesn't enough space to accommodate the ask.
// root.parent.parent1.child1. Guaranteed set on root.parent.parent1, vcores: 1. Request of vcores: 1 is waiting for resources.
// root.parent.parent2.child2. 2 Allocations (belongs to single app) are running. Each Allocation usage is vcores:1, mem: 200. Total usage is vcores:2, mem: 400
// root.parent.parent2.child3. No usage, no guaranteed set
// 1 Allocation on root.parent.parent1.child2 should be preempted to free up resources for ask arrived in root.parent.parent1.child1.
func TestTryPreemption_OnNode_AskResTypesDifferent_GuaranteedSetOnPreemptorSide(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 2, "mem": 400})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "2", "mem": "400"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"vcores": "2"}, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.parent2.child2")
	app1.SetQueue(childQ2)
	childQ2.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ2)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 200}))
	ask1.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 200}))
	ask2.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 200}))
	alloc1.createTime = ask1.createTime
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 200}))
	alloc2.createTime = ask2.createTime
	err2 := app1.AddAllocation(alloc2)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask2.GetAllocatedResource()))
	app2 := newApplication(appID2, "default", "root.parent.parent1.child1")
	app2.SetQueue(childQ1)
	childQ1.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ1)
	ask3 := newAllocationAsk("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	assert.NilError(t, app2.AddAllocationAsk(ask3))
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc2", "alloc1"}, 0, 0)}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Equal(t, len(ask3.GetAllocationLog()), 0)
}

// TestTryPreemption_AskResTypesDifferent_GuaranteedSetOnVictimAndPreemptorSides Test try preemption with 2 level queue hierarchy.
// Guaranteed set on both victim queue path and preemptor queue path.
// Request (Preemptor) resource type matches with one of the victim's resource types.  Still, needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node has enough space to accommodate the new ask.
// root.parent.parent1.child1. Guaranteed set on parent1, vcores: 2. Request of vcores: 1 is waiting for resources.
// root.parent.parent2.child2. Guaranteed set on parent2, vcores: 1. 6 Allocations (belongs to two diff apps) are running. 3 Allocation's usage is vcores:1, mem: 100. 3 more allocations usage is mem: 100. Total usage is vcores:3, mem: 600
// root.parent.parent2.child3. No usage, no guaranteed set
// 2 Allocations of each vcores:1, mem: 100 running on root.parent.parent1.child2 should be preempted to free up resources for ask arrived in root.parent.parent1.child1.
// 3rd allocation of vcores:1, mem: 100 should not be touched as preempting the same would make usage goes below the guaranteed set on root.parent.parent2.child2.
// All remaining three allocation of each mem: 100 should not be touched at all as there is no matching resource type between these allocs and ask resource types.
//
//nolint:funlen
func TestTryPreemption_AskResTypesDifferent_GuaranteedSetOnVictimAndPreemptorSides(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 5, "mem": 700})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "5", "mem": "700"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"vcores": "3"}, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, map[string]string{"vcores": "2"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	app1, app2, app3 := createVictimApplications(childQ2, appQueueMapping)
	for i := 5; i < 8; i++ {
		askN := newAllocationAsk(alloc+strconv.Itoa(i), appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"mem": 100}))
		askN.createTime = testBaseTime.Add(-2 * time.Hour)
		assert.NilError(t, app1.AddAllocationAsk(askN))
		allocN := newAllocationWithKey(askN.allocationKey, appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"mem": 100}))
		allocN.createTime = askN.createTime
		err1 := app1.AddAllocation(allocN)
		assert.NilError(t, err1)
		assert.Check(t, node.TryAddAllocation(allocN), "node alloc1 failed")
	}

	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	ask1.createTime = testBaseTime.Add(-1 * time.Hour)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	ask2.createTime = testBaseTime
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	ask3 := newAllocationAsk("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	ask3.createTime = testBaseTime
	assert.NilError(t, app1.AddAllocationAsk(ask3))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	alloc1.createTime = ask1.createTime
	err2 := app1.AddAllocation(alloc1)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	alloc2.createTime = ask2.createTime
	err3 := app2.AddAllocation(alloc2)
	assert.NilError(t, err3)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	alloc3 := newAllocationWithKey("alloc3", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	alloc3.createTime = ask3.createTime
	err4 := app3.AddAllocation(alloc3)
	assert.NilError(t, err4)
	assert.Check(t, node.TryAddAllocation(alloc3), "node alloc3 failed")

	for i := 5; i < 8; i++ {
		assert.NilError(t, childQ2.TryIncAllocatedResource(resources.NewResourceFromMap(map[string]resources.Quantity{"mem": 100})))
	}
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask2.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask3.GetAllocatedResource()))

	app4 := newApplication("app-4", "default", "root.parent.parent1.child1")
	app4.SetQueue(childQ1)
	ask4 := newAllocationAsk("alloc4", "app-4", resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2}))
	assert.NilError(t, app4.AddAllocationAsk(ask4))
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app4, headRoom, 30*time.Second, ask4, iterator(), false)

	// register predicate handler
	plugin := mock.NewPreemptionPredicatePlugin(nil, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.NilError(t, plugin.GetPredicateError())
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc4", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc3.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Check(t, alloc3.IsPreempted(), "alloc3 not preempted")
	assert.Equal(t, len(ask4.GetAllocationLog()), 0)
}

// TestTryPreemption_OnNode_AskResTypesDifferent_GuaranteedSetOnVictimAndPreemptorSides Test try preemption with 2 level queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed set on both victim queue path and preemptor queue path.
// Request (Preemptor) resource type matches with one of the victim's resource types.  Still, needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node doesn't have space. Not able to accommodate the ask.
// root.parent.parent1.child1. Guaranteed set on parent1, vcores: 2. Request of vcores: 1 is waiting for resources.
// root.parent.parent2.child2. Guaranteed set on parent2, vcores: 1. 6 Allocations (belongs to two diff apps) are running. 3 Allocation's usage is vcores:1, mem: 100. 3 more allocations usage is mem: 100. Total usage is vcores:3, mem: 600
// root.parent.parent2.child3. No usage, no guaranteed set
// 2 Allocations of each vcores:1, mem: 100 running on root.parent.parent1.child2 should be preempted to free up resources for ask arrived in root.parent.parent1.child1.
// 3rd allocation of vcores:1, mem: 100 should not be touched as preempting the same would make usage goes below the guaranteed set on root.parent.parent2.child2.
// All remaining three allocation of each mem: 100 should not be touched at all as there is no matching resource type between these allocs and ask resource types.
func TestTryPreemption_OnNode_AskResTypesDifferent_GuaranteedSetOnVictimAndPreemptorSides(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 3, "mem": 600})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "3", "mem": "600"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"vcores": "3"}, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, map[string]string{"vcores": "2"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	app1, app2, app3 := createVictimApplications(childQ2, appQueueMapping)
	for i := 5; i < 8; i++ {
		askN := newAllocationAsk(alloc+strconv.Itoa(i), appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"mem": 100}))
		askN.createTime = time.Now().Add(-2 * time.Minute)
		assert.NilError(t, app1.AddAllocationAsk(askN))
		allocN := newAllocationWithKey(askN.allocationKey, appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"mem": 100}))
		allocN.createTime = askN.createTime
		err1 := app1.AddAllocation(allocN)
		assert.NilError(t, err1)
		assert.Check(t, node.TryAddAllocation(allocN), "node alloc1 failed")
	}

	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	ask1.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	ask2.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	ask3 := newAllocationAsk("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	ask3.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask3))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	alloc1.createTime = ask1.createTime
	err2 := app1.AddAllocation(alloc1)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	alloc2.createTime = ask2.createTime
	err3 := app2.AddAllocation(alloc2)
	assert.NilError(t, err3)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	alloc3 := newAllocationWithKey("alloc3", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "mem": 100}))
	alloc3.createTime = ask3.createTime
	err4 := app3.AddAllocation(alloc3)
	assert.NilError(t, err4)
	assert.Check(t, node.TryAddAllocation(alloc3), "node alloc3 failed")

	for i := 5; i < 8; i++ {
		assert.NilError(t, childQ2.TryIncAllocatedResource(resources.NewResourceFromMap(map[string]resources.Quantity{"mem": 100})))
	}
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask2.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask3.GetAllocatedResource()))

	app4 := newApplication("app-4", "default", "root.parent.parent1.child1")
	app4.SetQueue(childQ1)
	ask4 := newAllocationAsk("alloc4", "app-4", resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2}))
	assert.NilError(t, app4.AddAllocationAsk(ask4))
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app4, headRoom, 30*time.Second, ask4, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{mock.NewPreemption(true, "alloc4", nodeID1, []string{"alloc3", "alloc2"}, 1, 1)}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.NilError(t, plugin.GetPredicateError())
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc4", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc3.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Check(t, alloc3.IsPreempted(), "alloc3 not preempted")
	assert.Equal(t, len(ask4.GetAllocationLog()), 0)
}

func createVictimApplications(childQ2 *Queue, appQueueMapping *AppQueueMapping) (*Application, *Application, *Application) {
	app1 := newApplication(appID1, "default", "root.parent.parent2.child2")
	app1.SetQueue(childQ2)
	childQ2.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ2)

	app2 := newApplication(appID2, "default", "root.parent.parent2.child2")
	app2.SetQueue(childQ2)
	childQ2.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ2)

	app3 := newApplication(appID3, "default", "root.parent.parent2.child2")
	app3.SetQueue(childQ2)
	childQ2.AddApplication(app3)
	appQueueMapping.AddAppQueueMapping(app3.ApplicationID, childQ2)
	return app1, app2, app3
}

// TestTryPreemption_AskResTypesSame_GuaranteedSetOnPreemptorSide Test try preemption with 2 level queue hierarchy.  Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed set only on preemptor queue path.
// Request (Preemptor) resource type matches with one of the victim's resource types.  Still, needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node has enough space to accommodate the new ask.
// root.parent.parent1.child1. Guaranteed set on parent1, vcores: 2. Request of vcores: 2, mem: 200 is waiting for resources.
// root.parent.parent2.child2. Guaranteed set on parent2, vcores: 1. 6 Allocations (belongs to two diff apps) are running. 3 Allocation's usage is vcores:1. 3 more allocations usage gpu: 100. Total usage is vcores:3, gpu: 300
// root.parent.parent2.child3. No usage, no guaranteed set
// 3 Allocations of each vcores:1 running on root.parent.parent1.child2 could be preempted to free up resources for ask arrived in root.parent.parent1.child1.
// but last allocation should not be touched as preempting the same would make usage goes above the guaranteed set on preemptor or ask queue root.parent.parent2.child1.
// All remaining three allocation of each mem: 100 should not be touched at all as there is no matching resource type between these allocs and ask resource types.
//
//nolint:funlen
func TestTryPreemption_AskResTypesSame_GuaranteedSetOnPreemptorSide(t *testing.T) {
	tests := []struct {
		name                  string
		askCores              int64
		expectAlloc1Preempted bool
	}{
		{"preempt 2 victims - alloc1 protected", 2, false},
		{"preempt 3 victims with pods dimension", 3, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			appQueueMapping := NewAppQueueMapping()
			node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 6, "gpu": 300, "mem": 200, "pods": 10})
			iterator := getNodeIteratorFn(node)
			rootQ, err := createRootQueue(map[string]string{"vcores": "6", "gpu": "300", "mem": "200", "pods": "10"})
			assert.NilError(t, err)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, nil, nil, appQueueMapping)
			assert.NilError(t, err)
			parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, nil, appQueueMapping)
			assert.NilError(t, err)
			parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
			assert.NilError(t, err)

			childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, map[string]string{"vcores": "3"}, appQueueMapping)
			assert.NilError(t, err)
			childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, nil, appQueueMapping)
			assert.NilError(t, err)
			_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
			assert.NilError(t, err)
			app1, app2, app3 := createVictimApplications(childQ2, appQueueMapping)
			for i := 5; i < 8; i++ {
				askN := newAllocationAsk(alloc+strconv.Itoa(i), appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100}))
				askN.createTime = testBaseTime.Add(-2 * time.Hour)
				assert.NilError(t, app1.AddAllocationAsk(askN))
				allocN := newAllocationWithKey(askN.allocationKey, appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100}))
				allocN.createTime = askN.createTime
				err1 := app1.AddAllocation(allocN)
				assert.NilError(t, err1)
				assert.Check(t, node.TryAddAllocation(allocN), "node alloc1 failed")
			}

			ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "pods": 1}))
			ask1.createTime = testBaseTime.Add(-1 * time.Hour)
			assert.NilError(t, app1.AddAllocationAsk(ask1))
			ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "pods": 1}))
			ask2.createTime = testBaseTime
			assert.NilError(t, app1.AddAllocationAsk(ask2))
			ask3 := newAllocationAsk("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "pods": 1}))
			ask3.createTime = testBaseTime
			assert.NilError(t, app1.AddAllocationAsk(ask3))
			alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "pods": 1}))
			alloc1.createTime = ask1.createTime
			err2 := app1.AddAllocation(alloc1)
			assert.NilError(t, err2)
			assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
			alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "pods": 1}))
			alloc2.createTime = ask2.createTime
			err3 := app2.AddAllocation(alloc2)
			assert.NilError(t, err3)
			assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
			alloc3 := newAllocationWithKey("alloc3", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1, "pods": 1}))
			alloc3.createTime = ask3.createTime
			err4 := app3.AddAllocation(alloc3)
			assert.NilError(t, err4)
			assert.Check(t, node.TryAddAllocation(alloc3), "node alloc3 failed")

			for i := 5; i < 8; i++ {
				assert.NilError(t, childQ2.TryIncAllocatedResource(resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100})))
			}
			assert.NilError(t, childQ2.TryIncAllocatedResource(ask1.GetAllocatedResource()))
			assert.NilError(t, childQ2.TryIncAllocatedResource(ask2.GetAllocatedResource()))
			assert.NilError(t, childQ2.TryIncAllocatedResource(ask3.GetAllocatedResource()))

			app4 := newApplication("app-4", "default", "root.parent.parent1.child1")
			app4.SetQueue(childQ1)
			ask4 := newAllocationAsk("alloc4", "app-4", resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": resources.Quantity(tt.askCores), "mem": 200, "pods": 1}))
			assert.NilError(t, app4.AddAllocationAsk(ask4))
			headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": resources.Quantity(tt.askCores), "pods": 1})
			preemptor := NewPreemptor(app4, headRoom, 30*time.Second, ask4, iterator(), false)

			// register predicate handler
			plugin := mock.NewPreemptionPredicatePlugin(nil, nil, false, false)
			plugins.RegisterSchedulerPlugin(plugin)
			defer plugins.UnregisterSchedulerPlugins()

			result, ok := preemptor.TryPreemption()
			assert.Assert(t, result != nil, "no result")
			assert.NilError(t, plugin.GetPredicateError())
			assert.Assert(t, ok, "no victims found")
			assert.Equal(t, "alloc4", result.Request.GetAllocationKey(), "wrong alloc")
			assert.Equal(t, nodeID1, result.NodeID, "wrong node")
			assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
			assert.Equal(t, nodeID1, alloc3.nodeID, "wrong node")
			assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
			assert.Check(t, alloc3.IsPreempted(), "alloc3 not preempted")
			if tt.expectAlloc1Preempted {
				assert.Equal(t, nodeID1, alloc1.nodeID, "wrong node")
				assert.Check(t, alloc1.IsPreempted(), "alloc1 not preempted")
			} else {
				assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
			}
			assert.Equal(t, len(ask4.GetAllocationLog()), 0)
		})
	}
}

// TestTryPreemption_OnNode_AskResTypesSame_GuaranteedSetOnPreemptorSide Test try preemption with 2 level queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed set only on preemptor queue path.
// Request (Preemptor) resource type matches with one of the victim's resource types.  Still, needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node is full. Doesn't have space to accomodate the ask.
// root.parent.parent1.child1. Guaranteed set on parent1, vcores: 2. Request of vcores: 2, mem: 200 is waiting for resources.
// root.parent.parent2.child2. Guaranteed set on parent2, vcores: 1. 6 Allocations (belongs to two diff apps) are running. 3 Allocation's usage is vcores:1. 3 more allocations usage gpu: 100. Total usage is vcores:3, gpu: 300
// root.parent.parent2.child3. No usage, no guaranteed set
// 3 Allocations of each vcores:1 running on root.parent.parent1.child2 could be preempted to free up resources for ask arrived in root.parent.parent1.child1.
// but last allocation should not be touched as preempting the same would make usage goes above the guaranteed set on preemptor or ask queue root.parent.parent2.child1.
// All remaining three allocation of each mem: 100 should not be touched at all as there is no matching resource type between these allocs and ask resource types.
func TestTryPreemption_OnNode_AskResTypesSame_GuaranteedSetOnPreemptorSide(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 3, "gpu": 300, "mem": 200})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "3", "gpu": "300", "mem": "200"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, map[string]string{"vcores": "2"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	app1, app2, app3 := createVictimApplications(childQ2, appQueueMapping)
	for i := 5; i < 8; i++ {
		askN := newAllocationAsk(alloc+strconv.Itoa(i), appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100}))
		askN.createTime = time.Now().Add(-2 * time.Minute)
		assert.NilError(t, app1.AddAllocationAsk(askN))
		allocN := newAllocationWithKey(askN.allocationKey, appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100}))
		allocN.createTime = askN.createTime
		err1 := app1.AddAllocation(allocN)
		assert.NilError(t, err1)
		assert.Check(t, node.TryAddAllocation(allocN), "node alloc1 failed")
	}

	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask1.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask2.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	ask3 := newAllocationAsk("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask3.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask3))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc1.createTime = ask1.createTime
	err2 := app1.AddAllocation(alloc1)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc2.createTime = ask2.createTime
	err3 := app2.AddAllocation(alloc2)
	assert.NilError(t, err3)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	alloc3 := newAllocationWithKey("alloc3", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc3.createTime = ask3.createTime
	err4 := app3.AddAllocation(alloc3)
	assert.NilError(t, err4)
	assert.Check(t, node.TryAddAllocation(alloc3), "node alloc3 failed")

	for i := 5; i < 8; i++ {
		assert.NilError(t, childQ2.TryIncAllocatedResource(resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100})))
	}
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask2.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask3.GetAllocatedResource()))

	app4 := newApplication("app-4", "default", "root.parent.parent1.child1")
	app4.SetQueue(childQ1)
	ask4 := newAllocationAsk("alloc4", "app-4", resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2, "mem": 200}))
	assert.NilError(t, app4.AddAllocationAsk(ask4))
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app4, headRoom, 30*time.Second, ask4, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{mock.NewPreemption(true, "alloc4", nodeID1, []string{"alloc3", "alloc2", "alloc1"}, 1, 1)}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.NilError(t, plugin.GetPredicateError())
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc4", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc3.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Check(t, alloc3.IsPreempted(), "alloc3 not preempted")
	assert.Equal(t, len(ask4.GetAllocationLog()), 0)
}

// TestTryPreemption_AskResTypesSame_GuaranteedSetOnVictimAndPreemptorSides Test try preemption with 2 level queue hierarchy.
// Guaranteed set on both victim queue path and preemptor queue path.
// Request (Preemptor) resource type matches with one of the victim's resource types.  Still, needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node has enough space to accommodate the new ask.
// root.parent.parent1.child1. Guaranteed set on parent1, vcores: 2. Request of vcores: 2, mem: 200 is waiting for resources.
// root.parent.parent2.child2. Guaranteed set on parent2, vcores: 1. 6 Allocations (belongs to two diff apps) are running. 3 Allocation's usage is vcores:1. 3 more allocations usage gpu: 100. Total usage is vcores:3, gpu: 300
// root.parent.parent2.child3. No usage, no guaranteed set
// 2 Allocations of each vcores:1 running on root.parent.parent1.child2 could be preempted to free up resources for ask arrived in root.parent.parent1.child1.
// 3rd allocation of vcores:1 should not be touched as preempting the same would make usage goes below the guaranteed set on root.parent.parent2.child2.
// All remaining three allocation of each mem: 100 should not be touched at all as there is no matching resource type between these allocs and ask resource types.
//
//nolint:funlen
func TestTryPreemption_AskResTypesSame_GuaranteedSetOnVictimAndPreemptorSides(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 5, "gpu": 700, "mem": 200})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "5", "gpu": "700", "mem": "200"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, map[string]string{"vcores": "2"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	app1, app2, app3 := createVictimApplications(childQ2, appQueueMapping)
	for i := 5; i < 8; i++ {
		askN := newAllocationAsk(alloc+strconv.Itoa(i), appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100}))
		askN.createTime = testBaseTime.Add(-2 * time.Hour)
		assert.NilError(t, app1.AddAllocationAsk(askN))
		allocN := newAllocationWithKey(askN.allocationKey, appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100}))
		allocN.createTime = askN.createTime
		err1 := app1.AddAllocation(allocN)
		assert.NilError(t, err1)
		assert.Check(t, node.TryAddAllocation(allocN), "node alloc1 failed")
	}

	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask1.createTime = testBaseTime.Add(-1 * time.Hour)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask2.createTime = testBaseTime
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	ask3 := newAllocationAsk("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask3.createTime = testBaseTime
	assert.NilError(t, app1.AddAllocationAsk(ask3))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc1.createTime = ask1.createTime
	err2 := app1.AddAllocation(alloc1)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc2.createTime = ask2.createTime
	err3 := app2.AddAllocation(alloc2)
	assert.NilError(t, err3)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	alloc3 := newAllocationWithKey("alloc3", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc3.createTime = ask3.createTime
	err4 := app3.AddAllocation(alloc3)
	assert.NilError(t, err4)
	assert.Check(t, node.TryAddAllocation(alloc3), "node alloc3 failed")

	for i := 5; i < 8; i++ {
		assert.NilError(t, childQ2.TryIncAllocatedResource(resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100})))
	}

	assert.NilError(t, childQ2.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask2.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask3.GetAllocatedResource()))

	app4 := newApplication("app-4", "default", "root.parent.parent1.child1")
	app4.SetQueue(childQ1)
	ask4 := newAllocationAsk("alloc4", "app-4", resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2, "mem": 200}))
	assert.NilError(t, app4.AddAllocationAsk(ask4))
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app4, headRoom, 30*time.Second, ask4, iterator(), false)

	// register predicate handler
	plugin := mock.NewPreemptionPredicatePlugin(nil, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.NilError(t, plugin.GetPredicateError())
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc4", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc3.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Check(t, alloc3.IsPreempted(), "alloc3 not preempted")
	assert.Equal(t, len(ask4.GetAllocationLog()), 0)
}

// TestTryPreemption_OnNode_AskResTypesSame_GuaranteedSetOnVictimAndPreemptorSides Test try preemption with 2 level queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Guaranteed set on both victim queue path and preemptor queue path.
// Request (Preemptor) resource type matches with one of the victim's resource types.  Still, needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node is full. Doesn't have enough space to accomodate the ask.
// root.parent.parent1.child1. Guaranteed set on parent1, vcores: 2. Request of vcores: 2, mem: 200 is waiting for resources.
// root.parent.parent2.child2. Guaranteed set on parent2, vcores: 1. 6 Allocations (belongs to two diff apps) are running. 3 Allocation's usage is vcores:1. 3 more allocations usage gpu: 100. Total usage is vcores:3, gpu: 300
// root.parent.parent2.child3. No usage, no guaranteed set
// 2 Allocations of each vcores:1 running on root.parent.parent1.child2 could be preempted to free up resources for ask arrived in root.parent.parent1.child1.
// 3rd allocation of vcores:1 should not be touched as preempting the same would make usage goes below the guaranteed set on root.parent.parent2.child2.
// All remaining three allocation of each mem: 100 should not be touched at all as there is no matching resource type between these allocs and ask resource types.
func TestTryPreemption_OnNode_AskResTypesSame_GuaranteedSetOnVictimAndPreemptorSides(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 3, "gpu": 700, "mem": 200})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "3", "gpu": "700", "mem": "200"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, map[string]string{"vcores": "2"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	app1, app2, app3 := createVictimApplications(childQ2, appQueueMapping)
	for i := 5; i < 8; i++ {
		askN := newAllocationAsk(alloc+strconv.Itoa(i), appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100}))
		askN.createTime = time.Now().Add(-2 * time.Minute)
		assert.NilError(t, app1.AddAllocationAsk(askN))
		allocN := newAllocationWithKey(askN.allocationKey, appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100}))
		allocN.createTime = askN.createTime
		err1 := app1.AddAllocation(allocN)
		assert.NilError(t, err1)
		assert.Check(t, node.TryAddAllocation(allocN), "node alloc1 failed")
	}

	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask1.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask2.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	ask3 := newAllocationAsk("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask3.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask3))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc1.createTime = ask1.createTime
	err2 := app1.AddAllocation(alloc1)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc2.createTime = ask2.createTime
	err3 := app2.AddAllocation(alloc2)
	assert.NilError(t, err3)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	alloc3 := newAllocationWithKey("alloc3", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc3.createTime = ask3.createTime
	err4 := app3.AddAllocation(alloc3)
	assert.NilError(t, err4)
	assert.Check(t, node.TryAddAllocation(alloc3), "node alloc3 failed")

	for i := 5; i < 8; i++ {
		assert.NilError(t, childQ2.TryIncAllocatedResource(resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": 100})))
	}

	assert.NilError(t, childQ2.TryIncAllocatedResource(ask1.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask2.GetAllocatedResource()))
	assert.NilError(t, childQ2.TryIncAllocatedResource(ask3.GetAllocatedResource()))

	app4 := newApplication("app-4", "default", "root.parent.parent1.child1")
	app4.SetQueue(childQ1)
	ask4 := newAllocationAsk("alloc4", "app-4", resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2, "mem": 200}))
	assert.NilError(t, app4.AddAllocationAsk(ask4))
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app4, headRoom, 30*time.Second, ask4, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{mock.NewPreemption(true, "alloc4", nodeID1, []string{"alloc3", "alloc2"}, 1, 1)}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.NilError(t, plugin.GetPredicateError())
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc4", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc3.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Check(t, alloc3.IsPreempted(), "alloc3 not preempted")
	assert.Equal(t, len(ask4.GetAllocationLog()), 0)
}

// TestTryPreemption_OnNode_UGParent_With_UGPreemptorChild_GNotSetOnVictimChild_As_Siblings Test try preemption with 2 level queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Under guaranteed parent with 2 child queues. Victim Child1 queue doesn't have guaranteed set. Under guaranteed Preemptor Child2 queue is starving for resources.
// Ask (Preemptor) resource type matches with the victim's resource type. Needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node is full, doesn't enough space to accommodate the ask.
// root.parent.parent1.child1. Guaranteed not set directly, but set on root.parent.parent1, vcores: 10. 2 Allocations (belongs to two diff apps) are running. Each Allocation usage is vcores:1. Total usage is vcores:2.
// root.parent.parent1.child2. Guaranteed set, vcores: 1. Ask of vcores: 1 is waiting for resources.
// root.parent.parent2.child3. No usage, no guaranteed set
// 1 Allocation on root.parent.parent1.child1 should be preempted to free up resources for ask arrived in root.parent.parent1.child2. Also, it won't lead to preemption storm or loop.
func TestTryPreemption_OnNode_UGParent_With_UGPreemptorChild_GNotSetOnVictimChild_As_Siblings(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 2})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "25"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"vcores": "20"}, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, map[string]string{"vcores": "10"}, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ1, "child2", false, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.parent1.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(appID1, childQ1)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask1.createTime = time.Now().Add(-2 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc1.createTime = ask1.createTime
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

	app2 := newApplication(appID2, "default", "root.parent.parent1.child1")
	app2.SetQueue(childQ2)
	childQ1.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(appID2, childQ2)
	ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask2.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app2.AddAllocationAsk(ask2))
	alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc2.createTime = ask2.createTime
	err2 := app2.AddAllocation(alloc2)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

	app3 := newApplication(appID3, "default", "root.parent.parent1.child2")
	app3.SetQueue(childQ2)
	childQ2.AddApplication(app3)
	appQueueMapping.AddAppQueueMapping(appID3, childQ2)
	ask3 := newAllocationAsk("alloc3", appID3, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	assert.NilError(t, app3.AddAllocationAsk(ask3))

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app3, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc2", "alloc1"}, 0, 0)}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
}

// TestTryPreemption_OnNode_UGParent_With_GNotSetOnBothChilds Test try preemption with 2 level queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Under guaranteed parent with 2 child queues. Victim Child1 queue doesn't have guaranteed set. Preemptor Child2 queue doesn't have guaranteed set.
// Ask (Preemptor) resource type matches with the victim's resource type. Needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node is full, doesn't enough space to accommodate the ask.
// root.parent.parent1.child1. Guaranteed not set directly, but set on root.parent.parent1, vcores: 10. 2 Allocations (belongs to two diff apps) are running. Each Allocation usage is vcores:1. Total usage is vcores:2.
// root.parent.parent1.child2. Guaranteed not set directly, but set on root.parent.parent1, vcores: 10. Ask of vcores: 1 is waiting for resources.
// root.parent.parent2.child3. No usage, no guaranteed set
// 1 Allocation on root.parent.parent1.child1 should not be preempted to free up resources for ask arrived in root.parent.parent1.child2 because it could lead to preemption storm or loop.
func TestTryPreemption_OnNode_UGParent_With_GNotSetOnBothChilds(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 2})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "25"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"vcores": "20"}, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, map[string]string{"vcores": "10"}, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ1, "child2", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.parent1.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(appID1, childQ1)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask1.createTime = time.Now().Add(-2 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc1.createTime = ask1.createTime
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

	app2 := newApplication(appID2, "default", "root.parent.parent1.child1")
	app2.SetQueue(childQ2)
	childQ1.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(appID2, childQ2)
	ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask2.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app2.AddAllocationAsk(ask2))
	alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc2.createTime = ask2.createTime
	err2 := app2.AddAllocation(alloc2)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

	app3 := newApplication(appID3, "default", "root.parent.parent1.child2")
	app3.SetQueue(childQ2)
	childQ2.AddApplication(app3)
	appQueueMapping.AddAppQueueMapping(appID3, childQ2)
	ask3 := newAllocationAsk("alloc3", appID3, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	assert.NilError(t, app3.AddAllocationAsk(ask3))

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app3, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	plugin := mock.NewPreemptionPredicatePlugin(nil, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result == nil, "preemption is yielding results")
	assert.Assert(t, !ok, "victims found")
}

// TestTryPreemption_OnNode_UGParent_With_UGPreemptorChild_OGVictimChild_As_Siblings Test try preemption with 2 level queue hierarchy. Since Node doesn't have enough resources to accomodate, preemption happens because of node resource constraint.
// Under guaranteed parent with 2 child queues. Over Guaranteed Victim Child1 queue has guaranteed set. Under Guaranteed Preemptor Child2 queue is starving for resources.
// Ask (Preemptor) resource type matches with the victim's resource type. Needs to be preempted because matching resource type has been configured as guaranteed.
// Setup:
// Nodes are Node1. Node is full, doesn't enough space to accommodate the ask.
// root.parent.parent1.child1. Guaranteed of vcores:1 set directly , but also set on root.parent.parent1, vcores: 10. 2 Allocations (belongs to two diff apps) are running. Each Allocation usage is vcores:1. Total usage is vcores:2.
// root.parent.parent1.child2. Guaranteed of vcores:1 set directly, but also set on root.parent.parent1, vcores: 10. Ask of vcores: 1 is waiting for resources.
// root.parent.parent2.child3. No usage, no guaranteed set
// 1 Allocation on root.parent.parent1.child1 should be preempted to free up resources for ask arrived in root.parent.parent1.child2. Also, it won't lead to preemption storm or loop.
func TestTryPreemption_OnNode_UGParent_With_UGPreemptorChild_OGVictimChild_As_Siblings(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"vcores": 2})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"vcores": "25"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"vcores": "20"}, nil, appQueueMapping)
	assert.NilError(t, err)
	parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, map[string]string{"vcores": "10"}, appQueueMapping)
	assert.NilError(t, err)
	parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ1, "child2", false, nil, map[string]string{"vcores": "1"}, appQueueMapping)
	assert.NilError(t, err)
	_, err = createManagedQueueGuaranteed(parentQ2, "child3", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.parent1.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(appID1, childQ1)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask1.createTime = time.Now().Add(-2 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc1.createTime = ask1.createTime
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

	app2 := newApplication(appID2, "default", "root.parent.parent1.child1")
	app2.SetQueue(childQ2)
	childQ1.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(appID2, childQ2)
	ask2 := newAllocationAsk("alloc2", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	ask2.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app2.AddAllocationAsk(ask2))
	alloc2 := newAllocationWithKey("alloc2", appID2, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	alloc2.createTime = ask2.createTime
	err2 := app2.AddAllocation(alloc2)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

	app3 := newApplication(appID3, "default", "root.parent.parent1.child2")
	app3.SetQueue(childQ2)
	childQ2.AddApplication(app3)
	appQueueMapping.AddAppQueueMapping(appID3, childQ2)
	ask3 := newAllocationAsk("alloc3", appID3, resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 1}))
	assert.NilError(t, app3.AddAllocationAsk(ask3))

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"vcores": 2})
	preemptor := NewPreemptor(app3, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc2"}, 0, 0)}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Equal(t, nodeID1, alloc2.nodeID, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
}

// TestTryPreemption_VictimQueue_With_OG_And_UG_ResTypes Test try preemption with 2 level queue hierarchy.
// Guaranteed set on both victim queue path and preemptor queue path.
// Victim queue has used some res types only but not all defined in guaranteed.
// Request (Preemptor) resource type matches with victim's queue used resource types, but not all the resource types defined in guaranteed.
// Though not all res types defined in victim's guaranteed not being used and not has any relevance from preemptor ask resource requirement perspective, preemption should
// be triggerred and consider the victim queue as candidate and kill the victims whose resource type matches with ask res types.
// Setup:
// Nodes are Node1 & Node2. Node has enough space to accommodate the new ask.
// root.parent.child1. Guaranteed set on root.parent.child1, first: 10, second: 2 Allocations (belongs to single app) are running. Each Allocation usage is first:10. Total usage is first:20.
// root.parent.child2. Guaranteed set on root.parent.child2, first: 10. Request of first: 5 is waiting for resources.
// 1 Allocation on root.parent.child1 should be preempted to free up resources for ask arrived in root.parent.child2 even though some guaranteed resource types is not being used at all.
func TestTryPreemption_VictimQueue_With_OG_And_UG_ResTypes(t *testing.T) {
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "second": 2})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 10, "second": 2})
	iterator := getNodeIteratorFn(node1, node2)
	appQueueMapping := NewAppQueueMapping()
	rootQ, err := createRootQueue(map[string]string{"first": "20", "storage": "4"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20", "second": "4"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, map[string]string{"first": "10", "second": "2"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 10}, appQueueMapping)
	assert.NilError(t, err)

	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"second": 4})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "unexpected result")
	assert.Equal(t, ok, true, "victims found")
	assert.Check(t, alloc1.IsPreempted() || alloc2.IsPreempted(), "alloc1 or alloc2 preempted")
}

// TestTryPreemption_VictimQueue_Under_Diff_Parent_With_OG_And_UG_ResTypes Test try preemption with 3 level queue hierarchy.
// Guaranteed set on both victim queue path and preemptor queue path.
// Victim queue has used some res types only but not all defined in guaranteed.
// Request (Preemptor) resource type matches with victim's queue used resource types, but not all the resource types defined in guaranteed.
// Though not all res types defined in victim's guaranteed not being used and not has any relevance from preemptor ask resource requirement perspective, preemption should
// be triggerred and consider the victim queue as candidate and kill the victims whose resource type matches with ask res types.
// Setup:
// Nodes are Node1 & Node2. Node has enough space to accommodate the new ask.
// root.parent.parent1.child1. Guaranteed set on root.parent.parent1.child1, first: 10, second: 2 Allocations (belongs to single app) are running. Each Allocation usage is first:10. Total usage is first:20.
// root.parent.parent2.child2. Guaranteed set on root.parent.parent2.child2, first: 10. Request of first: 5 is waiting for resources.
// 1 Allocation on root.parent.parent1.child1 should be preempted to free up resources for ask arrived in root.parent.parent2.child2 even though some guaranteed resource types of parent2 is not being used at all.
func TestTryPreemption_VictimQueue_Under_Diff_Parent_With_OG_And_UG_ResTypes(t *testing.T) {
	var tests = []struct {
		testName               string
		victimParentGuaranteed map[string]string
		askParentGuaranteed    map[string]string
		victimChildGuaranteed  map[string]string
		askChildGuaranteed     map[string]string
	}{
		{"victim queue under parent different from ask queue with some OG res types", map[string]string{"first": "10", "second": "2"}, map[string]string{"first": "10"}, nil, nil},
		{"victim queue with some OG res types under parent different from ask queue", nil, nil, map[string]string{"first": "10", "second": "2"}, map[string]string{"first": "10"}},
	}
	for _, tt := range tests {
		t.Run(tt.testName, func(t *testing.T) {
			node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "second": 2})
			node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 10, "second": 2})
			iterator := getNodeIteratorFn(node1, node2)
			appQueueMapping := NewAppQueueMapping()
			rootQ, err := createRootQueue(map[string]string{"first": "20", "storage": "4"})
			assert.NilError(t, err)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20", "second": "4"}, nil, appQueueMapping)
			assert.NilError(t, err)
			parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, tt.victimParentGuaranteed, appQueueMapping)
			assert.NilError(t, err)
			parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, tt.askParentGuaranteed, appQueueMapping)
			assert.NilError(t, err)
			childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, tt.victimChildGuaranteed, appQueueMapping)
			assert.NilError(t, err)
			childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, tt.askChildGuaranteed, appQueueMapping)
			assert.NilError(t, err)

			alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 10}, appQueueMapping)
			assert.NilError(t, err)

			app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5}, "alloc3", appQueueMapping)
			assert.NilError(t, err)

			headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"second": 4})
			preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

			result, ok := preemptor.TryPreemption()
			assert.Assert(t, result != nil, "unexpected result")
			assert.Equal(t, ok, true, "victims found")
			assert.Check(t, alloc1.IsPreempted() || alloc2.IsPreempted(), "alloc1 or alloc2 preempted")
		})
	}
}

// TestTryPreemption_AskQueue_With_OG_And_UG_ResTypes Test try preemption with 2 level queue hierarchy.
// Guaranteed set on both victim queue path and preemptor queue path.
// Ask queue has overused some res types only but not all defined in guaranteed, looking for UG resources.
// Though some res types defined in ask queue's guaranteed has been overused and not has any relevance from preemptor ask resource requirement perspective, preemption should
// be triggerred and pass through preliminary checkPreemptionQueueGuarantees checks. Just because ask has some OG res types, checkPreemptionQueueGuarantees should not fail.
// Setup:
// Nodes are Node1 & Node2. Node has enough space to accommodate the new ask.
// root.parent.child1. Guaranteed set on root.parent.child1, first: 10. 2 Allocations (belongs to single app) are running. First Allocation usage is first:10, Second Allocation usage is first:5. Total usage is first:15.
// root.parent.child2. Guaranteed set on root.parent.child2, first: 10, second: 2. 1 Allocation is running with usage as first:5, second: 3 (OG). Request of first: 5, third: 10 is waiting for resources.
// 1 Allocation on root.parent.child1 should be preempted to free up resources for ask arrived in root.parent.child2 even though it has overused few guaranteed resource types.
func TestTryPreemption_AskQueue_With_OG_And_UG_ResTypes(t *testing.T) {
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "second": 3, "third": 10})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 10, "second": 3, "third": 10})
	iterator := getNodeIteratorFn(node1, node2)
	appQueueMapping := NewAppQueueMapping()
	rootQ, err := createRootQueue(map[string]string{"first": "20", "second": "6"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20", "second": "6"}, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, nil, map[string]string{"first": "10", "second": "2"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1WithTwoDifferentAllocations(childQ1, node1, node2, map[string]resources.Quantity{"first": 10}, map[string]resources.Quantity{"first": 5}, appQueueMapping)
	assert.NilError(t, err)

	alloc3Res := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "second": 3})
	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5, "second": 3}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	alloc3 := newAllocationWithKey("alloc3", appID2, nodeID2, alloc3Res)
	alloc3.createTime = ask3.createTime
	err1 := app2.AddAllocation(alloc3)
	assert.NilError(t, err1)
	if !node2.TryAddAllocation(alloc3) {
		t.Fatal("node alloc3 failed")
	}
	if err = childQ2.TryIncAllocatedResource(ask3.GetAllocatedResource()); err != nil {
		t.Fatal("inc queue resource failed")
	}
	app3 := newApplication(appID3, "default", "root.parent.child2")
	app3.SetQueue(childQ2)
	childQ2.applications[appID3] = app3

	ask4 := newAllocationAsk("alloc4", appID3, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "third": 10}))
	err = app3.AddAllocationAsk(ask4)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"second": 6})
	preemptor := NewPreemptor(app3, headRoom, 30*time.Second, ask4, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "unexpected result")
	assert.Equal(t, ok, true, "victims found")
	assert.Check(t, alloc1.IsPreempted() || alloc2.IsPreempted(), "alloc1 or alloc2 preempted")
}

// TestTryPreemption_AskQueue_Under_DiffParent_With_OG_And_UG_ResTypes Test try preemption with 3 level queue hierarchy.
// Guaranteed set on both victim queue path and preemptor queue path.
// Ask queue has overused some res types only but not all defined in guaranteed, looking for UG resources.
// Though some res types defined in ask queue's guaranteed has been overused and not has any relevance from preemptor ask resource requirement perspective, preemption should
// be triggerred and pass through preliminary checkPreemptionQueueGuarantees checks. Just because ask has some OG res types, checkPreemptionQueueGuarantees should not fail.
// Setup:
// Nodes are Node1 & Node2. Node has enough space to accommodate the new ask.
// root.parent.parent1.child1. Guaranteed set on root.parent.parent1.child1, first: 10. 2 Allocations (belongs to single app) are running. First Allocation usage is first:10, Second Allocation usage is first:5. Total usage is first:15.
// root.parent.parent2.child2. Guaranteed set on root.parent.parent2.child2, first: 10, second: 2. 1 Allocation is running with usage as first:5, second: 3 (OG). Request of first: 5, third: 10 is waiting for resources.
// 1 Allocation on root.parent.parent1.child1 should be preempted to free up resources for ask arrived in root.parent.parent2.child2 even though it has overused few guaranteed resource types.
func TestTryPreemption_AskQueue_Under_DiffParent_With_OG_And_UG_ResTypes(t *testing.T) {
	var tests = []struct {
		testName               string
		victimParentGuaranteed map[string]string
		askParentGuaranteed    map[string]string
		victimChildGuaranteed  map[string]string
		askChildGuaranteed     map[string]string
	}{
		{"ask queue under parent different from victim queue with some OG res types", map[string]string{"first": "10"}, map[string]string{"first": "10", "second": "2"}, nil, nil},
		{"ask queue with some OG res types under parent different from victim queue", nil, nil, map[string]string{"first": "10"}, map[string]string{"first": "10", "second": "2"}},
	}
	for _, tt := range tests {
		t.Run(tt.testName, func(t *testing.T) {
			node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 10, "second": 3, "third": 10})
			node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 10, "second": 3, "third": 10})
			iterator := getNodeIteratorFn(node1, node2)
			appQueueMapping := NewAppQueueMapping()
			rootQ, err := createRootQueue(map[string]string{"first": "20", "second": "6"})
			assert.NilError(t, err)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20", "second": "6"}, nil, appQueueMapping)
			assert.NilError(t, err)
			parentQ1, err := createManagedQueueGuaranteed(parentQ, "parent1", true, nil, tt.victimParentGuaranteed, appQueueMapping)
			assert.NilError(t, err)
			parentQ2, err := createManagedQueueGuaranteed(parentQ, "parent2", true, nil, tt.askParentGuaranteed, appQueueMapping)
			assert.NilError(t, err)
			childQ1, err := createManagedQueueGuaranteed(parentQ1, "child1", false, nil, tt.victimChildGuaranteed, appQueueMapping)
			assert.NilError(t, err)
			childQ2, err := createManagedQueueGuaranteed(parentQ2, "child2", false, nil, tt.askChildGuaranteed, appQueueMapping)
			assert.NilError(t, err)

			alloc1, alloc2, err := creatApp1WithTwoDifferentAllocations(childQ1, node1, node2, map[string]resources.Quantity{"first": 10}, map[string]resources.Quantity{"first": 5}, appQueueMapping)
			assert.NilError(t, err)

			alloc3Res := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "second": 3})
			app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5, "second": 3}, "alloc3", appQueueMapping)
			assert.NilError(t, err)

			alloc3 := newAllocationWithKey("alloc3", appID2, nodeID2, alloc3Res)
			alloc3.createTime = ask3.createTime
			err1 := app2.AddAllocation(alloc3)
			assert.NilError(t, err1)
			if !node2.TryAddAllocation(alloc3) {
				t.Fatal("node alloc3 failed")
			}
			if err = childQ2.TryIncAllocatedResource(ask3.GetAllocatedResource()); err != nil {
				t.Fatal("inc queue resource failed")
			}
			app3 := newApplication(appID3, "default", "root.parent.child2")
			app3.SetQueue(childQ2)
			childQ2.applications[appID3] = app3

			ask4 := newAllocationAsk("alloc4", appID3, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "third": 10}))
			err = app3.AddAllocationAsk(ask4)
			assert.NilError(t, err)

			headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"second": 6})
			preemptor := NewPreemptor(app3, headRoom, 30*time.Second, ask4, iterator(), false)

			result, ok := preemptor.TryPreemption()
			assert.Assert(t, result != nil, "unexpected result")
			assert.Equal(t, ok, true, "victims found")
			assert.Check(t, alloc1.IsPreempted() || alloc2.IsPreempted(), "alloc1 or alloc2 preempted")
		})
	}
}

func Test_PreemptForAppOnReservedNode(t *testing.T) {
	rootQ, err := createRootQueue(map[string]string{"first": "6"})
	assert.NilError(t, err, "root queue create failed")
	var childQ *Queue
	childQ, err = createManagedQueueGuaranteed(rootQ, "child", false, map[string]string{"first": "10"}, map[string]string{"first": "10"}, nil)
	assert.NilError(t, err, "child queue create failed")
	node1 := newNode("node1", map[string]resources.Quantity{"first": 6})
	node1.SetOccupiedResource(resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	iterator := getNodeIteratorFn(node1)
	getNode := func(id string) *Node {
		if id == node1.NodeID {
			return node1
		}
		return nil
	}

	app := newApplication(appID1, "default", childQ.QueuePath)
	app.SetQueue(childQ)
	childQ.AddApplication(app)

	// the stale reservation below is cancelled while preemption builds its working state, and this run
	// does not preempt anything. The release must still be reported so the partition level counter can
	// be corrected. The callback runs on its own go routine, so collect the value over a channel.
	releasedCh := make(chan int, 2)
	app.SetReservationReleasedCallback(func(released int) {
		releasedCh <- released
	})

	// (1) no-priority ask, RESERVED on node1 ask does not fit in free node resources
	askLow := newAllocationAsk(aKey, appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	// must be more than wait timeout (default 60min) + delay (default 2sec) ago
	askLow.createTime = time.Now().Add(-90 * time.Minute)
	assert.NilError(t, app.AddAllocationAsk(askLow), "ask addition to app should not have failed")
	assert.NilError(t, app.Reserve(node1, askLow), "reservation on node should not have failed")
	nodeRes := node1.GetReservations()
	assert.Equal(t, len(nodeRes), 1, "expected 1 reservation")
	nodeRes[0].createTime = nodeRes[0].createTime.Add(-90 * time.Minute)

	// priority ask on the SAME app that will enter preemption as node is full (usage + reservation)
	askHigh := newAllocationAskPriority(aKey2, "repro-app", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 3}), 100)
	askHigh.allowPreemptOther = true
	askHigh.createTime = time.Now().Add(-10 * time.Second)
	assert.NilError(t, app.AddAllocationAsk(askHigh), "add high ask")

	remaining := 2
	// waiting ask fits on the node, fits in the queue created 10 sec ago (larger than preemption delay)
	// headroom == max for the queue
	// preemption turned on with a 1-second delay and at least 1 attempt remaining
	// unreserve must not block on the node and reserve the node for this preemption
	// NOTE: deadlock detection in locking fails this test if regressed
	result := app.tryAllocate(resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}), true, 1*time.Second, &remaining, iterator, iterator, getNode)
	assert.Assert(t, result != nil, "expected and allocation result back")
	assert.Equal(t, result.ResultType, Reserved, "expected result type to be Reserved")

	// no victims exist on the node so the preemption itself never runs: the high priority ask is not
	// marked, and the reservation that was returned belongs to the low priority ask that was released above
	assert.Check(t, !askHigh.HasTriggeredPreemption(), "preemption should not have been triggered")
	assert.Equal(t, result.Request.GetAllocationKey(), aKey, "expected the released ask to be reserved again")
	select {
	case released := <-releasedCh:
		assert.Equal(t, released, 1, "expected 1 released reservation to be reported")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the released reservation to be reported")
	}
}

// Test_PreemptReleasesReservationsOnSuccess checks the reservation release accounting for the run that
// does preempt. A stale low priority reservation is cancelled while the working state is built, and the
// preemption then succeeds on that same node. The release must be reported exactly once, and it must not
// also be carried on the allocation result: the partition decrements that separately.
func Test_PreemptReleasesReservationsOnSuccess(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 5, "pods": 1})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 5, "pods": 1})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "10", "pods": "2"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	alloc1, alloc2, err := creatApp1(childQ1, node1, node2, map[string]resources.Quantity{"first": 5, "pods": 1}, appQueueMapping)
	assert.NilError(t, err)

	app2 := newApplication(appID2, "default", childQ2.QueuePath)
	app2.SetQueue(childQ2)
	childQ2.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ2)

	releasedCh := make(chan int, 2)
	app2.SetReservationReleasedCallback(func(released int) {
		releasedCh <- released
	})

	// stale low priority ask holding a reservation on the node the preemption will pick
	askReserved := newAllocationAsk("alloc4", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "pods": 1}))
	askReserved.createTime = time.Now().Add(-90 * time.Minute)
	assert.NilError(t, app2.AddAllocationAsk(askReserved), "ask addition to app should not have failed")
	assert.NilError(t, app2.Reserve(node2, askReserved), "reservation on node should not have failed")
	nodeRes := node2.GetReservations()
	assert.Equal(t, len(nodeRes), 1, "expected 1 reservation")
	// must be older than the reservation wait timeout for the cancellation to trigger
	nodeRes[0].createTime = nodeRes[0].createTime.Add(-90 * time.Minute)

	// higher priority ask that drives the preemption
	ask3 := newAllocationAskPriority("alloc3", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "pods": 1}), 100)
	assert.NilError(t, app2.AddAllocationAsk(ask3), "ask addition to app should not have failed")

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "pods": 3})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// register predicate handler
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "alloc3", nodeID2, []string{"alloc2"}, 0, 0),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, result.NodeID, nodeID2, "wrong node")
	assert.Check(t, !alloc1.IsPreempted(), "alloc1 preempted")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	// the release is reported over the callback, not on the result: the partition applies both and would
	// otherwise decrement twice for the same cancellation
	assert.Equal(t, result.CancelledReservations, 0, "release must not be carried on the allocation result")
	assert.Equal(t, len(node2.GetReservations()), 0, "reservation should have been cancelled")

	select {
	case released := <-releasedCh:
		assert.Equal(t, released, 1, "expected 1 released reservation to be reported")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the released reservation to be reported")
	}
	select {
	case extra := <-releasedCh:
		t.Fatalf("released reservation reported twice, second report was %d", extra)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestTryPreemption_NodeAvailableDeficit proves YUNIKORN-3449:
// When a node has partial available capacity, preemption should succeed if victims cover the remaining deficit.
func TestTryPreemption_NodeAvailableDeficit(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 4})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "20"}, map[string]string{"first": "15"}, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	// alloc1 on node-1 uses first: 2. (Node capacity: 4, so nodeAvailable = 2 free)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

	// Preemptor ask in childQ2 needs first: 4
	app2, ask2, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 4}, "alloc2", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask2, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, ok, "preemption should succeed: 2 available on node + 2 victim = 4 needed")
	assert.Assert(t, result != nil, "expected non-nil allocation result")
	assert.Equal(t, "alloc2", result.Request.GetAllocationKey())
	assert.Equal(t, nodeID1, result.NodeID)
	assert.Check(t, alloc1.IsPreempted(), "alloc1 should be preempted")
}

// TestTryPreemption_ResidualShortfall verifies preemption shortfall behavior when queue headroom
// and node availability interact with victim selection.
//
//nolint:funlen // Table-driven preemption shortfall test
func TestTryPreemption_ResidualShortfall(t *testing.T) {
	const (
		victimQueueKey  = "child3"
		siblingQueueKey = "child4"
		victimAllocKey  = "victimAlloc"
		siblingAllocKey = "allocSibling"
	)

	type nodeSpec struct {
		nodeID   string
		capacity int
	}

	type allocSpec struct {
		allocKey  string
		appID     string
		queueName string
		nodeID    string
		quantity  int
		priority  int32
	}

	tests := []struct {
		name              string
		nodes             []nodeSpec
		rootMax           int
		parentMax         int
		askQuantity       int
		allocations       []allocSpec
		feasibleNodes     map[string]int
		expectedOk        bool
		expectedResultKey string
		expectedNodeID    string
		expectedPreempted map[string]bool
	}{
		{
			name: "queue deficit satisfied by victims",
			nodes: []nodeSpec{
				{nodeID: nodeID1, capacity: 30},
				{nodeID: nodeID2, capacity: 30},
			},
			rootMax:     60,
			parentMax:   10,
			askQuantity: 10,
			allocations: []allocSpec{
				{allocKey: victimAllocKey, appID: appID3, queueName: victimQueueKey, nodeID: nodeID2, quantity: 5, priority: 0},
			},
			feasibleNodes:     map[string]int{nodeID2: 1},
			expectedOk:        true,
			expectedResultKey: "alloc3",
			expectedNodeID:    nodeID2,
			expectedPreempted: map[string]bool{victimAllocKey: true},
		},
		{
			name: "queue deficit unsatisfied with protected allocation",
			nodes: []nodeSpec{
				{nodeID: nodeID1, capacity: 30},
				{nodeID: nodeID2, capacity: 30},
			},
			rootMax:     60,
			parentMax:   10,
			askQuantity: 10,
			allocations: []allocSpec{
				{allocKey: victimAllocKey, appID: appID3, queueName: victimQueueKey, nodeID: nodeID2, quantity: 5, priority: 0},
				{allocKey: siblingAllocKey, appID: "app-4", queueName: siblingQueueKey, nodeID: nodeID1, quantity: 2, priority: 100},
			},
			feasibleNodes:     map[string]int{nodeID2: 1},
			expectedOk:        false,
			expectedPreempted: map[string]bool{victimAllocKey: false, siblingAllocKey: false},
		},
		{
			name: "node fits but queue headroom insufficient",
			nodes: []nodeSpec{
				{nodeID: nodeID1, capacity: 4},
				{nodeID: nodeID2, capacity: 3},
			},
			rootMax:     20,
			parentMax:   6,
			askQuantity: 4,
			allocations: []allocSpec{
				{allocKey: victimAllocKey, appID: appID3, queueName: victimQueueKey, nodeID: nodeID1, quantity: 2, priority: 0},
				{allocKey: siblingAllocKey, appID: "app-4", queueName: siblingQueueKey, nodeID: nodeID2, quantity: 3, priority: 100},
			},
			feasibleNodes:     nil,
			expectedOk:        false,
			expectedPreempted: map[string]bool{victimAllocKey: false, siblingAllocKey: false},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			appQueueMapping := NewAppQueueMapping()
			nodesMap := make(map[string]*Node)
			var nodes []*Node
			for _, n := range tc.nodes {
				node := newNode(n.nodeID, map[string]resources.Quantity{"first": resources.Quantity(n.capacity)})
				nodesMap[n.nodeID] = node
				nodes = append(nodes, node)
			}
			iterator := getNodeIteratorFn(nodes...)
			rootQ, err := createRootQueue(map[string]string{"first": strconv.Itoa(tc.rootMax)})
			assert.NilError(t, err)

			parentMaxStr := strconv.Itoa(tc.parentMax)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": parentMaxStr}, map[string]string{"first": parentMaxStr}, appQueueMapping)
			assert.NilError(t, err)
			childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": parentMaxStr}, map[string]string{"first": parentMaxStr}, appQueueMapping)
			assert.NilError(t, err)

			queueMap := map[string]*Queue{"child2": childQ2}
			allocationsMap := make(map[string]*Allocation)
			for _, alloc := range tc.allocations {
				childQ, ok := queueMap[alloc.queueName]
				if !ok {
					var childErr error
					childQ, childErr = createManagedQueueGuaranteed(parentQ, alloc.queueName, false, map[string]string{"first": parentMaxStr}, nil, appQueueMapping)
					assert.NilError(t, childErr)
					queueMap[alloc.queueName] = childQ
				}

				app := newApplication(alloc.appID, "default", childQ.QueuePath)
				app.SetQueue(childQ)
				childQ.AddApplication(app)
				appQueueMapping.AddAppQueueMapping(app.ApplicationID, childQ)

				ask := newAllocationAskPriority(alloc.allocKey, alloc.appID, resources.NewResourceFromMap(map[string]resources.Quantity{"first": resources.Quantity(alloc.quantity)}), alloc.priority)
				assert.NilError(t, app.AddAllocationAsk(ask))
				allocation := newAllocationAll(alloc.allocKey, alloc.appID, alloc.nodeID, "", resources.NewResourceFromMap(map[string]resources.Quantity{"first": resources.Quantity(alloc.quantity)}), false, alloc.priority)
				assert.NilError(t, app.AddAllocation(allocation))

				assert.Check(t, nodesMap[alloc.nodeID].TryAddAllocation(allocation), "TryAddAllocation failed for %s on %s", alloc.allocKey, alloc.nodeID)
				assert.NilError(t, childQ.TryIncAllocatedResource(ask.GetAllocatedResource()))
				allocationsMap[alloc.allocKey] = allocation
			}

			app2, preemptorAsk, err := creatApp2(childQ2, map[string]resources.Quantity{"first": resources.Quantity(tc.askQuantity)}, "alloc3", appQueueMapping)
			assert.NilError(t, err)

			headRoom := childQ2.getHeadRoom()
			preemptor := NewPreemptor(app2, headRoom, 30*time.Second, preemptorAsk, iterator(), false)

			if len(tc.feasibleNodes) > 0 {
				plugin := mock.NewPreemptionPredicatePlugin(nil, tc.feasibleNodes, false, false)
				plugins.RegisterSchedulerPlugin(plugin)
				defer plugins.UnregisterSchedulerPlugins()
			}

			result, ok := preemptor.TryPreemption()
			assert.Equal(t, ok, tc.expectedOk)
			if tc.expectedOk {
				assert.Assert(t, result != nil, "expected non-nil result")
				assert.Equal(t, tc.expectedResultKey, result.Request.GetAllocationKey())
				assert.Equal(t, tc.expectedNodeID, result.NodeID)
			} else {
				assert.Assert(t, result == nil, "expected nil result")
				assertAllocationLog(t, preemptorAsk, []string{common.PreemptionShortfall})
			}

			for allocKey, expectedPreempted := range tc.expectedPreempted {
				assert.Equal(t, allocationsMap[allocKey].IsPreempted(), expectedPreempted, "unexpected preemption status for %s", allocKey)
			}
		})
	}
}

// TestTryPreemption_PredicateVictimsNotTruncated verifies that when predicate evaluation (e.g. anti-affinity)
// requires multiple victims on a node, Core does not drop victims that exceed the raw resource requirement of the ask.
func TestTryPreemption_PredicateVictimsNotTruncated(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 10})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "20"}, map[string]string{"first": "15"}, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	// alloc1: created earlier, usage first: 5
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	ask1.createTime = time.Now().Add(-1 * time.Minute)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	alloc1.createTime = ask1.createTime
	err1 := app1.AddAllocation(alloc1)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

	// alloc2: created newer, usage first: 5
	ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	ask2.createTime = time.Now()
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	alloc2 := newAllocationWithKey("alloc2", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}))
	alloc2.createTime = ask2.createTime
	err2 := app1.AddAllocation(alloc2)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

	// Preemptor ask in childQ2 needs first: 5
	app2, ask3, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 5}, "alloc3", appQueueMapping)
	assert.NilError(t, err)

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, ask3, iterator(), false)

	// Shim indicates that BOTH alloc2 (index 0) and alloc1 (index 1) must be preempted
	preemptions := []mock.Preemption{
		mock.NewPreemption(true, "alloc3", nodeID1, []string{"alloc2", "alloc1"}, 0, 1),
	}
	plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, result != nil, "no result")
	assert.Assert(t, ok, "no victims found")
	assert.Equal(t, "alloc3", result.Request.GetAllocationKey(), "wrong alloc")
	assert.Equal(t, nodeID1, result.NodeID, "wrong node")
	assert.Check(t, alloc2.IsPreempted(), "alloc2 not preempted")
	assert.Check(t, alloc1.IsPreempted(), "alloc1 not preempted")
}

// TestTryPreemption_PrematureVictimLoopTermination proves that if an early victim candidate
// on a node exceeds the ask queue's remaining guaranteed resource, calculateVictimsByNode does not
// prematurely abort evaluating subsequent viable victims on that same node.
func TestTryPreemption_PrematureVictimLoopTermination(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 10})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	ask2.createTime = time.Now().Add(-10 * time.Second)
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	alloc2 := newAllocationWithKey("alloc2", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	alloc2.createTime = ask2.createTime
	err1 := app1.AddAllocation(alloc2)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	ask1.createTime = time.Now().Add(-5 * time.Second)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	alloc1.createTime = ask1.createTime
	err2 := app1.AddAllocation(alloc1)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

	app2 := newApplication(appID2, "default", "root.parent.child2")
	app2.SetQueue(childQ2)
	childQ2.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ2)

	existingAsk := newAllocationAsk("existing", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	assert.NilError(t, app2.AddAllocationAsk(existingAsk))
	assert.NilError(t, childQ2.TryIncAllocatedResource(existingAsk.GetAllocatedResource()))

	preemptorAsk := newAllocationAsk("preemptor", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	assert.NilError(t, app2.AddAllocationAsk(preemptorAsk))
	childQ2.incPendingResource(preemptorAsk.GetAllocatedResource())

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, preemptorAsk, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, ok)
	assert.Assert(t, result != nil)
	assert.Equal(t, "preemptor", result.Request.GetAllocationKey())
	assert.Equal(t, nodeID1, result.NodeID)
	assert.Check(t, alloc1.IsPreempted())
	assert.Check(t, !alloc2.IsPreempted())
}

// TestTryPreemption_DecoupleAskQueueQuotaFromVictimSize proves that a large candidate victim
// (e.g. 8 cores) on a node can be preempted to satisfy a small ask (e.g. 2 cores) whose queue has
// sufficient remaining guaranteed quota (e.g. 2 cores), without being rejected simply because the
// victim's resource size exceeds the ask queue's remaining guaranteed headroom.
func TestTryPreemption_DecoupleAskQueueQuotaFromVictimSize(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 10})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	// alloc2 is older (-10s) and fits in askQueue's remaining guaranteed resource (2)
	ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	ask2.createTime = time.Now().Add(-10 * time.Second)
	assert.NilError(t, app1.AddAllocationAsk(ask2))
	alloc2 := newAllocationWithKey("alloc2", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	alloc2.createTime = ask2.createTime
	err1 := app1.AddAllocation(alloc2)
	assert.NilError(t, err1)
	assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

	// alloc1 is newer (-5s), so it sorts before alloc2, but is too large (8) to fit in askQueue's remaining headroom (2)
	// alloc1 is 8 cores on the node (the only victim on this node)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	ask1.createTime = time.Now().Add(-5 * time.Second)
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	alloc1.createTime = ask1.createTime
	err2 := app1.AddAllocation(alloc1)
	assert.NilError(t, err2)
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

	// Preemptor app in childQ2. Guaranteed is 10, existing usage is 8, remaining guaranteed is 2.
	app2 := newApplication(appID2, "default", "root.parent.child2")
	app2.SetQueue(childQ2)
	childQ2.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ2)

	existingAsk := newAllocationAsk("existing", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	assert.NilError(t, app2.AddAllocationAsk(existingAsk))
	assert.NilError(t, childQ2.TryIncAllocatedResource(existingAsk.GetAllocatedResource()))

	// Preemptor ask needs 2 cores.
	preemptorAsk := newAllocationAsk("preemptor", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	assert.NilError(t, app2.AddAllocationAsk(preemptorAsk))
	childQ2.incPendingResource(preemptorAsk.GetAllocatedResource())

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, preemptorAsk, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, ok, "preemption should succeed")
	assert.Assert(t, result != nil)
	assert.Equal(t, "preemptor", result.Request.GetAllocationKey())
	assert.Equal(t, nodeID1, result.NodeID)
	assert.Check(t, alloc1.IsPreempted(), "alloc1 should be preempted")
}

// TestTryPreemption_PredicateTailVictimsNotTruncated proves that candidate victims routed to 'tail'
// (e.g. required for Kubernetes predicate evaluation like PodAntiAffinity, but not directly reducing
// TestTryPreemption_PredicateTailVictimsNotTruncated proves that candidate victims routed to 'tail'
// (e.g. required for Kubernetes predicate evaluation like PodAntiAffinity, but not directly reducing
// the ask's resource shortfall) are not truncated or discarded when an earlier victim in 'head'
// consumes the ask queue's remaining guaranteed quota in the snapshot.
// It also proves that when predicates are satisfied at index 0, tail victims are spared (no overkill).
func TestTryPreemption_PredicateTailVictimsNotTruncated(t *testing.T) {
	tests := []struct {
		name                string
		predicatePassIndex  int32
		expectAlloc1Preempt bool
		expectAlloc2Preempt bool
	}{
		{
			name:                "tail victim preempted when required by anti-affinity",
			predicatePassIndex:  1,
			expectAlloc1Preempt: true,
			expectAlloc2Preempt: true,
		},
		{
			name:                "tail victim spared when no anti-affinity (no overkill)",
			predicatePassIndex:  0,
			expectAlloc1Preempt: true,
			expectAlloc2Preempt: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			appQueueMapping := NewAppQueueMapping()
			node := newNode(nodeID1, map[string]resources.Quantity{"first": 2})
			iterator := getNodeIteratorFn(node)
			rootQ, err := createRootQueue(map[string]string{"first": "20"})
			assert.NilError(t, err)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "4"}, appQueueMapping)
			assert.NilError(t, err)
			childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
			assert.NilError(t, err)
			childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "20"}, map[string]string{"first": "4"}, appQueueMapping)
			assert.NilError(t, err)

			app1 := newApplication(appID1, "default", "root.parent.child1")
			app1.SetQueue(childQ1)
			childQ1.AddApplication(app1)
			appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

			// alloc1 on node: first: 1 (reduces shortfall of "first", goes to head)
			ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}))
			ask1.createTime = time.Now().Add(-5 * time.Second)
			assert.NilError(t, app1.AddAllocationAsk(ask1))
			alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}))
			alloc1.createTime = ask1.createTime
			assert.NilError(t, app1.AddAllocation(alloc1))
			assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
			assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

			// alloc2 on node: first: 1 (shortfall already zero, goes to tail, but required for predicate e.g. PodAntiAffinity)
			ask2 := newAllocationAsk("alloc2", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}))
			ask2.createTime = time.Now().Add(-10 * time.Second)
			assert.NilError(t, app1.AddAllocationAsk(ask2))
			alloc2 := newAllocationWithKey("alloc2", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}))
			alloc2.createTime = ask2.createTime
			assert.NilError(t, app1.AddAllocation(alloc2))
			assert.Check(t, node.TryAddAllocation(alloc2), "node alloc2 failed")
			assert.NilError(t, childQ1.TryIncAllocatedResource(ask2.GetAllocatedResource()))

			// Preemptor app in childQ2.
			// Guaranteed is first: 4. Existing usage is first: 3. Remaining is first: 1.
			app2 := newApplication(appID2, "default", "root.parent.child2")
			app2.SetQueue(childQ2)
			childQ2.AddApplication(app2)
			appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ2)

			existingAsk := newAllocationAsk("existing", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 3}))
			assert.NilError(t, app2.AddAllocationAsk(existingAsk))
			assert.NilError(t, childQ2.TryIncAllocatedResource(existingAsk.GetAllocatedResource()))

			// Preemptor ask needs first: 1.
			preemptorAsk := newAllocationAsk("preemptor", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}))
			assert.NilError(t, app2.AddAllocationAsk(preemptorAsk))
			childQ2.incPendingResource(preemptorAsk.GetAllocatedResource())

			preemptions := []mock.Preemption{
				mock.NewPreemption(true, "preemptor", nodeID1, []string{"alloc1", "alloc2"}, 0, tt.predicatePassIndex),
			}
			plugin := mock.NewPreemptionPredicatePlugin(preemptions, nil, false, false)
			plugins.RegisterSchedulerPlugin(plugin)
			defer plugins.UnregisterSchedulerPlugins()

			headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
			preemptor := NewPreemptor(app2, headRoom, 30*time.Second, preemptorAsk, iterator(), false)

			result, ok := preemptor.TryPreemption()
			assert.Assert(t, ok, "preemption should succeed")
			assert.Assert(t, result != nil)
			assert.Equal(t, "preemptor", result.Request.GetAllocationKey())
			assert.Equal(t, nodeID1, result.NodeID)
			assert.Equal(t, alloc1.IsPreempted(), tt.expectAlloc1Preempt, "alloc1 preempted status mismatch")
			assert.Equal(t, alloc2.IsPreempted(), tt.expectAlloc2Preempt, "alloc2 preempted status mismatch")
		})
	}
}

// TestTryPreemption_DecoupleAskQueueQuotaFromVictimSize_AdditionalVictims proves that a large candidate victim
// (e.g. 8 cores) in an over-allocated sibling queue can be preempted to satisfy a small ask (e.g. 2 cores)
// whose queue has sufficient remaining guaranteed quota (e.g. 2 cores), without being rejected in
// calculateAdditionalVictims simply because the victim's resource size exceeds the ask queue's remaining guaranteed headroom.
func TestTryPreemption_DecoupleAskQueueQuotaFromVictimSize_AdditionalVictims(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 30})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "30"})
	assert.NilError(t, err)
	// Parent Max = 16, Guaranteed = 10
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "16"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, nil, nil, appQueueMapping)
	assert.NilError(t, err)
	childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", "root.parent.child1")
	app1.SetQueue(childQ1)
	childQ1.AddApplication(app1)
	appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

	// alloc1 in child1 uses 8 on node1 (the only victim in child1)
	ask1 := newAllocationAsk("alloc1", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	assert.NilError(t, app1.AddAllocationAsk(ask1))
	alloc1 := newAllocationWithKey("alloc1", appID1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	assert.NilError(t, app1.AddAllocation(alloc1))
	assert.Check(t, node.TryAddAllocation(alloc1), "node alloc1 failed")
	assert.NilError(t, childQ1.TryIncAllocatedResource(ask1.GetAllocatedResource()))

	// Preemptor app in childQ2. Guaranteed is 10, existing usage is 8, remaining guaranteed is 2.
	app2 := newApplication(appID2, "default", "root.parent.child2")
	app2.SetQueue(childQ2)
	childQ2.AddApplication(app2)
	appQueueMapping.AddAppQueueMapping(app2.ApplicationID, childQ2)

	existingAsk := newAllocationAsk("existing", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8}))
	assert.NilError(t, app2.AddAllocationAsk(existingAsk))
	assert.NilError(t, childQ2.TryIncAllocatedResource(existingAsk.GetAllocatedResource()))

	// Preemptor ask needs 2 cores.
	preemptorAsk := newAllocationAsk("preemptor", appID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}))
	assert.NilError(t, app2.AddAllocationAsk(preemptorAsk))
	childQ2.incPendingResource(preemptorAsk.GetAllocatedResource())

	// Parent has allocated = 8 (child1) + 8 (child2) = 16 == parent Max (16).
	// Queue headroom is 0. Node has 30 - 8 = 22 available.
	headRoom := childQ2.getHeadRoom()
	assert.Assert(t, resources.IsZero(headRoom), "expected 0 headroom")

	preemptor := NewPreemptor(app2, headRoom, 30*time.Second, preemptorAsk, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, ok, "preemption should succeed by preempting oversized victim from sibling queue")
	assert.Assert(t, result != nil)
	assert.Equal(t, "preemptor", result.Request.GetAllocationKey())
	assert.Check(t, alloc1.IsPreempted(), "alloc1 should be preempted")
}

func TestPreemptor_hasPreemptionShortfall(t *testing.T) {
	ask := newAllocationAsk("ask1", "app1", resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}))
	nodeID := nodeID1

	tests := []struct {
		name                 string
		nodeAvail            *resources.Resource
		nodeVictimsResource  *resources.Resource
		totalVictimsResource *resources.Resource
		headRoom             *resources.Resource
		expectedShortfall    bool
	}{
		{
			name:                 "empty victims",
			nodeAvail:            resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}),
			nodeVictimsResource:  resources.NewResource(),
			totalVictimsResource: resources.NewResource(),
			headRoom:             resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}),
			expectedShortfall:    true,
		},
		{
			name:                 "node capacity shortfall",
			nodeAvail:            resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}),
			nodeVictimsResource:  resources.NewResourceFromMap(map[string]resources.Quantity{"first": 3}),
			totalVictimsResource: resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}),
			headRoom:             resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}),
			expectedShortfall:    true,
		},
		{
			name:                 "queue headroom shortfall",
			nodeAvail:            resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}),
			nodeVictimsResource:  resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}),
			totalVictimsResource: resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}),
			headRoom:             resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2}),
			expectedShortfall:    true,
		},
		{
			name:                 "both satisfied",
			nodeAvail:            resources.NewResourceFromMap(map[string]resources.Quantity{"first": 4}),
			nodeVictimsResource:  resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}),
			totalVictimsResource: resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}),
			headRoom:             resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}),
			expectedShortfall:    false,
		},
		{
			name:                 "queue unconstrained (nil headroom)",
			nodeAvail:            resources.NewResourceFromMap(map[string]resources.Quantity{"first": 4}),
			nodeVictimsResource:  resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}),
			totalVictimsResource: resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}),
			headRoom:             nil,
			expectedShortfall:    false,
		},
		{
			name:                 "queue unconstrained (resource type absent in headroom)",
			nodeAvail:            resources.NewResourceFromMap(map[string]resources.Quantity{"first": 4}),
			nodeVictimsResource:  resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}),
			totalVictimsResource: resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}),
			headRoom:             resources.NewResourceFromMap(map[string]resources.Quantity{"unrelated_resource_type": 10}),
			expectedShortfall:    false,
		},
		{
			name:                 "foreign victim only with sufficient queue headroom",
			nodeAvail:            resources.NewResourceFromMap(map[string]resources.Quantity{"first": 4}),
			nodeVictimsResource:  resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}),
			totalVictimsResource: resources.NewResource(),
			headRoom:             resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}),
			expectedShortfall:    false,
		},
		{
			name:                 "foreign victim only with insufficient queue headroom",
			nodeAvail:            resources.NewResourceFromMap(map[string]resources.Quantity{"first": 4}),
			nodeVictimsResource:  resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}),
			totalVictimsResource: resources.NewResource(),
			headRoom:             resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}),
			expectedShortfall:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := &Preemptor{
				ask:      ask,
				headRoom: tc.headRoom,
				nodeAvailableMap: map[string]*resources.Resource{
					nodeID: tc.nodeAvail,
				},
			}
			assert.Equal(t, p.hasPreemptionShortfall(nodeID, tc.nodeVictimsResource, tc.totalVictimsResource), tc.expectedShortfall)
		})
	}
}

func createForeignAllocation(allocKey, nodeID string, res *resources.Resource, priority int32, allowPreemptSelf, staticPod, daemonSet bool) *Allocation {
	foreignType := siCommon.AllocTypeDefault
	if staticPod {
		foreignType = siCommon.AllocTypeStatic
	}
	tags := map[string]string{
		siCommon.Foreign: foreignType,
	}
	if daemonSet {
		tags[siCommon.DomainYuniKorn+siCommon.KeyRequiredNode] = nodeID
	}
	return NewAllocationFromSI(&si.Allocation{
		AllocationKey:    allocKey,
		AllocationTags:   tags,
		ResourcePerAlloc: res.ToProto(),
		Priority:         priority,
		NodeID:           nodeID,
		PreemptionPolicy: &si.PreemptionPolicy{
			AllowPreemptSelf:  allowPreemptSelf,
			AllowPreemptOther: false,
		},
	})
}

func TestInitWorkingState_ForeignVictims(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 100, "second": 100})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "100", "second": "100"})
	assert.NilError(t, err)
	childQ, err := createManagedQueueGuaranteed(rootQ, "child", false, map[string]string{"first": "100"}, map[string]string{"first": "50"}, appQueueMapping)
	assert.NilError(t, err)

	resMatch := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5})
	resNoMatch := resources.NewResourceFromMap(map[string]resources.Quantity{"second": 5})

	staticForeign := createForeignAllocation("foreign-static", nodeID1, resMatch, 1, false, true, false)
	nonPreemptableForeign := NewAllocationFromSI(&si.Allocation{
		AllocationKey:    "foreign-non-preemptable",
		AllocationTags:   map[string]string{siCommon.Foreign: siCommon.AllocTypeNonPreemptable},
		ResourcePerAlloc: resMatch.ToProto(),
		Priority:         1,
		NodeID:           nodeID1,
		PreemptionPolicy: &si.PreemptionPolicy{
			AllowPreemptSelf:  false,
			AllowPreemptOther: false,
		},
	})
	dsForeign := createForeignAllocation("foreign-ds", nodeID1, resMatch, 1, false, false, true)
	preemptedForeign := createForeignAllocation("foreign-preempted", nodeID1, resMatch, 1, true, false, false)
	assert.NilError(t, preemptedForeign.MarkPreempted())
	releasedForeign := createForeignAllocation("foreign-released", nodeID1, resMatch, 1, true, false, false)
	assert.NilError(t, releasedForeign.SetReleased(true))
	noMatchForeign := createForeignAllocation("foreign-nomatch", nodeID1, resNoMatch, 1, true, false, false)
	equalPrioForeign := createForeignAllocation("foreign-equal-prio", nodeID1, resMatch, 10, true, false, false)
	higherPrioForeign := createForeignAllocation("foreign-higher-prio", nodeID1, resMatch, 20, true, false, false)
	eligibleOptedOut := createForeignAllocation("foreign-opted-out", nodeID1, resMatch, 1, false, false, false)
	eligibleLowPrio := createForeignAllocation("foreign-low-prio", nodeID1, resMatch, 2, true, false, false)
	eligibleMidPrio := createForeignAllocation("foreign-mid-prio", nodeID1, resMatch, 5, true, false, false)

	for _, fAlloc := range []*Allocation{
		staticForeign, nonPreemptableForeign, dsForeign, preemptedForeign, releasedForeign,
		noMatchForeign, equalPrioForeign, higherPrioForeign,
		eligibleOptedOut, eligibleMidPrio, eligibleLowPrio,
	} {
		assert.Check(t, node.TryAddAllocation(fAlloc), "failed to add %s", fAlloc.GetAllocationKey())
	}

	app := newApplication(appID1, "default", childQ.QueuePath)
	app.SetQueue(childQ)
	childQ.AddApplication(app)
	appQueueMapping.AddAppQueueMapping(app.ApplicationID, childQ)

	ask := newAllocationAskPriority("ask-preemptor", appID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}), 10)
	assert.NilError(t, app.AddAllocationAsk(ask))

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 100})
	preemptor := NewPreemptor(app, headRoom, 30*time.Second, ask, iterator(), false)
	preemptor.initWorkingState()

	nodeVictims := preemptor.allocationsByNode[nodeID1]
	assert.Equal(t, len(nodeVictims), 3)
	assert.Equal(t, nodeVictims[0].GetAllocationKey(), "foreign-low-prio")
	assert.Equal(t, nodeVictims[1].GetAllocationKey(), "foreign-mid-prio")
	assert.Equal(t, nodeVictims[2].GetAllocationKey(), "foreign-opted-out")
	for _, v := range nodeVictims {
		_, inQueueMap := preemptor.queueByAlloc[v.GetAllocationKey()]
		assert.Assert(t, !inQueueMap, "foreign allocation should not be in queueByAlloc")
	}
}

func TestTryPreemption_ForeignVictimOnNode(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 10})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "10"})
	assert.NilError(t, err)
	childQ, err := createManagedQueueGuaranteed(rootQ, "child", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	// Two foreign allocations occupy the node: foreign1 (5) reduces shortfall to 0, foreign2 (5) goes to tail in Pass 1
	foreign1 := createForeignAllocation("foreign-1", nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}), 1, true, false, false)
	foreign2 := createForeignAllocation("foreign-2", nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}), 5, true, false, false)
	assert.Check(t, node.TryAddAllocation(foreign1))
	assert.Check(t, node.TryAddAllocation(foreign2))

	eventSystem := evtMock.NewEventSystem()
	foreign1.askEvents = schedEvt.NewAskEvents(eventSystem)

	app, ask, err := creatApp2(childQ, map[string]resources.Quantity{"first": 5}, "ask-1", appQueueMapping)
	assert.NilError(t, err)
	ask.priority = 10

	releaseReceived := make(chan *rmevent.RMReleaseAllocationEvent, 1)
	app.rmEventHandler = &mockAppEventHandler{callback: func(ev interface{}) {
		if releaseEvent, ok := ev.(*rmevent.RMReleaseAllocationEvent); ok {
			releaseReceived <- releaseEvent
		}
	}}

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	preemptor := NewPreemptor(app, headRoom, 30*time.Second, ask, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, ok, "expected preemption of foreign victim to succeed")
	assert.Assert(t, result != nil)
	assert.Equal(t, result.NodeID, nodeID1)
	assert.Equal(t, result.Request.GetAllocationKey(), "ask-1")
	assert.Check(t, foreign1.IsPreempted(), "foreign-1 should be preempted")
	assert.Check(t, !foreign2.IsPreempted(), "foreign-2 in tail should be spared")
	assert.Assert(t, resources.IsZero(childQ.GetPreemptingResource()), "queue preempting resource should not be incremented for foreign victim")
	assert.Equal(t, len(eventSystem.Events), 0, "no scheduler event should be sent for foreign victim")

	releaseEvent := waitForRMReleaseEvent(t, releaseReceived)
	assert.Equal(t, len(releaseEvent.ReleasedAllocations), 1)
	assert.Equal(t, releaseEvent.ReleasedAllocations[0].AllocationKey, "foreign-1")
	assert.Equal(t, releaseEvent.ReleasedAllocations[0].TerminationType, si.TerminationType_PREEMPTED_BY_SCHEDULER)
}

func TestTryPreemption_NonPreemptableForeignAllocationSkipped(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 10})
	node2 := newNode(nodeID2, map[string]resources.Quantity{"first": 10})
	iterator := getNodeIteratorFn(node1, node2)
	rootQ, err := createRootQueue(map[string]string{"first": "20"})
	assert.NilError(t, err)
	childQ, err := createManagedQueueGuaranteed(rootQ, "child", false, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)

	// node1 only has a non-preemptable foreign allocation (e.g. YuniKorn control-plane pod)
	nonPreemptable := NewAllocationFromSI(&si.Allocation{
		AllocationKey:    "yk-control-plane",
		AllocationTags:   map[string]string{siCommon.Foreign: siCommon.AllocTypeNonPreemptable},
		ResourcePerAlloc: resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}).ToProto(),
		Priority:         0,
		NodeID:           nodeID1,
		PreemptionPolicy: &si.PreemptionPolicy{
			AllowPreemptSelf:  false,
			AllowPreemptOther: false,
		},
	})
	assert.Check(t, node1.TryAddAllocation(nonPreemptable))

	// node2 has a regular foreign allocation that opted out via annotation (soft preference)
	optedOutForeign := createForeignAllocation("foreign-opted-out", nodeID2, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}), 1, false, false, false)
	assert.Check(t, node2.TryAddAllocation(optedOutForeign))

	app, ask, err := creatApp2(childQ, map[string]resources.Quantity{"first": 5}, "ask-1", appQueueMapping)
	assert.NilError(t, err)
	ask.priority = 10

	releaseReceived := make(chan *rmevent.RMReleaseAllocationEvent, 1)
	app.rmEventHandler = &mockAppEventHandler{callback: func(ev any) {
		if releaseEvent, ok := ev.(*rmevent.RMReleaseAllocationEvent); ok {
			releaseReceived <- releaseEvent
		}
	}}

	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 20})
	preemptor := NewPreemptor(app, headRoom, 30*time.Second, ask, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, ok, "expected preemption to succeed using node2")
	assert.Assert(t, result != nil)
	assert.Equal(t, result.NodeID, nodeID2)
	assert.Check(t, !nonPreemptable.IsPreempted(), "non-preemptable foreign allocation must never be preempted")
	assert.Check(t, optedOutForeign.IsPreempted(), "opted-out regular foreign allocation on node2 should be preempted instead")

	releaseEvent := waitForRMReleaseEvent(t, releaseReceived)
	assert.Equal(t, len(releaseEvent.ReleasedAllocations), 1)
	assert.Equal(t, releaseEvent.ReleasedAllocations[0].AllocationKey, "foreign-opted-out")
}

func TestTryPreemption_ForeignVictimDoesNotFreeQueueHeadroom(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 10})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "10"})
	assert.NilError(t, err)
	childQ, err := createManagedQueueGuaranteed(rootQ, "child", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	foreign1 := createForeignAllocation("foreign-1", nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6}), 1, true, false, false)
	assert.Check(t, node.TryAddAllocation(foreign1))

	app, ask, err := creatApp2(childQ, map[string]resources.Quantity{"first": 5}, "ask-1", appQueueMapping)
	assert.NilError(t, err)
	ask.priority = 10

	// Queue headroom is 0 (blocked on queue quota), so preempting a foreign pod cannot help satisfy queue headroom
	headRoom := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 0})
	preemptor := NewPreemptor(app, headRoom, 30*time.Second, ask, iterator(), false)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, !ok, "preemption should fail when queue headroom is insufficient and only foreign victim is available")
	assert.Assert(t, result == nil)
	assert.Check(t, !foreign1.IsPreempted(), "foreign-1 should not be preempted")
	assertAllocationLog(t, ask, []string{common.PreemptionShortfall})
}

func TestTryPreemption_ForeignVictimWithOverGuaranteedQueue(t *testing.T) {
	tests := []struct {
		name                  string
		parentMax             string
		foreignSize           resources.Quantity
		expectForeignPreempt  bool
		expectAlloc1Preempted bool
		expectAlloc2Preempted bool
		expectedReleasedKeys  []string
	}{
		{
			name:                  "foreign pod equal to ask suffices when ask queue has headroom",
			parentMax:             "15",
			foreignSize:           5,
			expectForeignPreempt:  true,
			expectAlloc1Preempted: false,
			expectAlloc2Preempted: false,
			expectedReleasedKeys:  []string{"foreign-1"},
		},
		{
			name:                  "foreign pod plus free node capacity suffices when ask queue has headroom",
			parentMax:             "15",
			foreignSize:           3,
			expectForeignPreempt:  true,
			expectAlloc1Preempted: false,
			expectAlloc2Preempted: false,
			expectedReleasedKeys:  []string{"foreign-1"},
		},
		{
			name:                  "extra queue victim still selected when ask queue lacks headroom",
			parentMax:             "10",
			foreignSize:           5,
			expectForeignPreempt:  true,
			expectAlloc1Preempted: false,
			expectAlloc2Preempted: true,
			expectedReleasedKeys:  []string{"foreign-1", "alloc-2"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			appQueueMapping := NewAppQueueMapping()
			node := newNode(nodeID1, map[string]resources.Quantity{"first": 15})
			iterator := getNodeIteratorFn(node)
			rootQ, err := createRootQueue(map[string]string{"first": "15"})
			assert.NilError(t, err)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": tc.parentMax}, map[string]string{"first": "10"}, appQueueMapping)
			assert.NilError(t, err)
			victimQ, err := createManagedQueueGuaranteed(parentQ, "victim", false, map[string]string{"first": "15"}, map[string]string{"first": "5"}, appQueueMapping)
			assert.NilError(t, err)
			askQ, err := createManagedQueueGuaranteed(parentQ, "ask", false, map[string]string{"first": "10"}, map[string]string{"first": "5"}, appQueueMapping)
			assert.NilError(t, err)

			victimApp := newApplication(appID1, "default", victimQ.QueuePath)
			victimApp.SetQueue(victimQ)
			victimQ.AddApplication(victimApp)
			appQueueMapping.AddAppQueueMapping(victimApp.ApplicationID, victimQ)

			res5 := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5})
			ask1 := createAllocationAsk("alloc-1", appID1, true, false, 5, res5)
			ask1.createTime = testBaseTime
			assert.NilError(t, victimApp.AddAllocationAsk(ask1))
			alloc1 := createAllocation("alloc-1", appID1, nodeID1, true, false, 5, false, res5)
			alloc1.createTime = ask1.createTime
			assert.NilError(t, victimApp.AddAllocation(alloc1))
			assert.Check(t, node.TryAddAllocation(alloc1))
			assert.NilError(t, victimQ.TryIncAllocatedResource(res5))

			ask2 := createAllocationAsk("alloc-2", appID1, true, false, 5, res5)
			ask2.createTime = testBaseTime.Add(time.Hour)
			assert.NilError(t, victimApp.AddAllocationAsk(ask2))
			alloc2 := createAllocation("alloc-2", appID1, nodeID1, true, false, 5, false, res5)
			alloc2.createTime = ask2.createTime
			assert.NilError(t, victimApp.AddAllocation(alloc2))
			assert.Check(t, node.TryAddAllocation(alloc2))
			assert.NilError(t, victimQ.TryIncAllocatedResource(res5))

			foreign1 := createForeignAllocation("foreign-1", nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": tc.foreignSize}), 1, true, false, false)
			assert.Check(t, node.TryAddAllocation(foreign1))

			preemptorApp, ask, err := creatApp2(askQ, map[string]resources.Quantity{"first": 5}, "ask-1", appQueueMapping)
			assert.NilError(t, err)
			ask.priority = 10

			releaseReceived := make(chan *rmevent.RMReleaseAllocationEvent, 1)
			preemptorApp.rmEventHandler = &mockAppEventHandler{callback: func(ev any) {
				if releaseEvent, ok := ev.(*rmevent.RMReleaseAllocationEvent); ok {
					releaseReceived <- releaseEvent
				}
			}}

			headRoom := askQ.getHeadRoom()
			preemptor := NewPreemptor(preemptorApp, headRoom, 30*time.Second, ask, iterator(), true)

			result, ok := preemptor.TryPreemption()
			assert.Assert(t, ok, "expected preemption to succeed")
			assert.Assert(t, result != nil)
			assert.Equal(t, result.NodeID, nodeID1)
			assert.Equal(t, result.Request.GetAllocationKey(), "ask-1")
			assert.Equal(t, foreign1.IsPreempted(), tc.expectForeignPreempt, "unexpected foreign-1 preemption status")
			assert.Equal(t, alloc1.IsPreempted(), tc.expectAlloc1Preempted, "unexpected alloc-1 preemption status")
			assert.Equal(t, alloc2.IsPreempted(), tc.expectAlloc2Preempted, "unexpected alloc-2 preemption status")
			if !tc.expectAlloc1Preempted && !tc.expectAlloc2Preempted {
				assert.Assert(t, resources.IsZero(victimQ.GetPreemptingResource()), "victim queue preempting resource should remain zero")
			}

			releaseEvent := waitForRMReleaseEvent(t, releaseReceived)
			assert.Equal(t, len(releaseEvent.ReleasedAllocations), len(tc.expectedReleasedKeys))
			for i, key := range tc.expectedReleasedKeys {
				assert.Equal(t, releaseEvent.ReleasedAllocations[i].AllocationKey, key)
				assert.Equal(t, releaseEvent.ReleasedAllocations[i].TerminationType, si.TerminationType_PREEMPTED_BY_SCHEDULER)
			}
		})
	}
}

//nolint:funlen // Table-driven test cases co-located for preemption guaranteed floor scenarios.
func TestTryPreemption_VictimQueueGuaranteedFloorViolation(t *testing.T) {
	testCases := []struct {
		name                 string
		nodeResource         map[string]resources.Quantity
		rootMax              map[string]string
		parentMax            map[string]string
		parentGuaranteed     map[string]string
		child1Guaranteed     map[string]string
		child2Guaranteed     map[string]string
		victimResources      []map[string]resources.Quantity
		foreignVictims       []map[string]resources.Quantity
		askResource          map[string]resources.Quantity
		expectedCalcIndex    int
		expectedCalcVictims  []string
		expectedPreemptOk    bool
		expectedPreemptedKey string
	}{
		{
			name:                 "all candidate victims exceed preemptable quota",
			nodeResource:         map[string]resources.Quantity{"first": 14, "second": 2},
			rootMax:              map[string]string{"first": "14", "second": "2"},
			parentMax:            map[string]string{"first": "14", "second": "2"},
			parentGuaranteed:     nil,
			child1Guaranteed:     map[string]string{"first": "10"},
			child2Guaranteed:     map[string]string{"first": "4", "second": "2"},
			victimResources:      []map[string]resources.Quantity{{"first": 6}, {"first": 6}},
			askResource:          map[string]resources.Quantity{"first": 4},
			expectedCalcIndex:    -1,
			expectedCalcVictims:  nil,
			expectedPreemptOk:    false,
			expectedPreemptedKey: "",
		},
		{
			name:                 "oversized victims skipped in first pass to select smaller fitting victim",
			nodeResource:         map[string]resources.Quantity{"first": 14, "second": 2},
			rootMax:              map[string]string{"first": "14", "second": "2"},
			parentMax:            map[string]string{"first": "14", "second": "2"},
			parentGuaranteed:     nil,
			child1Guaranteed:     map[string]string{"first": "10"},
			child2Guaranteed:     map[string]string{"first": "4", "second": "2"},
			victimResources:      []map[string]resources.Quantity{{"first": 6}, {"first": 4}, {"first": 2, "second": 2}},
			askResource:          map[string]resources.Quantity{"first": 4},
			expectedCalcIndex:    0,
			expectedCalcVictims:  []string{"alloc-3"},
			expectedPreemptOk:    true,
			expectedPreemptedKey: "alloc-3",
		},
		{
			name:                 "second pass filters tail victim exceeding remaining preemptable quota",
			nodeResource:         map[string]resources.Quantity{"first": 14, "second": 2},
			rootMax:              map[string]string{"first": "14", "second": "2"},
			parentMax:            map[string]string{"first": "14", "second": "2"},
			parentGuaranteed:     nil,
			child1Guaranteed:     map[string]string{"first": "6"},
			child2Guaranteed:     map[string]string{"first": "8", "second": "2"},
			victimResources:      []map[string]resources.Quantity{{"first": 6}, {"first": 4}, {"first": 2, "second": 2}},
			askResource:          map[string]resources.Quantity{"first": 2, "second": 2},
			expectedCalcIndex:    0,
			expectedCalcVictims:  []string{"alloc-3", "alloc-2"},
			expectedPreemptOk:    true,
			expectedPreemptedKey: "alloc-3",
		},
		{
			name:                 "non-ask resource dimension protected from dropping below guaranteed floor",
			nodeResource:         map[string]resources.Quantity{"first": 12, "second": 12},
			rootMax:              map[string]string{"first": "20", "second": "20"},
			parentMax:            map[string]string{"first": "20", "second": "20"},
			parentGuaranteed:     nil,
			child1Guaranteed:     map[string]string{"first": "10", "second": "10"},
			child2Guaranteed:     map[string]string{"first": "10"},
			victimResources:      []map[string]resources.Quantity{{"first": 10, "second": 9}, {"first": 2, "second": 3}},
			askResource:          map[string]resources.Quantity{"first": 2},
			expectedCalcIndex:    -1,
			expectedCalcVictims:  nil,
			expectedPreemptOk:    false,
			expectedPreemptedKey: "",
		},
		{
			name:                 "under-guaranteed non-ask dimension does not block over-guaranteed ask dimension reclaim",
			nodeResource:         map[string]resources.Quantity{"first": 14, "second": 2},
			rootMax:              map[string]string{"first": "30", "second": "30"},
			parentMax:            map[string]string{"first": "30", "second": "30"},
			parentGuaranteed:     nil,
			child1Guaranteed:     map[string]string{"first": "10", "second": "20"},
			child2Guaranteed:     map[string]string{"first": "10"},
			victimResources:      []map[string]resources.Quantity{{"first": 10}, {"first": 4, "second": 2}},
			askResource:          map[string]resources.Quantity{"first": 4},
			expectedCalcIndex:    0,
			expectedCalcVictims:  []string{"alloc-2"},
			expectedPreemptOk:    true,
			expectedPreemptedKey: "alloc-2",
		},
		{
			name:                 "parent queue guaranteed floor violation rejected",
			nodeResource:         map[string]resources.Quantity{"first": 26},
			rootMax:              map[string]string{"first": "30"},
			parentMax:            map[string]string{"first": "30"},
			parentGuaranteed:     map[string]string{"first": "20"},
			child1Guaranteed:     nil,
			child2Guaranteed:     nil,
			victimResources:      []map[string]resources.Quantity{{"first": 18}, {"first": 8}},
			askResource:          map[string]resources.Quantity{"first": 4},
			expectedCalcIndex:    -1,
			expectedCalcVictims:  nil,
			expectedPreemptOk:    false,
			expectedPreemptedKey: "",
		},
		{
			name:                 "shared ancestor with guaranteed ask queue exempt from parent floor",
			nodeResource:         map[string]resources.Quantity{"first": 6},
			rootMax:              map[string]string{"first": "30"},
			parentMax:            map[string]string{"first": "30"},
			parentGuaranteed:     map[string]string{"first": "20"},
			child1Guaranteed:     nil,
			child2Guaranteed:     map[string]string{"first": "4"},
			victimResources:      []map[string]resources.Quantity{{"first": 6}},
			askResource:          map[string]resources.Quantity{"first": 4},
			expectedCalcIndex:    0,
			expectedCalcVictims:  []string{"alloc-1"},
			expectedPreemptOk:    true,
			expectedPreemptedKey: "alloc-1",
		},
		{
			name:                 "shared ancestor without guaranteed ask queue enforces parent floor",
			nodeResource:         map[string]resources.Quantity{"first": 6},
			rootMax:              map[string]string{"first": "30"},
			parentMax:            map[string]string{"first": "30"},
			parentGuaranteed:     map[string]string{"first": "20"},
			child1Guaranteed:     nil,
			child2Guaranteed:     nil,
			victimResources:      []map[string]resources.Quantity{{"first": 6}},
			askResource:          map[string]resources.Quantity{"first": 4},
			expectedCalcIndex:    -1,
			expectedCalcVictims:  nil,
			expectedPreemptOk:    false,
			expectedPreemptedKey: "",
		},
		{
			name:                 "unguaranteed resource type with positive usage reclaimed",
			nodeResource:         map[string]resources.Quantity{"first": 12, "third": 2},
			rootMax:              map[string]string{"first": "20", "third": "10"},
			parentMax:            map[string]string{"first": "20", "third": "10"},
			parentGuaranteed:     nil,
			child1Guaranteed:     map[string]string{"first": "10"},
			child2Guaranteed:     map[string]string{"first": "4"},
			victimResources:      []map[string]resources.Quantity{{"first": 12}, {"third": 2}},
			askResource:          map[string]resources.Quantity{"third": 2},
			expectedCalcIndex:    0,
			expectedCalcVictims:  []string{"alloc-2"},
			expectedPreemptOk:    true,
			expectedPreemptedKey: "alloc-2",
		},
		{
			name:                 "unguaranteed resource type ignores victim touching guaranteed floor",
			nodeResource:         map[string]resources.Quantity{"first": 16, "third": 1},
			rootMax:              map[string]string{"first": "20", "third": "10"},
			parentMax:            map[string]string{"first": "20", "third": "10"},
			parentGuaranteed:     nil,
			child1Guaranteed:     map[string]string{"first": "12"},
			child2Guaranteed:     map[string]string{"first": "4"},
			victimResources:      []map[string]resources.Quantity{{"first": 10}, {"first": 6, "third": 1}},
			askResource:          map[string]resources.Quantity{"third": 1},
			expectedCalcIndex:    -1,
			expectedCalcVictims:  nil,
			expectedPreemptOk:    false,
			expectedPreemptedKey: "",
		},
		{
			name:                 "insufficient head victims leave ask unmet and return nil",
			nodeResource:         map[string]resources.Quantity{"first": 12},
			rootMax:              map[string]string{"first": "20"},
			parentMax:            map[string]string{"first": "20"},
			parentGuaranteed:     nil,
			child1Guaranteed:     map[string]string{"first": "10"},
			child2Guaranteed:     map[string]string{"first": "4"},
			victimResources:      []map[string]resources.Quantity{{"first": 10}, {"first": 2}},
			askResource:          map[string]resources.Quantity{"first": 4},
			expectedCalcIndex:    -1,
			expectedCalcVictims:  nil,
			expectedPreemptOk:    false,
			expectedPreemptedKey: "",
		},
		{
			name:                 "foreign victim in tail preserved without queue headroom check",
			nodeResource:         map[string]resources.Quantity{"first": 5, "second": 5},
			rootMax:              map[string]string{"first": "20", "second": "20"},
			parentMax:            map[string]string{"first": "20", "second": "20"},
			parentGuaranteed:     nil,
			child1Guaranteed:     nil,
			child2Guaranteed:     map[string]string{"first": "5"},
			foreignVictims:       []map[string]resources.Quantity{{"first": 5}, {"second": 5}},
			askResource:          map[string]resources.Quantity{"first": 5},
			expectedCalcIndex:    0,
			expectedCalcVictims:  []string{"foreign-1", "foreign-2"},
			expectedPreemptOk:    true,
			expectedPreemptedKey: "foreign-1",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			appQueueMapping := NewAppQueueMapping()
			node1 := newNode(nodeID1, tc.nodeResource)
			iterator := getNodeIteratorFn(node1)
			rootQ, err := createRootQueue(tc.rootMax)
			assert.NilError(t, err)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, tc.parentMax, tc.parentGuaranteed, appQueueMapping)
			assert.NilError(t, err)
			childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, tc.parentMax, tc.child1Guaranteed, appQueueMapping)
			assert.NilError(t, err)
			childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, tc.parentMax, tc.child2Guaranteed, appQueueMapping)
			assert.NilError(t, err)

			app1 := newApplication(appID1, "default", "root.parent.child1")
			app1.SetQueue(childQ1)
			childQ1.AddApplication(app1)
			appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

			allocs := make([]*Allocation, 0, len(tc.victimResources))
			for i, resMap := range tc.victimResources {
				key := fmt.Sprintf("alloc-%d", i+1)
				res := resources.NewResourceFromMap(resMap)
				ask := newAllocationAsk(key, appID1, res)
				ask.createTime = time.Now().Add(-time.Duration(i+1) * time.Hour)
				assert.NilError(t, app1.AddAllocationAsk(ask))
				alloc := newAllocationWithKey(key, appID1, nodeID1, res)
				alloc.createTime = ask.createTime
				assert.NilError(t, app1.AddAllocation(alloc))
				assert.Check(t, node1.TryAddAllocation(alloc), "node1 alloc failed")
				assert.NilError(t, childQ1.TryIncAllocatedResource(res))
				allocs = append(allocs, alloc)
			}
			for i, resMap := range tc.foreignVictims {
				key := fmt.Sprintf("foreign-%d", i+1)
				res := resources.NewResourceFromMap(resMap)
				foreign := createForeignAllocation(key, nodeID1, res, int32(-i-1), true, false, false)
				foreign.createTime = time.Now().Add(-time.Duration(i+1) * time.Hour)
				assert.Check(t, node1.TryAddAllocation(foreign), "node1 foreign alloc failed")
				allocs = append(allocs, foreign)
			}

			app2, preemptorAsk, err := creatApp2(childQ2, tc.askResource, "preemptor", appQueueMapping)
			assert.NilError(t, err)
			headRoom := childQ2.getHeadRoom()

			calcPreemptor := NewPreemptor(app2, headRoom, 30*time.Second, preemptorAsk, iterator(), false)
			calcPreemptor.initWorkingState()
			calcIndex, calcVictims := calcPreemptor.calculateVictimsByNode(node1.GetAvailableResource(), allocs)
			assert.Equal(t, tc.expectedCalcIndex, calcIndex)
			assert.Equal(t, len(tc.expectedCalcVictims), len(calcVictims))
			for i, expectedKey := range tc.expectedCalcVictims {
				assert.Equal(t, expectedKey, calcVictims[i].GetAllocationKey())
			}

			preemptor := NewPreemptor(app2, headRoom, 30*time.Second, preemptorAsk, iterator(), false)
			result, ok := preemptor.TryPreemption()
			assert.Equal(t, tc.expectedPreemptOk, ok)
			assert.Equal(t, tc.expectedPreemptOk, result != nil)
			for _, alloc := range allocs {
				assert.Equal(t, alloc.GetAllocationKey() == tc.expectedPreemptedKey, alloc.IsPreempted())
			}
		})
	}
}

func TestTryPreemption_AskQueueAlreadyAboveGuaranteed(t *testing.T) {
	appQueueMapping := NewAppQueueMapping()
	node := newNode(nodeID1, map[string]resources.Quantity{"first": 15})
	iterator := getNodeIteratorFn(node)
	rootQ, err := createRootQueue(map[string]string{"first": "20"})
	assert.NilError(t, err)
	parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "20"}, map[string]string{"first": "10"}, appQueueMapping)
	assert.NilError(t, err)
	victimQ, err := createManagedQueueGuaranteed(parentQ, "victim", false, map[string]string{"first": "15"}, nil, appQueueMapping)
	assert.NilError(t, err)
	askQ, err := createManagedQueueGuaranteed(parentQ, "ask", false, map[string]string{"first": "15"}, map[string]string{"first": "5"}, appQueueMapping)
	assert.NilError(t, err)

	victimApp := newApplication(appID1, "default", victimQ.QueuePath)
	victimApp.SetQueue(victimQ)
	victimQ.AddApplication(victimApp)
	appQueueMapping.AddAppQueueMapping(victimApp.ApplicationID, victimQ)

	res4 := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 4})
	victimAsk := createAllocationAsk("victim-1", appID1, true, false, 5, res4)
	assert.NilError(t, victimApp.AddAllocationAsk(victimAsk))
	victimAlloc := createAllocation("victim-1", appID1, nodeID1, true, false, 5, false, res4)
	assert.NilError(t, victimApp.AddAllocation(victimAlloc))
	assert.Check(t, node.TryAddAllocation(victimAlloc))
	assert.NilError(t, victimQ.TryIncAllocatedResource(res4))

	preemptorApp := newApplication(appID2, "default", askQ.QueuePath)
	preemptorApp.SetQueue(askQ)
	askQ.AddApplication(preemptorApp)
	appQueueMapping.AddAppQueueMapping(preemptorApp.ApplicationID, askQ)

	// Existing allocation of 6 already puts askQ above its guaranteed capacity of 5
	res6 := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 6})
	existingAsk := createAllocationAsk("existing-1", appID2, true, false, 20, res6)
	assert.NilError(t, preemptorApp.AddAllocationAsk(existingAsk))
	existingAlloc := createAllocation("existing-1", appID2, nodeID1, true, false, 20, false, res6)
	assert.NilError(t, preemptorApp.AddAllocation(existingAlloc))
	assert.Check(t, node.TryAddAllocation(existingAlloc))
	assert.NilError(t, askQ.TryIncAllocatedResource(res6))

	foreign1 := createForeignAllocation("foreign-1", nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5}), 1, true, false, false)
	assert.Check(t, node.TryAddAllocation(foreign1))

	res5 := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5})
	ask := createAllocationAsk("ask-1", appID2, true, false, 10, res5)
	assert.NilError(t, preemptorApp.AddAllocationAsk(ask))
	askQ.incPendingResource(res5)

	headRoom := askQ.getHeadRoom()
	preemptor := NewPreemptor(preemptorApp, headRoom, 30*time.Second, ask, iterator(), true)

	result, ok := preemptor.TryPreemption()
	assert.Assert(t, !ok, "preemption should not trigger when ask queue is already above guaranteed capacity")
	assert.Assert(t, result == nil)
	assert.Check(t, !foreign1.IsPreempted(), "foreign-1 should not be preempted")
	assert.Check(t, !victimAlloc.IsPreempted(), "victim-1 should not be preempted")
	assert.Check(t, !existingAlloc.IsPreempted(), "existing-1 should not be preempted")
	assertAllocationLog(t, ask, []string{common.PreemptionDoesNotGuarantee})
}

func TestTryPreemption_VictimQueueGuaranteedFloorViolation_AdditionalVictims(t *testing.T) {
	testCases := []struct {
		name                 string
		victimResources      []map[string]resources.Quantity
		expectedPreemptOk    bool
		expectedPreemptedKey string
	}{
		{
			name: "all candidate victims exceed preemptable quota",
			victimResources: []map[string]resources.Quantity{
				{"first": 6},
				{"first": 6},
			},
			expectedPreemptOk:    false,
			expectedPreemptedKey: "",
		},
		{
			name: "oversized victims skipped to select smaller fitting victim",
			victimResources: []map[string]resources.Quantity{
				{"first": 6},
				{"first": 4},
				{"first": 2},
			},
			expectedPreemptOk:    true,
			expectedPreemptedKey: "alloc-3",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			appQueueMapping := NewAppQueueMapping()
			// node1 has 20 physical capacity (8 free after child1 uses 12), so node1 physically fits the 4-unit ask
			// without node victims; preemption is triggered by parent queue headroom (Max = 14, used = 12, headroom = 2 < 4).
			node1 := newNode(nodeID1, map[string]resources.Quantity{"first": 20})
			iterator := getNodeIteratorFn(node1)
			rootQ, err := createRootQueue(map[string]string{"first": "20"})
			assert.NilError(t, err)
			parentQ, err := createManagedQueueGuaranteed(rootQ, "parent", true, map[string]string{"first": "14"}, nil, appQueueMapping)
			assert.NilError(t, err)
			// child1 Guaranteed = 10, child2 Guaranteed = 4 (10 + 4 = 14 == parent Max)
			childQ1, err := createManagedQueueGuaranteed(parentQ, "child1", false, map[string]string{"first": "14"}, map[string]string{"first": "10"}, appQueueMapping)
			assert.NilError(t, err)
			childQ2, err := createManagedQueueGuaranteed(parentQ, "child2", false, map[string]string{"first": "14"}, map[string]string{"first": "4"}, appQueueMapping)
			assert.NilError(t, err)

			app1 := newApplication(appID1, "default", "root.parent.child1")
			app1.SetQueue(childQ1)
			childQ1.AddApplication(app1)
			appQueueMapping.AddAppQueueMapping(app1.ApplicationID, childQ1)

			allocs := make([]*Allocation, 0, len(tc.victimResources))
			for i, resMap := range tc.victimResources {
				key := fmt.Sprintf("alloc-%d", i+1)
				res := resources.NewResourceFromMap(resMap)
				ask := newAllocationAsk(key, appID1, res)
				ask.createTime = time.Now().Add(-time.Duration(i+1) * time.Hour)
				assert.NilError(t, app1.AddAllocationAsk(ask))
				alloc := newAllocationWithKey(key, appID1, nodeID1, res)
				alloc.createTime = ask.createTime
				assert.NilError(t, app1.AddAllocation(alloc))
				assert.Check(t, node1.TryAddAllocation(alloc), "node1 alloc failed")
				assert.NilError(t, childQ1.TryIncAllocatedResource(res))
				allocs = append(allocs, alloc)
			}

			app2, preemptorAsk, err := creatApp2(childQ2, map[string]resources.Quantity{"first": 4}, "preemptor", appQueueMapping)
			assert.NilError(t, err)
			headRoom := childQ2.getHeadRoom()

			preemptor := NewPreemptor(app2, headRoom, 30*time.Second, preemptorAsk, iterator(), false)
			result, ok := preemptor.TryPreemption()
			assert.Equal(t, tc.expectedPreemptOk, ok)
			assert.Equal(t, tc.expectedPreemptOk, result != nil)
			for _, alloc := range allocs {
				assert.Equal(t, alloc.GetAllocationKey() == tc.expectedPreemptedKey, alloc.IsPreempted())
			}
		})
	}
}
