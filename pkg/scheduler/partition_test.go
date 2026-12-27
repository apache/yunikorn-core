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

package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gotest.tools/v3/assert"

	"github.com/apache/yunikorn-core/pkg/common"
	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/common/resources"
	"github.com/apache/yunikorn-core/pkg/common/security"
	"github.com/apache/yunikorn-core/pkg/events"
	"github.com/apache/yunikorn-core/pkg/metrics"
	"github.com/apache/yunikorn-core/pkg/mock"
	"github.com/apache/yunikorn-core/pkg/plugins"
	"github.com/apache/yunikorn-core/pkg/rmproxy"
	"github.com/apache/yunikorn-core/pkg/rmproxy/rmevent"
	"github.com/apache/yunikorn-core/pkg/scheduler/objects"
	"github.com/apache/yunikorn-core/pkg/scheduler/policies"
	"github.com/apache/yunikorn-core/pkg/scheduler/ugm"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

func setupUGM() {
	userManager := ugm.GetUserManager()
	userManager.ClearUserTrackers()
	userManager.ClearGroupTrackers()
	userManager.ClearConfigLimits()
}

func setupNode(t *testing.T, nodeID string, partition *PartitionContext, nodeRes *resources.Resource) *objects.Node {
	err := partition.AddNode(newNodeMaxResource(nodeID, nodeRes))
	assert.NilError(t, err, "test "+nodeID+" add failed unexpected")
	node := partition.GetNode(nodeID)
	if node == nil {
		t.Fatal("new node was not found on the partition")
	}
	return node
}

func TestNewPartition(t *testing.T) {
	conf := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:   "test",
				Parent: true,
			},
		},
	}

	confWithRoot := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues:    nil,
				Limits: []configs.Limit{
					{
						Limit: "root queue limit",
						Users: []string{
							"user1",
						},
						Groups: []string{
							"group1",
						},
						MaxResources: map[string]string{
							"memory": "10",
							"vcores": "10",
						},
						MaxApplications: 2,
					},
				},
			},
		},
	}
	testResolver := confWithRoot
	testResolver.UserGroupResolver.Type = "test"
	tests := []struct {
		name     string
		config   configs.PartitionConfig
		rmID     string
		cc       *ClusterContext
		resolver string
		wantErr  bool
	}{
		{"nil", configs.PartitionConfig{}, "", nil, "", true},
		{"named no RM", configs.PartitionConfig{Name: "test"}, "", nil, "", true},
		{"no queue", configs.PartitionConfig{Name: "test"}, "test", &ClusterContext{}, "", true},
		{"no root", conf, "test", &ClusterContext{}, "", true},
		{"OK default resolver", confWithRoot, "test", &ClusterContext{}, "", false},
		{"OK test resolver", testResolver, "test", &ClusterContext{}, "test", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			partition, err := newPartitionContext(tt.config, tt.rmID, tt.cc, false)
			if tt.wantErr {
				assert.Assert(t, err != nil, "expected error got nil")
				assert.Assert(t, partition == nil, "expected nil partition")
				return
			}
			assert.NilError(t, err, "partition create should not have failed with error")
			defer partition.userGroupCache.Stop()
			assert.Equal(t, partition.root.QueuePath, "root", "partition root queue not set as expected")
			assert.Equal(t, partition.GetUserGroupResolverType(), tt.resolver, "expected resolver type not set based on config")
		})
	}
}

func TestNewWithPlacement(t *testing.T) {
	confWith := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues:    nil,
			},
		},
		PlacementRules: []configs.PlacementRule{
			{
				Name:   "provided",
				Create: true,
			},
		},
		Limits:         nil,
		NodeSortPolicy: configs.NodeSortingPolicy{},
	}
	partition, err := newPartitionContext(confWith, rmID, nil, false)
	assert.NilError(t, err, "test partition create failed with error")
	defer partition.userGroupCache.Stop()

	// add a rule and check if it is updated
	confWith = configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues:    nil,
			},
		},
		PlacementRules: []configs.PlacementRule{
			{
				Name:   "provided",
				Create: false,
			},
			{
				Name:   "user",
				Create: true,
			},
		},
	}
	err = partition.updatePartitionDetails(confWith)
	assert.NilError(t, err, "update partition failed unexpected with error")

	// update to turn off placement manager
	conf := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues:    nil,
			},
		},
	}
	err = partition.updatePartitionDetails(conf)
	assert.NilError(t, err, "update partition failed unexpected with error")

	// set the old config back this should turn on the placement again
	err = partition.updatePartitionDetails(confWith)
	assert.NilError(t, err, "update partition failed unexpected with error")
}

func TestAddNode(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "test partition create failed with error")
	defer partition.userGroupCache.Stop()
	err = partition.AddNode(nil)
	if err == nil {
		t.Fatal("nil node add did not return error")
	}
	assert.Equal(t, 0, partition.nodes.GetNodeCount(), "nil node should not be added")
	node := newNodeMaxResource("test1", resources.NewResource())
	// stop the partition node should be rejected
	partition.markPartitionForRemoval()
	assert.Assert(t, partition.isDraining(), "partition should have been marked as draining")
	err = partition.AddNode(node)
	if err == nil {
		t.Error("test node add to draining partition should have failed")
	}
	assert.Equal(t, partition.nodes.GetNodeCount(), 0, "node list not correct")

	// reset the state (hard no checks)
	partition.stateMachine.SetState(objects.Active.String())
	err = partition.AddNode(node)
	assert.NilError(t, err, "test node add failed unexpected")
	assert.Equal(t, partition.nodes.GetNodeCount(), 1, "node list not correct")
	// add the same node nothing changes
	err = partition.AddNode(node)
	if err == nil {
		t.Fatal("add same test node worked unexpected")
	}
	assert.Equal(t, partition.nodes.GetNodeCount(), 1, "node list not correct")
	err = partition.AddNode(newNodeMaxResource("test2", resources.NewResource()))
	assert.NilError(t, err, "test node2 add failed unexpected")
	assert.Equal(t, partition.nodes.GetNodeCount(), 2, "node list not correct")
}

func TestRemoveNode(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "test partition create failed with error")
	defer partition.userGroupCache.Stop()
	err = partition.AddNode(newNodeMaxResource("test", resources.NewResource()))
	assert.NilError(t, err, "test node add failed unexpected")
	assert.Equal(t, 1, partition.nodes.GetNodeCount(), "node list not correct")

	// remove non-existing node
	_, _ = partition.removeNode("")
	assert.Equal(t, 1, partition.nodes.GetNodeCount(), "nil node should not remove anything")
	_, _ = partition.removeNode("does not exist")
	assert.Equal(t, 1, partition.nodes.GetNodeCount(), "non existing node was removed")

	_, _ = partition.removeNode("test")
	assert.Equal(t, 0, partition.nodes.GetNodeCount(), "node was not removed")
}

func TestRemoveNodeWithAllocations(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()

	// add a new app
	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")

	// add a node with allocations: must have the correct app added already
	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000000})
	node := newNodeMaxResource(nodeID1, nodeRes)
	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000})
	alloc := newAllocation("alloc-1", appID1, nodeID1, appRes)
	allocAllocationKey := alloc.GetAllocationKey()
	err = partition.AddNode(node)
	assert.NilError(t, err, "add node to partition should not have failed")
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)
	// get what was allocated
	allocated := node.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly")
	assertLimits(t, getTestUserGroup(), appRes)

	// add broken allocations
	alloc = newAllocation("alloc-na", "not-an-app", nodeID1, appRes)
	node.AddAllocation(alloc)
	alloc = newAllocation("alloc-2", appID1, nodeID1, appRes)
	node.AddAllocation(alloc)
	assertLimits(t, getTestUserGroup(), appRes)

	// remove the node this cannot fail
	released, confirmed := partition.removeNode(nodeID1)
	assert.Equal(t, 0, partition.GetTotalNodeCount(), "node list was not updated, node was not removed")
	assert.Assert(t, partition.GetTotalPartitionResource().IsEmpty(), "partition should have 'empty' resource object (pruned)")
	assert.Equal(t, 1, len(released), "node did not release correct allocation")
	assert.Equal(t, 0, len(confirmed), "node did not confirm correct allocation")
	assert.Equal(t, released[0].GetAllocationKey(), allocAllocationKey, "allocationKey returned by release not the same as on allocation")
	assert.Assert(t, app.GetAllocationAsk(allocAllocationKey) != nil, "ask should be kept to unwind an allocation in progress")
	// zero resource should be pruned
	assertLimits(t, getTestUserGroup(), nil)

	assert.NilError(t, err, "the event should have been processed")

	// add the node back with the allocation of the pod that survived the node removal
	node = newNodeMaxResource(nodeID1, nodeRes)
	err = partition.AddNode(node)
	assert.NilError(t, err, "add node to partition should not have failed")
	_, allocCreated, err = partition.UpdateAllocation(newAllocation(allocAllocationKey, appID1, nodeID1, appRes))
	assert.NilError(t, err)
	assert.Check(t, allocCreated, "allocation was not added back")
	assert.Assert(t, node.GetAllocation(allocAllocationKey) != nil, "allocation was not added back to the node")
	assertLimits(t, getTestUserGroup(), appRes)
}

// test with the node removed after tryNode() placed the ask but before allocate() confirmed it
func TestRemoveNodeWithAllocationInProgress(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()

	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition shouldn't have failed")
	setupNode(t, nodeID1, partition, resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10000}))
	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000})
	err = app.AddAllocationAsk(newAllocationAsk(allocKey, appID1, appRes))
	assert.NilError(t, err, "ask should have been added to the app")

	// go directly to the root queue, the partition would confirm the allocation before the node is removed
	result := partition.root.TryAllocate(partition.GetNodeIterator, partition.GetFullNodeIterator, partition.GetNode, partition.IsPreemptionEnabled())
	assert.Assert(t, result != nil && result.Request != nil, "ask wasn't placed on the node")
	assert.Assert(t, resources.IsZero(app.GetPendingResource()), "placed ask should not be pending")

	// the allocation never reached shim, allocate() must put the ask back to pending to reschedule it
	partition.removeNode(nodeID1)
	assert.Assert(t, partition.allocate(result) == nil, "allocation on a removed node shouldn't be confirmed")
	assert.Assert(t, resources.Equals(app.GetPendingResource(), appRes), "ask wasn't put back to pending")
}

// test with a replacement of a placeholder: placeholder and real on the same node that gets removed
func TestRemoveNodeWithPlaceholders(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()

	// add a new app
	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")

	// add a node with allocation: must have the correct app added already
	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node1 := newNodeMaxResource(nodeID1, nodeRes)
	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	ph := newAllocationTG("placeholder", appID1, nodeID1, taskGroup, appRes, true)
	err = partition.AddNode(node1)
	assert.NilError(t, err, "add node1 to partition should not have failed")
	_, allocCreated, err := partition.UpdateAllocation(ph)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)
	// get what was allocated
	allocated := node1.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly to node1 expected 1 got: %v", allocated)
	assert.Assert(t, resources.Equals(node1.GetAllocatedResource(), appRes), "allocation not added correctly to node1")
	assertLimits(t, getTestUserGroup(), appRes)
	assert.Equal(t, 1, partition.getPhAllocationCount(), "number of active placeholders")

	// fake an ask that is used
	ask := newAllocationAskAll(allocKey, appID1, taskGroup, appRes, 1, false, nil)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "ask should be added to app")
	_, err = app.AllocateAsk(allocKey)
	assert.NilError(t, err, "ask should have been updated without error")
	assert.Assert(t, resources.IsZero(app.GetPendingResource()), "app should not have pending resources")
	assertLimits(t, getTestUserGroup(), appRes)

	// add real allocation that is replacing the placeholder
	alloc := newAllocationAll(allocKey, appID1, nodeID1, taskGroup, appRes, 1, false)
	alloc.SetRelease(ph)
	// double link as if the replacement is ongoing
	ph.SetRelease(alloc)

	allocs := app.GetAllAllocations()
	assert.Equal(t, len(allocs), 1, "expected one allocation for the app (placeholder)")
	assertLimits(t, getTestUserGroup(), appRes)

	// remove the node that has both placeholder and real allocation
	released, confirmed := partition.removeNode(nodeID1)
	assert.Equal(t, 0, partition.GetTotalNodeCount(), "node list was not updated, node was not removed")
	assert.Assert(t, partition.GetTotalPartitionResource().IsEmpty(), "partition should have 'empty' resource object (pruned)")
	assert.Equal(t, 1, len(released), "node removal did not release correct allocation")
	assert.Equal(t, 0, len(confirmed), "node removal should not have confirmed allocation")
	assert.Equal(t, ph.GetAllocationKey(), released[0].GetAllocationKey(), "allocationKey returned by release not the same as the placeholder")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "number of active placeholders")
	allocs = app.GetAllAllocations()
	assert.Equal(t, 0, len(allocs), "expected no allocations for the app")
	assert.Assert(t, resources.Equals(app.GetPendingResource(), appRes), "app should have updated pending resources")
	// check the interim state of the placeholder involved
	assert.Check(t, !ph.HasRelease(), "placeholder should not have release linked anymore")
	// zero resource should be pruned
	assertLimits(t, getTestUserGroup(), nil)
}

func TestCalculateNodesResourceUsage(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	oldCapacity := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 100})
	node := newNodeMaxResource(nodeID1, oldCapacity)
	err = partition.AddNode(node)
	assert.NilError(t, err)

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 50})
	alloc := newAllocation("key", "appID", nodeID1, res)
	node.AddAllocation(alloc)
	usageMap := partition.calculateNodesResourceUsage()
	assert.Equal(t, node.GetAvailableResource().Resources["first"], resources.Quantity(50))
	assert.Equal(t, usageMap["first"][4], 1)

	res = resources.NewResourceFromMap(map[string]resources.Quantity{"first": 50})
	alloc = newAllocation("key", "appID", nodeID1, res)
	node.AddAllocation(alloc)
	usageMap = partition.calculateNodesResourceUsage()
	assert.Equal(t, node.GetAvailableResource().Resources["first"], resources.Quantity(0))
	assert.Equal(t, usageMap["first"][9], 1)

	newCapacity := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 80})
	node.SetCapacity(newCapacity)
	usageMap = partition.calculateNodesResourceUsage()
	assert.Assert(t, node.GetAvailableResource().HasNegativeValue())
	assert.Equal(t, usageMap["first"][9], 1)
}

// test basic placeholder preemption
// setup:
// queue quota max size: 16GB / 16cpu
// nodes: 2 * 8GB / 8 cpu
// create an application with allocation: 4 GB / 4 cpu
// create a gang application requesting: 7 * 2GB / 2cpu
// create a daemon set pod for one of the nodes asking for 2GB / 2 cpu
//
// ensure placeholder has been preempted and released resources has been given to the request asked for
// ensure preempted placeholder has been accounted under timed out in gang app placeholder data
//
//nolint:funlen
func TestPlaceholderDataWithPlaceholderPreemption(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()

	// add a new app1
	app1, _ := newApplicationWithHandler(appID1, "default", defQueue)
	err = partition.AddApplication(app1)
	assert.NilError(t, err, "add application to partition should not have failed")

	// add a node with allocation: must have the correct app1 added already
	resMap := map[string]string{"mem": "2M", "vcore": "2"}
	res, err := resources.NewResourceFromConf(resMap)
	assert.NilError(t, err, "Unexpected error when creating resource from map")
	appRes := res.Clone()
	phRes := res.Clone()
	newRes := res.Clone()
	appRes.MultiplyTo(2)
	newRes.MultiplyTo(4)
	phRes.MultiplyTo(7)

	alloc := newAllocationAll("ask-1", appID1, nodeID1, taskGroup, appRes, 1, false)

	node1 := newNodeMaxResource(nodeID1, newRes)
	err = partition.AddNode(node1)
	assert.NilError(t, err, "add node1 to partition should not have failed")
	assert.Equal(t, 1, partition.nodes.GetNodeCount(), "node list not correct")
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)

	// get what was allocated
	allocated := node1.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly to node1")
	assert.Assert(t, resources.Equals(node1.GetAllocatedResource(), appRes), "allocation not added correctly to node1")

	node2 := newNodeMaxResource(nodeID2, newRes)
	err = partition.AddNode(node2)
	assert.NilError(t, err, "test node add failed unexpected")
	assert.Equal(t, 2, partition.nodes.GetNodeCount(), "node list not correct")
	assert.Assert(t, resources.Equals(partition.GetQueue(defQueue).GetAllocatedResource(), appRes), "Queue allocated resource is not correct")

	// add the app1 with 6 placeholder request
	gangApp := newApplicationTGTagsWithPhTimeout(appID2, "default", defQueue, phRes, nil, 0)
	err = partition.AddApplication(gangApp)
	assert.NilError(t, err, "app1-1 should have been added to the partition")

	var lastPh string
	for i := 1; i <= 6; i++ {
		// add an ask for a placeholder and allocate
		lastPh = phID + strconv.Itoa(i)
		// age is compared at hour granularity: make the last placeholder the youngest
		var tags map[string]string
		if i < 6 {
			tags = map[string]string{siCommon.CreationTime: strconv.FormatInt(time.Now().Add(-time.Hour).Unix(), 10)}
		}
		ask := newAllocationAskAll(lastPh, appID2, taskGroup, res, 1, true, tags)
		err = gangApp.AddAllocationAsk(ask)
		assert.NilError(t, err, "failed to add placeholder ask %s to app1", lastPh)
		// try to allocate a placeholder via normal allocate
		result := partition.tryAllocate()
		assert.Assert(t, result != nil && result.Request != nil, "expected placeholder to be allocated")
	}
	assert.Equal(t, 7, partition.GetTotalAllocationCount(), "placeholder allocation should be counted as normal allocations on the partition")
	assert.Equal(t, 6, partition.getPhAllocationCount(), "placeholder allocations should be counted as placeholders on the partition")

	assertPlaceholderData(t, gangApp, 6, 0, 0)
	partition.removeApplication(appID1)
	assert.Equal(t, 6, partition.GetTotalAllocationCount(), "remove app did not remove allocation from count")
	assert.Equal(t, 6, partition.getPhAllocationCount(), "placeholder allocations changed unexpectedly")

	// add a new app1
	app2, testHandler2 := newApplicationWithHandler(appID3, "default", defQueue)
	err = partition.AddApplication(app2)
	assert.NilError(t, err, "add application to partition should not have failed")

	// required node set on ask
	ask2 := newAllocationAsk(allocKey2, appID3, res)
	ask2.SetRequiredNode(nodeID2)
	err = app2.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-2 to app1-1")

	// since node-2 available resource is less than needed, reserve the node
	result := partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation attempt should not have returned an allocation")
	}
	// check if updated (must be after allocate call)
	assert.Equal(t, 1, len(app2.GetReservations()), "app reservation should have been updated")
	assert.Equal(t, app2.NodeReservedForAsk(allocKey2), nodeID2, "ask should have been reserved")

	// try through reserved scheduling cycle this should trigger preemption
	result = partition.tryReservedAllocate()
	if result != nil {
		t.Fatal("reserved allocation attempt should not have returned an allocation")
	}

	// check if there is a release event for the expected allocation
	var found bool
	var releasedAllocationKey string
	for _, event := range testHandler2.GetEvents() {
		if allocRelease, ok := event.(*rmevent.RMReleaseAllocationEvent); ok {
			found = allocRelease.ReleasedAllocations[0].AllocationKey == lastPh
			releasedAllocationKey = allocRelease.ReleasedAllocations[0].AllocationKey
			break
		}
	}
	assert.Assert(t, found, "release allocation event not found in list")
	// release allocation: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   partition.Name,
		ApplicationID:   appID2,
		AllocationKey:   releasedAllocationKey,
		TerminationType: si.TerminationType_PREEMPTED_BY_SCHEDULER,
	}
	releases, confirmed := partition.removeAllocation(release)
	assert.Equal(t, 0, len(releases), "not expecting any released allocations")
	assert.Assert(t, confirmed == nil, "not expecting any confirmed allocations")
	assert.Equal(t, 5, partition.GetTotalAllocationCount(), "preempted placeholder should be removed from allocations")
	assert.Equal(t, 5, partition.getPhAllocationCount(), "preempted placeholder should be removed")
	assertPlaceholderData(t, gangApp, 6, 1, 0)
}

// test node removal effect on placeholder data
// setup:
// queue quota max size: 16GB / 16cpu
// nodes: 2 * 8GB / 8 cpu
// create an application with allocation: 4 GB / 4 cpu
// create a gang application requesting: 7 * 2GB / 2cpu
// Remove the node where placeholders are running
//
// ensure removed placeholders has been accounted under timed out in gang app placeholder data
func TestPlaceholderDataWithNodeRemoval(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()

	// add a new app1
	app1, _ := newApplicationWithHandler(appID1, "default", defQueue)
	err = partition.AddApplication(app1)
	assert.NilError(t, err, "add application to partition should not have failed")

	resMap := map[string]string{"mem": "2M", "vcore": "2"}
	res, err := resources.NewResourceFromConf(resMap)
	assert.NilError(t, err, "Unexpected error when creating resource from map")
	appRes := res.Clone()
	phRes := res.Clone()
	newRes := res.Clone()
	appRes.MultiplyTo(2)
	newRes.MultiplyTo(4)
	phRes.MultiplyTo(7)

	// add a node with allocation: must have the correct app1 added already
	alloc := newAllocationAll("ask-1", appID1, nodeID1, taskGroup, appRes, 1, false)
	node1 := newNodeMaxResource(nodeID1, newRes)
	err = partition.AddNode(node1)
	assert.NilError(t, err, "add node1 to partition should not have failed")
	assert.Equal(t, 1, partition.nodes.GetNodeCount(), "node list not correct")
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)

	// get what was allocated
	allocated := node1.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly to node1")
	assert.Assert(t, resources.Equals(node1.GetAllocatedResource(), appRes), "allocation not added correctly to node1")

	node2 := newNodeMaxResource(nodeID2, newRes)
	err = partition.AddNode(node2)
	assert.NilError(t, err, "test node add failed unexpected")
	assert.Equal(t, 2, partition.nodes.GetNodeCount(), "node list not correct")
	assert.Assert(t, resources.Equals(partition.GetQueue(defQueue).GetAllocatedResource(), appRes), "Queue allocated resource is not correct")

	// add the app1 with 6 placeholder request
	gangApp := newApplicationTGTagsWithPhTimeout(appID2, "default", defQueue, phRes, nil, 0)
	err = partition.AddApplication(gangApp)
	assert.NilError(t, err, "app1-1 should have been added to the partition")

	for i := 1; i <= 6; i++ {
		// add an ask for a placeholder and allocate
		ask := newAllocationAskTG(phID+strconv.Itoa(i), appID2, taskGroup, res, true)
		err = gangApp.AddAllocationAsk(ask)
		assert.NilError(t, err, "failed to add placeholder ask ph-1 to app1")
		// try to allocate a placeholder via normal allocate
		result := partition.tryAllocate()
		if result == nil || result.Request == nil {
			t.Fatal("expected placeholder to be allocated")
		}
	}

	// add an ask for a last placeholder and allocate
	lastPh := phID + strconv.Itoa(7)
	ask := newAllocationAskTG(lastPh, appID2, taskGroup, res, true)
	err = gangApp.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app1")

	// try to allocate a last placeholder via normal allocate
	partition.tryAllocate()

	assertPlaceholderData(t, gangApp, 7, 0, 0)

	// Remove node
	partition.removeNode(nodeID2)
	assertPlaceholderData(t, gangApp, 7, 4, 0)
}

// Test removal of placeholder has been accounted as timed out in app placeholder data
// setup:
// queue quota max size: 16GB / 16cpu
// nodes: 2 * 8GB / 8 cpu
// create an application with allocation: 4 GB / 4 cpu
// create a gang application requesting: 7 * 2GB / 2cpu
// Remove the node where placeholders are running
//
// ensure removed placeholders has been accounted under timed out in gang app placeholder data
func TestPlaceholderDataWithRemoval(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()

	// add a new app1
	app1, _ := newApplicationWithHandler(appID1, "default", defQueue)
	err = partition.AddApplication(app1)
	assert.NilError(t, err, "add application to partition should not have failed")

	resMap := map[string]string{"mem": "2M", "vcore": "2"}
	res, err := resources.NewResourceFromConf(resMap)
	assert.NilError(t, err, "Unexpected error when creating resource from map")
	appRes := res.Clone()
	phRes := res.Clone()
	newRes := res.Clone()
	appRes.MultiplyTo(2)
	newRes.MultiplyTo(4)
	phRes.MultiplyTo(7)

	// add a node with allocation: must have the correct app1 added already
	alloc := newAllocationAll("ask-1", appID1, nodeID1, taskGroup, appRes, 1, false)

	node1 := newNodeMaxResource(nodeID1, newRes)
	err = partition.AddNode(node1)
	assert.NilError(t, err, "add node1 to partition should not have failed")
	assert.Equal(t, 1, partition.nodes.GetNodeCount(), "node list not correct")
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)

	// get what was allocated
	allocated := node1.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly to node1")
	assert.Assert(t, resources.Equals(node1.GetAllocatedResource(), appRes), "allocation not added correctly to node1")

	node2 := newNodeMaxResource(nodeID2, newRes)
	err = partition.AddNode(node2)
	assert.NilError(t, err, "test node add failed unexpected")
	assert.Equal(t, 2, partition.nodes.GetNodeCount(), "node list not correct")
	assert.Assert(t, resources.Equals(partition.GetQueue(defQueue).GetAllocatedResource(), appRes), "Queue allocated resource is not correct")

	// add the app1 with 6 placeholder request
	gangApp := newApplicationTGTagsWithPhTimeout(appID2, "default", defQueue, phRes, nil, 0)
	err = partition.AddApplication(gangApp)
	assert.NilError(t, err, "app1-1 should have been added to the partition")

	var lastPhAllocationKey string
	for i := 1; i <= 6; i++ {
		// add an ask for a placeholder and allocate
		ask := newAllocationAskTG(phID+strconv.Itoa(i), appID2, taskGroup, res, true)
		err = gangApp.AddAllocationAsk(ask)
		assert.NilError(t, err, "failed to add placeholder ask ph-1 to app1")
		// try to allocate a placeholder via normal allocate
		result := partition.tryAllocate()
		if result == nil || result.Request == nil {
			t.Fatal("expected placeholder to be allocated")
		}
		lastPhAllocationKey = result.Request.GetAllocationKey()
	}

	// add an ask for a last placeholder and allocate
	lastPh := phID + strconv.Itoa(7)
	ask := newAllocationAskTG(lastPh, appID2, taskGroup, res, true)
	err = gangApp.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app1")

	// try to allocate a last placeholder via normal allocate
	partition.tryAllocate()
	assertPlaceholderData(t, gangApp, 7, 0, 0)

	// release allocation: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   partition.Name,
		ApplicationID:   appID2,
		AllocationKey:   lastPhAllocationKey,
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	}
	releases, _ := partition.removeAllocation(release)
	assert.Equal(t, 1, len(releases), "unexpected number of allocations released")
	assertPlaceholderData(t, gangApp, 7, 1, 0)
}

// check PlaceHolderData
func assertPlaceholderData(t *testing.T, gangApp *objects.Application, count, timedout, replaced int64) {
	assert.Equal(t, len(gangApp.GetAllPlaceholderData()), 1)
	phData := gangApp.GetAllPlaceholderData()[0]
	assert.Equal(t, phData.TaskGroupName, taskGroup)
	assert.Equal(t, phData.Count, count, "placeholder count does not match")
	assert.Equal(t, phData.Replaced, replaced, "replaced count does not match")
	assert.Equal(t, phData.TimedOut, timedout, "timedout count does not match")
}

// test with a replacement of a placeholder: placeholder on the removed node, real on the 2nd node
func TestRemoveNodeWithReplacement(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()
	// add a new app
	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")

	// add a node with allocation: must have the correct app added already
	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node1 := newNodeMaxResource(nodeID1, nodeRes)
	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	ph := newAllocationAll("placeholder", appID1, nodeID1, taskGroup, appRes, 1, true)
	err = partition.AddNode(node1)
	assert.NilError(t, err, "add node1 to partition should not have failed")
	_, allocCreated, err := partition.UpdateAllocation(ph)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)

	// get what was allocated
	allocated := node1.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly to node1")
	assertLimits(t, getTestUserGroup(), appRes)
	assert.Assert(t, resources.Equals(node1.GetAllocatedResource(), appRes), "allocation not added correctly to node1")

	node2 := setupNode(t, nodeID2, partition, nodeRes)
	assert.Equal(t, 2, partition.GetTotalNodeCount(), "node list was not updated as expected")

	// fake an ask that is used
	ask := newAllocationAskAll(allocKey, appID1, taskGroup, appRes, 1, false, nil)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "ask should be added to app")
	_, err = app.AllocateAsk(allocKey)
	assert.NilError(t, err, "ask should have been updated without error")
	assert.Assert(t, resources.IsZero(app.GetPendingResource()), "app should not have pending resources")

	// add real allocation that is replacing the placeholder on the 2nd node
	alloc := newAllocationAll(allocKey, appID1, nodeID2, taskGroup, appRes, 1, false)
	alloc.SetRelease(ph)
	node2.AddAllocation(alloc)
	allocated = node2.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly to node2")
	assert.Assert(t, resources.Equals(node2.GetAllocatedResource(), appRes), "allocation not added correctly to node2 (resource count)")
	assertLimits(t, getTestUserGroup(), appRes)

	// double link as if the replacement is ongoing
	ph.SetRelease(alloc)

	allocs := app.GetAllAllocations()
	assert.Equal(t, len(allocs), 1, "expected one allocation for the app (placeholder)")
	assertLimits(t, getTestUserGroup(), appRes)

	// remove the node with the placeholder
	released, confirmed := partition.removeNode(nodeID1)
	assert.Equal(t, 1, partition.GetTotalNodeCount(), "node list was not updated, node was not removed")
	assert.Equal(t, 1, len(node2.GetYunikornAllocations()), "remaining node should have allocation")
	assert.Equal(t, 1, len(released), "node removal did not release correct allocation")
	assert.Equal(t, 1, len(confirmed), "node removal did not confirm correct allocation")
	assert.Equal(t, ph.GetAllocationKey(), released[0].GetAllocationKey(), "allocationKey returned by release not the same as the placeholder")
	assert.Equal(t, alloc.GetAllocationKey(), confirmed[0].GetAllocationKey(), "allocationKey returned by confirmed not the same as the real allocation")
	assert.Assert(t, resources.IsZero(app.GetPendingResource()), "app should not have pending resources")
	assert.Assert(t, !app.IsCompleting(), "app should not be COMPLETING after confirming allocation")
	allocs = app.GetAllAllocations()
	assert.Equal(t, 1, len(allocs), "expected one allocation for the app (real)")
	assert.Equal(t, alloc.GetAllocationKey(), allocs[0].GetAllocationKey(), "allocationKey for the app is not the same as the real allocation")
	assert.Check(t, !allocs[0].HasRelease(), "real allocation should not have release liked anymore")
	assertLimits(t, getTestUserGroup(), appRes)
}

// test with a replacement of a placeholder: real on the removed node placeholder on the 2nd node
func TestRemoveNodeWithReal(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()

	// add a new app
	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")

	// add a node with allocation: must have the correct app added already
	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node1 := newNodeMaxResource(nodeID1, nodeRes)
	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	ph := newAllocationAll("placeholder", appID1, nodeID1, taskGroup, appRes, 1, true)
	err = partition.AddNode(node1)
	assert.NilError(t, err, "add node1 to partition should not have failed")
	_, allocCreated, err := partition.UpdateAllocation(ph)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)
	// get what was allocated
	allocated := node1.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly to node1")
	assert.Assert(t, resources.Equals(node1.GetAllocatedResource(), appRes), "allocation not added correctly to node1")
	assertLimits(t, getTestUserGroup(), appRes)

	node2 := setupNode(t, nodeID2, partition, nodeRes)
	assert.Equal(t, 2, partition.GetTotalNodeCount(), "node list was not updated as expected")

	// fake an ask that is used
	ask := newAllocationAskAll(allocKey, appID1, taskGroup, appRes, 1, false, nil)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "ask should be added to app")
	_, err = app.AllocateAsk(allocKey)
	assert.NilError(t, err, "ask should have been updated without error")
	assert.Assert(t, resources.IsZero(app.GetPendingResource()), "app should not have pending resources")

	// add real allocation that is replacing the placeholder on the 2nd node
	alloc := newAllocationAll(allocKey, appID1, nodeID2, taskGroup, appRes, 1, false)
	alloc.SetRelease(ph)
	node2.AddAllocation(alloc)
	allocated = node2.GetYunikornAllocations()
	assert.Equal(t, 1, len(allocated), "allocation not added correctly to node2")
	assert.Assert(t, resources.Equals(node2.GetAllocatedResource(), appRes), "allocation not added correctly to node2 (resource count)")
	assertLimits(t, getTestUserGroup(), appRes)

	// double link as if the replacement is ongoing
	ph.SetRelease(alloc)

	allocs := app.GetAllAllocations()
	assert.Equal(t, len(allocs), 1, "expected one allocation for the app (placeholder)")

	// remove the node with the real allocation
	released, confirmed := partition.removeNode(nodeID2)
	assert.Equal(t, 1, partition.GetTotalNodeCount(), "node list was not updated, node was not removed")
	assert.Equal(t, 0, len(released), "node removal did not release correct allocation")
	assert.Equal(t, 0, len(confirmed), "node removal did not confirm correct allocation")
	assert.Assert(t, resources.Equals(app.GetPendingResource(), appRes), "app should have updated pending resources")
	allocs = app.GetAllAllocations()
	assert.Equal(t, 1, len(allocs), "expected one allocation for the app (placeholder")
	assert.Equal(t, ph.GetAllocationKey(), allocs[0].GetAllocationKey(), "allocationKey for the app is not the same as the real allocation")
	assert.Check(t, !ph.HasRelease(), "no inflight replacement linked")
	assertLimits(t, getTestUserGroup(), appRes)
}

func TestAddApp(t *testing.T) {
	defer metrics.GetSchedulerMetrics().Reset()
	defer metrics.GetQueueMetrics(defQueue).Reset()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add a new app
	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")
	queueApplicationsNew, err := metrics.GetQueueMetrics(defQueue).GetQueueApplicationsNew()
	assert.NilError(t, err, "get queue metrics failed")
	assert.Equal(t, queueApplicationsNew, 1)
	scheduleApplicationsNew, err := metrics.GetSchedulerMetrics().GetTotalApplicationsNew()
	assert.NilError(t, err, "get scheduler metrics failed")
	assert.Equal(t, scheduleApplicationsNew, 1)

	// add the same app
	err = partition.AddApplication(app)
	if err == nil {
		t.Errorf("add same application to partition should have failed but did not")
	}

	// mark partition stopped, no new application can be added
	err = partition.handlePartitionEvent(objects.Stop)
	assert.NilError(t, err, "partition state change failed unexpectedly")

	app = newApplication(appID2, "default", defQueue)
	err = partition.AddApplication(app)
	if err == nil || partition.getApplication(appID2) != nil {
		t.Errorf("add application on stopped partition should have failed but did not")
	}
	queueApplicationsNew, err = metrics.GetQueueMetrics(defQueue).GetQueueApplicationsNew()
	assert.NilError(t, err, "get queue metrics failed")
	assert.Equal(t, queueApplicationsNew, 1)
	scheduleApplicationsNew, err = metrics.GetSchedulerMetrics().GetTotalApplicationsNew()
	assert.NilError(t, err, "get scheduler metrics failed")
	assert.Equal(t, scheduleApplicationsNew, 1)

	// mark partition for deletion, no new application can be added
	partition.stateMachine.SetState(objects.Active.String())
	err = partition.handlePartitionEvent(objects.Remove)
	assert.NilError(t, err, "partition state change failed unexpectedly")
	app = newApplication(appID3, "default", defQueue)
	err = partition.AddApplication(app)
	if err == nil || partition.getApplication(appID3) != nil {
		t.Errorf("add application on draining partition should have failed but did not")
	}
	queueApplicationsNew, err = metrics.GetQueueMetrics(defQueue).GetQueueApplicationsNew()
	assert.NilError(t, err, "get queue metrics failed")
	assert.Equal(t, queueApplicationsNew, 1)
	scheduleApplicationsNew, err = metrics.GetSchedulerMetrics().GetTotalApplicationsNew()
	assert.NilError(t, err, "get scheduler metrics failed")
	assert.Equal(t, scheduleApplicationsNew, 1)
}

func TestAddAppForced(t *testing.T) {
	partition, err := newBasePartitionNoRootDefault()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add a new app to an invalid queue
	app := newApplication(appID1, "default", "root.invalid")
	err = partition.AddApplication(app)
	if err == nil || partition.getApplication(appID1) != nil {
		t.Fatalf("add application to nonexistent queue should have failed but did not")
	}

	// re-add the app, but mark it as forced. this should create the recovery queue and assign the app to it
	app = newApplicationTags(appID1, "default", "root.invalid", map[string]string{siCommon.AppTagCreateForce: "true"})
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app create failed")
	partApp := partition.getApplication(appID1)
	if partApp == nil {
		t.Fatalf("app not found after adding to partition")
	}
	recoveryQueue := partition.GetQueue(common.RecoveryQueueFull)
	if recoveryQueue == nil {
		t.Fatalf("recovery queue not found")
	}
	assert.Equal(t, common.RecoveryQueueFull, partApp.GetQueuePath(), "wrong queue path for app2")
	assert.Check(t, recoveryQueue == partApp.GetQueue(), "wrong queue for app")
	assert.Equal(t, 1, len(recoveryQueue.GetCopyOfApps()), "wrong queue length")

	// add second forced app. this should use the existing recovery queue rather than recreating it
	app2 := newApplicationTags(appID2, "default", "root.invalid2", map[string]string{siCommon.AppTagCreateForce: "true"})
	err = partition.AddApplication(app2)
	assert.NilError(t, err, "app2 create failed")
	partApp2 := partition.getApplication(appID2)
	if partApp2 == nil {
		t.Fatalf("app2 not found after adding to partition")
	}
	assert.Equal(t, common.RecoveryQueueFull, partApp2.GetQueuePath(), "wrong queue path for app2")
	assert.Check(t, recoveryQueue == partApp2.GetQueue(), "wrong queue for app2")
	assert.Equal(t, 2, len(recoveryQueue.GetCopyOfApps()), "wrong queue length")

	// add third app (not forced), but referencing the recovery queue. this should fail.
	app3 := newApplication(appID3, "default", common.RecoveryQueueFull)
	err = partition.AddApplication(app3)
	if err == nil || partition.getApplication(appID3) != nil {
		t.Fatalf("add app3 to recovery queue should have failed but did not")
	}

	// re-add third app, but forced. This should succeed.
	app3 = newApplicationTags(appID3, "default", common.RecoveryQueueFull, map[string]string{siCommon.AppTagCreateForce: "true"})
	err = partition.AddApplication(app3)
	assert.NilError(t, err, "app3 create failed")
	partApp3 := partition.getApplication(appID3)
	if partApp3 == nil {
		t.Fatalf("app3 not found after adding to partition")
	}
	assert.Equal(t, common.RecoveryQueueFull, partApp3.GetQueuePath(), "wrong queue path for app3")
	assert.Check(t, recoveryQueue == partApp3.GetQueue(), "wrong queue for app3")
	assert.Equal(t, 3, len(recoveryQueue.GetCopyOfApps()), "wrong queue length")

	// add recovered forced apps with resource tags
	app4 := newApplicationTags("app-4", "default", common.RecoveryQueueFull, map[string]string{
		siCommon.AppTagCreateForce:                 "true",
		siCommon.AppTagNamespaceResourceGuaranteed: "{\"resources\":{\"vcore\":{\"value\":111}}}"})
	err = partition.AddApplication(app4)
	assert.NilError(t, err, "app4 could not be added")
	assert.Assert(t, recoveryQueue.GetGuaranteedResource() == nil, "guaranteed resource should be unset")
	assert.Assert(t, recoveryQueue.GetMaxResource() == nil, "max resource should be unset")
	app5 := newApplicationTags("app-5", "default", common.RecoveryQueueFull, map[string]string{
		siCommon.AppTagCreateForce:            "true",
		siCommon.AppTagNamespaceResourceQuota: "{\"resources\":{\"vcore\":{\"value\":111}}}"})
	err = partition.AddApplication(app5)
	assert.NilError(t, err, "app5 could not be added")
	assert.Assert(t, recoveryQueue.GetGuaranteedResource() == nil, "guaranteed resource should be unset")
	assert.Assert(t, recoveryQueue.GetMaxResource() == nil, "max resource should be unset")
}

func TestAddAppForcedWithPlacement(t *testing.T) {
	confWith := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues:    nil,
				ChildTemplate: configs.ChildTemplate{
					MaxApplications: 2,
					Resources: configs.Resources{
						Max:        map[string]string{"vcore": "1"},
						Guaranteed: map[string]string{"vcore": "500m"},
					},
				},
			},
		},
		PlacementRules: []configs.PlacementRule{
			{
				Name:   "tag",
				Value:  "queue",
				Create: true,
			},
		},
		Limits:         nil,
		NodeSortPolicy: configs.NodeSortingPolicy{},
	}
	partition, err := newPartitionContext(confWith, rmID, nil, false)
	assert.NilError(t, err, "test partition create failed with error")
	defer partition.userGroupCache.Stop()

	// add a new app using tag rule
	app := newApplicationTags(appID1, "default", "", map[string]string{"queue": "root.test"})
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app to tagged queue")
	assert.Equal(t, "root.test", app.GetQueuePath(), "app assigned to wrong queue")
	// a dynamic leaf gets the child template of root
	templateMax := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000})
	templateGuaranteed := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 500})
	assert.Assert(t, resources.Equals(templateMax, app.GetQueue().GetMaxQueueSet()), "dynamic queue should have the template max")
	assert.Assert(t, resources.Equals(templateGuaranteed, app.GetQueue().GetGuaranteedResource()), "dynamic queue should have the template guaranteed")
	assert.Equal(t, uint64(2), app.GetQueue().GetMaxApps(), "dynamic queue should have the template max applications")

	// add a second app without a tag rule
	app2 := newApplicationTags(appID2, "default", "root.untagged", map[string]string{})
	err = partition.AddApplication(app2)
	if err == nil || partition.getApplication(appID2) != nil {
		t.Fatalf("add app2 to fixed queue should have failed but did not")
	}

	// attempt to add the app again, but with forced addition
	app2 = newApplicationTags(appID2, "default", "root.untagged", map[string]string{siCommon.AppTagCreateForce: "true"})
	err = partition.AddApplication(app2)
	assert.NilError(t, err, "failed to add app2 to tagged queue")
	assert.Equal(t, common.RecoveryQueueFull, app2.GetQueuePath(), "app2 assigned to wrong queue")
	// the recovery queue has no quota: the child template of root must not be applied
	recoveryQueue := app2.GetQueue()
	assert.Assert(t, recoveryQueue.GetMaxQueueSet() == nil, "recovery queue should not have a max resource")
	assert.Assert(t, recoveryQueue.GetGuaranteedResource() == nil, "recovery queue should not have a guaranteed resource")
	assert.Equal(t, uint64(0), recoveryQueue.GetMaxApps(), "recovery queue should not have max applications")

	// add a third app, but with the recovery queue tagged
	app3 := newApplicationTags(appID3, "default", common.RecoveryQueueFull, map[string]string{siCommon.AppTagCreateForce: "true"})
	err = partition.AddApplication(app3)
	assert.NilError(t, err, "failed to add app3 to tagged queue")
	assert.Equal(t, common.RecoveryQueueFull, app3.GetQueuePath(), "app2 assigned to wrong queue")
}

func TestAddAppTaskGroup(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add a new app: TG specified with resource no max set on the queue
	task := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10000})
	app := newApplicationTG(appID1, "default", defQueue, task)
	assert.Assert(t, resources.Equals(app.GetPlaceholderAsk(), task), "placeholder ask not set as expected")
	// queue sort policy is FIFO this should work
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application with zero task group to partition should not have failed")

	app = newApplicationTG(appID2, "default", defQueue, task)
	assert.Assert(t, resources.Equals(app.GetPlaceholderAsk(), task), "placeholder ask not set as expected")

	// queue now has fair set as the sort policy, app add should fail
	queue := partition.GetQueue(defQueue)
	_, err = queue.ApplyConf(configs.QueueConfig{
		Name:       "default",
		Parent:     false,
		Queues:     nil,
		Properties: map[string]string{configs.ApplicationSortPolicy: "fair"},
	})
	assert.NilError(t, err, "updating queue should not have failed")
	queue.UpdateQueueProperties(nil)
	err = partition.AddApplication(app)
	if err == nil || partition.getApplication(appID2) != nil {
		t.Errorf("add application should have failed due to queue sort policy but did not")
	}
}

func TestRemoveApp(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add a new app that will just sit around to make sure we remove the right one
	appNotRemoved := "will_not_remove"
	app := newApplication(appNotRemoved, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")
	// add a node to allow adding an allocation
	setupNode(t, nodeID1, partition, resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000000}))

	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000})
	alloc := newAllocation("alloc-nr", appNotRemoved, nodeID1, appRes)
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err, "add allocation to partition should not have failed")
	assert.Check(t, allocCreated, "alloc should have been created")
	assertLimits(t, getTestUserGroup(), appRes)

	allocs := partition.removeApplication("does_not_exist")
	if allocs != nil {
		t.Errorf("non existing application returned unexpected values: allocs = %v", allocs)
	}

	// add another new app
	app = newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")
	assertLimits(t, getTestUserGroup(), appRes)

	// remove the newly added app (no allocations)
	allocs = partition.removeApplication(appID1)
	assert.Equal(t, 0, len(allocs), "existing application without allocations returned allocations %v", allocs)
	assert.Equal(t, 1, len(partition.applications), "existing application was not removed")
	assertLimits(t, getTestUserGroup(), appRes)

	// add the application again and then an allocation
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")

	alloc = newAllocation("alloc-1", appID1, nodeID1, appRes)
	_, allocCreated, err = partition.UpdateAllocation(alloc)
	assert.NilError(t, err, "add allocation to partition should not have failed")
	assert.Check(t, allocCreated)
	assertLimits(t, getTestUserGroup(), resources.Multiply(appRes, 2))

	// remove the newly added app
	allocs = partition.removeApplication(appID1)
	assert.Equal(t, 1, len(allocs), "existing application with allocations returned unexpected allocations %v", allocs)
	assert.Equal(t, 1, len(partition.applications), "existing application was not removed")
	if partition.GetTotalAllocationCount() != 1 {
		t.Errorf("allocation that should have been left was removed")
	}
	assertLimits(t, getTestUserGroup(), appRes)

	allocs = partition.removeApplication("will_not_remove")
	assert.Equal(t, 1, len(allocs), "existing application with allocations returned unexpected allocations %v", allocs)
	// zero resource should be pruned
	assertLimits(t, getTestUserGroup(), nil)
}

func TestRemoveAppAllocs(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add a new app that will just sit around to make sure we remove the right one
	appNotRemoved := "will_not_remove"
	app := newApplication(appNotRemoved, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")
	// add a node to allow adding an allocation
	setupNode(t, nodeID1, partition, resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000000}))

	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000})
	alloc := newAllocation("alloc-nr", appNotRemoved, nodeID1, appRes)
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err, "add allocation to partition should not have failed")
	assert.Check(t, allocCreated)
	assertLimits(t, getTestUserGroup(), appRes)

	allocationKey := "alloc-1"
	alloc = newAllocation("alloc-1", appNotRemoved, nodeID1, appRes)
	_, allocCreated, err = partition.UpdateAllocation(alloc)
	assert.NilError(t, err, "add allocation to partition should not have failed")
	assert.Check(t, allocCreated, "alloc should have been created")
	assertLimits(t, getTestUserGroup(), resources.Multiply(appRes, 2))
	release := &si.AllocationRelease{
		PartitionName:   "default",
		ApplicationID:   "",
		AllocationKey:   "",
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	}

	allocs, _ := partition.removeAllocation(release)
	assert.Equal(t, 0, len(allocs), "empty removal request returned allocations: %v", allocs)
	assertLimits(t, getTestUserGroup(), resources.Multiply(appRes, 2))
	// create a new release without app: should just return
	release.ApplicationID = "does_not_exist"
	allocs, _ = partition.removeAllocation(release)
	assert.Equal(t, 0, len(allocs), "removal request for non existing application returned allocations: %v", allocs)
	assertLimits(t, getTestUserGroup(), resources.Multiply(appRes, 2))
	// create a new release with app, non-existing allocation: should just return
	release.ApplicationID = appNotRemoved
	release.AllocationKey = "does_not_exist"
	allocs, _ = partition.removeAllocation(release)
	assert.Equal(t, 0, len(allocs), "removal request for non existing allocation returned allocations: %v", allocs)
	assertLimits(t, getTestUserGroup(), resources.Multiply(appRes, 2))
	// create a new release with app, existing allocation: should return 1 alloc
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "pre-remove allocation list incorrect: %v", partition.allocations)
	release.AllocationKey = allocationKey
	allocs, _ = partition.removeAllocation(release)
	assert.Equal(t, 1, len(allocs), "removal request for existing allocation returned wrong allocations: %v", allocs)
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "allocation removal requests removed more than expected: %v", partition.allocations)
	assertLimits(t, getTestUserGroup(), resources.Multiply(appRes, 1))
	// create a new release with app, no allocationKey: should return last left alloc
	release.AllocationKey = ""
	allocs, _ = partition.removeAllocation(release)
	assert.Equal(t, 1, len(allocs), "removal request for existing allocation returned wrong allocations: %v", allocs)
	assert.Equal(t, 0, partition.GetTotalAllocationCount(), "removal requests did not remove all allocations: %v", partition.allocations)
	// zero resource should be pruned
	assertLimits(t, getTestUserGroup(), nil)
}

func TestRemoveAllPlaceholderAllocs(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	setupNode(t, nodeID1, partition, resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000000}))

	// add a new app that will just sit around to make sure we remove the right one
	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	phAlloc1 := newAllocationTG(phID, appID1, nodeID1, taskGroup, res, true)
	_, allocCreated, err := partition.UpdateAllocation(phAlloc1)
	assert.NilError(t, err, "could not add allocation to partition")
	assert.Check(t, allocCreated)
	phAlloc2 := newAllocationTG(phID2, appID1, nodeID1, taskGroup, res, true)
	_, allocCreated, err = partition.UpdateAllocation(phAlloc2)
	assert.NilError(t, err, "could not add allocation to partition")
	assert.Check(t, allocCreated)
	partition.removeAllocation(&si.AllocationRelease{
		PartitionName:   "default",
		ApplicationID:   appID1,
		AllocationKey:   "",
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	})
	assert.Equal(t, 0, partition.getPhAllocationCount())
}

// Dynamic queue creation based on the name from the rules
func TestCreateQueue(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	// top level should fail
	_, err = partition.createQueue("test", security.UserGroup{})
	if err == nil {
		t.Errorf("top level queue creation did not fail")
	}

	// create below leaf
	_, err = partition.createQueue("root.default.test", security.UserGroup{})
	if err == nil {
		t.Errorf("'root.default.test' queue creation did not fail")
	}

	// single level create
	var queue *objects.Queue
	queue, err = partition.createQueue("root.test", security.UserGroup{})
	assert.NilError(t, err, "'root.test' queue creation failed")
	if queue == nil {
		t.Errorf("'root.test' queue creation failed without error")
	}
	if queue != nil && !queue.IsLeafQueue() && queue.IsManaged() {
		t.Errorf("'root.test' queue creation failed not created with correct settings: %v", queue)
	}

	// multiple level create
	queue, err = partition.createQueue("root.parent.test", security.UserGroup{})
	assert.NilError(t, err, "'root.parent.test' queue creation failed")
	if queue == nil {
		t.Fatalf("'root.parent.test' queue creation failed without error")
	}
	if !queue.IsLeafQueue() && queue.IsManaged() {
		t.Errorf("'root.parent.test' queue not created with correct settings: %v", queue)
	}
	queue = partition.GetQueue("root.parent")
	if queue == nil {
		t.Errorf("'root.parent' queue creation failed: parent is not set correctly")
	}
	if queue != nil && queue.IsLeafQueue() && queue.IsManaged() {
		t.Errorf("'root.parent' parent queue not created with correct settings: %v", queue)
	}

	// deep level create
	queue, err = partition.createQueue("root.parent.next.level.test.leaf", security.UserGroup{})
	assert.NilError(t, err, "'root.parent.next.level.test.leaf' queue creation failed")
	if queue == nil {
		t.Errorf("'root.parent.next.level.test.leaf' queue creation failed without error")
	}
	if queue != nil && !queue.IsLeafQueue() && queue.IsManaged() {
		t.Errorf("'root.parent.next.level.test.leaf' queue not created with correct settings: %v", queue)
	}
}

// Managed queue creation based on the config
func TestCreateDeepQueueConfig(t *testing.T) {
	conf := make([]configs.QueueConfig, 0)
	conf = append(conf, configs.QueueConfig{
		Name:   "level1",
		Parent: true,
		Queues: []configs.QueueConfig{
			{
				Name:   "level2",
				Parent: true,
				Queues: []configs.QueueConfig{
					{
						Name:   "level3",
						Parent: true,
						Queues: []configs.QueueConfig{
							{
								Name:   "level4",
								Parent: true,
								Queues: []configs.QueueConfig{
									{
										Name:   "level5",
										Parent: false,
										Queues: nil,
									},
								},
							},
						},
					},
				},
			},
		},
	})

	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	// There is a queue setup as the config must be valid when we run
	root := partition.GetQueue("root")
	if root == nil {
		t.Error("root queue not found in partition")
	}
	err = partition.addQueue(conf, root, false)
	assert.NilError(t, err, "'root.level1.level2.level3.level4.level5' queue creation from config failed")
	queue := partition.GetQueue("root.level1.level2.level3.level4.level5")
	if queue == nil {
		t.Fatal("root.level1.level2.level3.level4.level5 queue not found in partition")
	}
	assert.Equal(t, "root.level1.level2.level3.level4.level5", queue.GetQueuePath(), "root.level1.level2.level3.level4.level5 queue not found in partition")
}

func rootCaseConfig(t *testing.T, rootName string) configs.PartitionConfig {
	t.Helper()
	data := `
partitions:
  - name: default
    queues:
      - name: ` + rootName + `
        parent: true
        submitacl: "*"
        queues:
          - name: child
`
	conf, err := configs.ParseAndValidateConfig([]byte(data))
	assert.NilError(t, err, "config with root name %s should validate", rootName)
	return conf.Partitions[0]
}

func TestNewPartitionRootQueueCase(t *testing.T) {
	for _, rootName := range []string{"Root", "ROOT"} {
		t.Run(rootName, func(t *testing.T) {
			partition, err := newPartitionContext(rootCaseConfig(t, rootName), "test", &ClusterContext{}, false)
			assert.NilError(t, err, "partition create should not have failed")
			defer partition.userGroupCache.Stop()
			assert.Equal(t, partition.root.QueuePath, "root", "partition root queue path not as expected")
		})
	}
}

func TestUpdatePartitionRootQueueCase(t *testing.T) {
	partition, err := newPartitionContext(rootCaseConfig(t, "root"), "test", &ClusterContext{}, false)
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	err = partition.updatePartitionDetails(rootCaseConfig(t, "ROOT"))
	assert.NilError(t, err, "partition update should not have failed")
	assert.Assert(t, partition.GetQueue("root") != nil, "root queue not found after update")
	assert.Assert(t, partition.GetQueue("root.child") != nil, "child queue not found after update")
}

func TestPartitionRootQueueCaseLimits(t *testing.T) {
	user := security.UserGroup{User: "user1"}
	limited := func(rootName string) configs.PartitionConfig {
		conf := rootCaseConfig(t, rootName)
		conf.Queues[0].Limits = []configs.Limit{{
			Limit:        "root limit",
			Users:        []string{"user1"},
			MaxResources: map[string]string{"memory": "10"},
		}}
		return conf
	}
	expected := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 10})

	setupUGM()
	defer setupUGM()
	partition, err := newPartitionContext(limited("ROOT"), "test", &ClusterContext{}, false)
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	headroom := ugm.GetUserManager().Headroom("root", "app-1", user)
	assert.Assert(t, resources.Equals(headroom, expected), "limit not applied to root after create: %v", headroom)

	err = partition.updatePartitionDetails(limited("ROOT"))
	assert.NilError(t, err, "partition update with limit failed")
	headroom = ugm.GetUserManager().Headroom("root", "app-1", user)
	assert.Assert(t, resources.Equals(headroom, expected), "limit not kept on reload: %v", headroom)

	// a reload that drops the limit must clear it
	err = partition.updatePartitionDetails(rootCaseConfig(t, "ROOT"))
	assert.NilError(t, err, "partition update failed")
	headroom = ugm.GetUserManager().Headroom("root", "app-1", user)
	assert.Assert(t, resources.IsZero(headroom), "limit not cleared on reload: %v", headroom)
}

// queueCaseConfig returns a config with queue names that contain upper case letters, with or without limits.
func queueCaseConfig(t *testing.T, withLimits bool) configs.PartitionConfig {
	t.Helper()
	userLimits := ""
	groupLimits := ""
	if withLimits {
		userLimits = `
            limits:
              - limit: named user
                users: [user1]
                maxresources: {memory: 10}
              - limit: any user
                users: ["*"]
                maxresources: {memory: 20}
                maxapplications: 1`
		groupLimits = `
            limits:
              - limit: named group
                groups: [group1]
                maxresources: {memory: 30}
              - limit: any group
                groups: ["*"]
                maxresources: {memory: 40}`
	}
	data := `
partitions:
  - name: default
    queues:
      - name: root
        parent: true
        submitacl: "*"
        queues:
          - name: Users` + userLimits + `
          - name: Groups
            parent: true` + groupLimits + `
`
	conf, err := configs.ParseAndValidateConfig([]byte(data))
	assert.NilError(t, err, "config with upper case queue names should validate")
	return conf.Partitions[0]
}

// TestPartitionQueueNameCaseLimits verifies that the limits on queues with upper case letters in the config apply to
// the queues the scheduler creates, which have lower case names, and to the dynamic queues below them.
func TestPartitionQueueNameCaseLimits(t *testing.T) {
	setupUGM()
	defer setupUGM()
	partition, err := newPartitionContext(queueCaseConfig(t, true), "test", &ClusterContext{}, false)
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	users := partition.GetQueue("root.users")
	assert.Assert(t, users != nil, "configured queue root.users not found")
	groups, err := partition.createQueue("root.groups.ns1", security.UserGroup{User: "user3"})
	assert.NilError(t, err, "dynamic queue create failed")

	tests := []struct {
		name   string
		queue  *objects.Queue
		user   security.UserGroup
		memory resources.Quantity
	}{
		{"named user", users, security.UserGroup{User: "user1"}, 10},
		{"wildcard user", users, security.UserGroup{User: "user2"}, 20},
		{"named group", groups, security.UserGroup{User: "user3", Groups: []string{"group1"}}, 30},
		{"wildcard group", groups, security.UserGroup{User: "user4", Groups: []string{"group2"}}, 40},
	}
	// use a new application ID in each step: an application is linked to its group the first time it is checked
	assertLimits := func(step string, limited bool) {
		t.Helper()
		for _, tt := range tests {
			headroom := ugm.GetUserManager().Headroom(tt.queue.QueuePath, step+"-"+tt.user.User, tt.user)
			if limited {
				expected := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": tt.memory})
				assert.Assert(t, resources.Equals(headroom, expected), "%s limit not applied on %s after %s: %v", tt.name, tt.queue.QueuePath, step, headroom)
			} else {
				assert.Assert(t, resources.IsZero(headroom), "%s limit not cleared on %s after %s: %v", tt.name, tt.queue.QueuePath, step, headroom)
			}
		}
	}
	assertLimits("create", true)

	err = partition.updatePartitionDetails(queueCaseConfig(t, true))
	assert.NilError(t, err, "partition update with limits failed")
	assertLimits("reload", true)

	// the wildcard user limit allows one application
	wildcardUser := tests[1].user
	ugm.GetUserManager().IncreaseTrackedResource(users.QueuePath, "app-1", resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 1}), wildcardUser)
	assert.Assert(t, !ugm.GetUserManager().CanRunApp(users.QueuePath, "app-2", wildcardUser), "max applications not applied on %s", users.QueuePath)

	// a reload that drops the limits must clear them
	err = partition.updatePartitionDetails(queueCaseConfig(t, false))
	assert.NilError(t, err, "partition update without limits failed")
	assertLimits("drop", false)
	assert.Assert(t, ugm.GetUserManager().CanRunApp(users.QueuePath, "app-2", wildcardUser), "max applications not cleared on %s", users.QueuePath)
}

func TestUpdateQueues(t *testing.T) {
	tests := []struct {
		name         string
		resourceType string
		resMap       map[string]string
	}{
		{"single max", "max", map[string]string{"first": "2"}},
		{"multi max", "max", map[string]string{"first": "4", "second": "3"}},
		{"empty max", "max", map[string]string{}},
		{"single guaranteed", "guaranteed", map[string]string{"third": "10"}},
		{"multi guaranteed", "guaranteed", map[string]string{"third": "2", "fourth": "5"}},
		{"empty guaranteed", "guaranteed", map[string]string{}},
		{"single both", "both", map[string]string{"both": "5"}},
		{"multi both", "both", map[string]string{"bothfirst": "2", "bothsecond": "5"}},
		{"empty both", "both", map[string]string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var resExpect *resources.Resource
			var err error
			if len(tt.resMap) > 0 {
				resExpect, err = resources.NewResourceFromConf(tt.resMap)
				assert.NilError(t, err, "resource from conf failed")
			} else {
				resExpect = nil
			}

			var res configs.Resources
			switch tt.resourceType {
			case "max":
				res = configs.Resources{Max: tt.resMap}
			case "guaranteed":
				res = configs.Resources{Guaranteed: tt.resMap}
			default:
				res = configs.Resources{Max: tt.resMap, Guaranteed: tt.resMap}
			}

			conf := []configs.QueueConfig{
				{
					Name:      "parent",
					Parent:    true,
					Resources: res,
					Queues: []configs.QueueConfig{
						{
							Name:   "leaf",
							Parent: false,
							Queues: nil,
						},
					},
				},
			}

			partition, err := newBasePartition()
			assert.NilError(t, err, "partition create failed")
			defer partition.userGroupCache.Stop()

			// There is a queue setup as the config must be valid when we run
			root := partition.GetQueue("root")
			if root == nil {
				t.Error("root queue not found in partition")
			}

			err = partition.updateQueues(conf, root)
			assert.NilError(t, err, "queue update from config failed")
			parent := partition.GetQueue("root.parent")
			if parent == nil {
				t.Fatal("parent queue should still exist")
			}
			switch tt.resourceType {
			case "max":
				assert.Assert(t, resources.Equals(parent.GetMaxResource(), resExpect), "parent queue max resource should have been updated")
				assert.Assert(t, resources.Equals(parent.GetGuaranteedResource(), nil), "parent queue guaranteed resource should have been updated")
			case "guaranteed":
				assert.Assert(t, resources.Equals(parent.GetMaxResource(), nil), "parent queue max resource should have been updated")
				assert.Assert(t, resources.Equals(parent.GetGuaranteedResource(), resExpect), "parent queue guaranteed resource should have been updated")
			default:
				assert.Assert(t, resources.Equals(parent.GetMaxResource(), resExpect), "parent queue max resource should have been updated")
				assert.Assert(t, resources.Equals(parent.GetGuaranteedResource(), resExpect), "parent queue guaranteed resource should have been updated")
			}
			leaf := partition.GetQueue("root.parent.leaf")
			if leaf == nil {
				t.Fatal("leaf queue should have been created")
			}
		})
	}
}

func TestUpdateQueueDefault(t *testing.T) {
	conf := []configs.QueueConfig{
		{
			Name:   "parent",
			Parent: false,
			Queues: nil,
		},
	}

	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	// There is a queue setup as the config must be valid when we run
	root := partition.GetQueue("root")
	if root == nil {
		t.Error("root queue not found in partition")
	}
	err = partition.updateQueues(conf, root)
	assert.NilError(t, err, "queue update from config failed")
	def := partition.GetQueue(defQueue)
	if def == nil {
		t.Fatal("default queue should still exist")
	}
	assert.Assert(t, def.IsDraining(), "'root.default' queue should have been marked for removal")
}

// TestUpdateQueuesInheritedProperties verifies that a child queue inherits
// properties from its parent on config reload (updateQueues path).
func TestUpdateQueuesInheritedProperties(t *testing.T) {
	const customProp = "custom.test.property"

	initialConf := []configs.QueueConfig{
		{
			Name:   "parent",
			Parent: true,
			Properties: map[string]string{
				customProp: "value1",
			},
			Queues: []configs.QueueConfig{
				{
					Name:   "leaf",
					Parent: false,
				},
			},
		},
	}

	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	root := partition.GetQueue("root")
	assert.Assert(t, root != nil, "root queue not found")

	// initial load: leaf should inherit the property from parent
	err = partition.updateQueues(initialConf, root)
	assert.NilError(t, err, "initial updateQueues failed")

	leaf := partition.GetQueue("root.parent.leaf")
	assert.Assert(t, leaf != nil, "leaf queue should exist")
	assert.Equal(t, leaf.GetProperties()[customProp], "value1",
		"leaf should inherit property from parent on initial load")

	// config reload: parent changes property value; leaf should pick up the new value
	updatedConf := []configs.QueueConfig{
		{
			Name:   "parent",
			Parent: true,
			Properties: map[string]string{
				customProp: "value2",
			},
			Queues: []configs.QueueConfig{
				{
					Name:   "leaf",
					Parent: false,
				},
			},
		},
	}
	err = partition.updateQueues(updatedConf, root)
	assert.NilError(t, err, "config-reload updateQueues failed")

	leaf = partition.GetQueue("root.parent.leaf")
	assert.Assert(t, leaf != nil, "leaf queue should still exist after reload")
	assert.Equal(t, leaf.GetProperties()[customProp], "value2",
		"leaf should inherit updated property from parent on config reload")
}

// TestUpdateQueuesInheritedTemplate verifies that a parent queue without a child template keeps inheriting
// the child template of its parent on config reload, that a parent queue with its own child template keeps it,
// and that a dynamic parent queue follows the change.
func TestUpdateQueuesInheritedTemplate(t *testing.T) {
	maxTemplate := func(maxVcore string, maxApps uint64) configs.ChildTemplate {
		return configs.ChildTemplate{
			MaxApplications: maxApps,
			Resources:       configs.Resources{Max: map[string]string{"vcore": maxVcore}},
		}
	}
	partitionConf := func(rootTemplate, parentTemplate configs.ChildTemplate) configs.PartitionConfig {
		return configs.PartitionConfig{
			Name: "test",
			Queues: []configs.QueueConfig{
				{
					Name:          "root",
					Parent:        true,
					SubmitACL:     "*",
					ChildTemplate: rootTemplate,
					Queues: []configs.QueueConfig{
						{
							Name:          "parent",
							Parent:        true,
							ChildTemplate: parentTemplate,
							Queues: []configs.QueueConfig{
								{
									Name:   "nested",
									Parent: true,
								},
								{
									Name:          "own",
									Parent:        true,
									ChildTemplate: maxTemplate("1", 4),
								},
							},
						},
					},
				},
			},
		}
	}
	// creates a dynamic leaf queue and checks the limits it got from the template, no max vcore means no template
	assertLeafLimits := func(t *testing.T, partition *PartitionContext, name string, maxVcore string, maxApps uint64) {
		t.Helper()
		leaf, err := partition.createQueue(name, security.UserGroup{})
		assert.NilError(t, err, "dynamic queue create failed: %s", name)
		var expected *resources.Resource
		if maxVcore != "" {
			expected, err = resources.NewResourceFromConf(map[string]string{"vcore": maxVcore})
			assert.NilError(t, err, "resource from conf failed")
		}
		assert.Assert(t, resources.Equals(leaf.GetMaxResource(), expected), "unexpected max resource on %s: %s", name, leaf.GetMaxResource())
		assert.Equal(t, leaf.GetMaxApps(), maxApps, "unexpected max applications on %s", name)
	}

	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// root.parent and root.parent.nested are created without a template: they inherit the template from root
	err = partition.updatePartitionDetails(partitionConf(maxTemplate("10", 2), configs.ChildTemplate{}))
	assert.NilError(t, err, "initial config update failed")
	assertLeafLimits(t, partition, "root.parent.a", "10", 2)
	assertLeafLimits(t, partition, "root.parent.nested.a", "10", 2)
	assertLeafLimits(t, partition, "root.parent.own.a", "1", 4)
	assertLeafLimits(t, partition, "root.parent.dynamic.a", "10", 2)
	assertLeafLimits(t, partition, "root.dynamic.a", "10", 2)

	// reload with a lower max in the root template: all parent queues below root must use it
	err = partition.updatePartitionDetails(partitionConf(maxTemplate("5", 2), configs.ChildTemplate{}))
	assert.NilError(t, err, "config reload failed")
	assertLeafLimits(t, partition, "root.parent.b", "5", 2)
	assertLeafLimits(t, partition, "root.parent.nested.b", "5", 2)
	assertLeafLimits(t, partition, "root.parent.own.b", "1", 4)
	assertLeafLimits(t, partition, "root.parent.dynamic.b", "5", 2)
	assertLeafLimits(t, partition, "root.dynamic.b", "5", 2)

	// reload with a template on root.parent: the parent queues below it must use that template
	err = partition.updatePartitionDetails(partitionConf(maxTemplate("5", 2), maxTemplate("3", 1)))
	assert.NilError(t, err, "config reload with a parent template failed")
	assertLeafLimits(t, partition, "root.parent.c", "3", 1)
	assertLeafLimits(t, partition, "root.parent.nested.c", "3", 1)
	assertLeafLimits(t, partition, "root.parent.own.c", "1", 4)
	assertLeafLimits(t, partition, "root.parent.dynamic.c", "3", 1)
	assertLeafLimits(t, partition, "root.dynamic.c", "5", 2)

	// reload without the template on root.parent: it inherits the template from root again
	err = partition.updatePartitionDetails(partitionConf(maxTemplate("5", 2), configs.ChildTemplate{}))
	assert.NilError(t, err, "config reload removing the parent template failed")
	assertLeafLimits(t, partition, "root.parent.d", "5", 2)
	assertLeafLimits(t, partition, "root.parent.nested.d", "5", 2)
	assertLeafLimits(t, partition, "root.parent.own.d", "1", 4)
	assertLeafLimits(t, partition, "root.parent.dynamic.d", "5", 2)

	// reload without the root and parent templates: only the parent queue with its own template has one left
	err = partition.updatePartitionDetails(partitionConf(configs.ChildTemplate{}, configs.ChildTemplate{}))
	assert.NilError(t, err, "config reload removing the root and parent templates failed")
	assertLeafLimits(t, partition, "root.parent.e", "", 0)
	assertLeafLimits(t, partition, "root.parent.nested.e", "", 0)
	assertLeafLimits(t, partition, "root.parent.own.e", "1", 4)
	assertLeafLimits(t, partition, "root.parent.dynamic.e", "", 0)
	assertLeafLimits(t, partition, "root.dynamic.e", "", 0)
}

func TestReAddQueues(t *testing.T) {
	conf := []configs.QueueConfig{
		{
			Name:   "parent",
			Parent: true,
			Queues: []configs.QueueConfig{
				{
					Name:   "leaf",
					Parent: false,
					Queues: nil,
				},
			},
		},
	}

	confDefault := []configs.QueueConfig{
		{
			Name:   "default",
			Parent: false,
			Queues: nil,
		},
		{
			Name:   "parent",
			Parent: true,
			Queues: nil,
		},
	}

	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	// There is a queue setup as the config must be valid when we run
	defer partition.userGroupCache.Stop()
	root := partition.GetQueue("root")
	if root == nil {
		t.Error("root queue not found in partition")
	}
	def := partition.GetQueue(defQueue)
	if def == nil {
		t.Fatal("default queue should exist")
	}
	err = partition.updateQueues(conf, root)
	assert.NilError(t, err, "queue update from config failed")
	leaf := partition.GetQueue("root.parent.leaf")
	if leaf == nil {
		t.Fatal("leaf queue should be created")
	}
	assert.Assert(t, def.IsDraining(), "'root.default' queue should have been marked for removal")
	err = partition.updateQueues(confDefault, root)
	assert.NilError(t, err, "queue update from config default failed")
	assert.Assert(t, def.IsRunning(), "'root.default' queue should have been marked running again")
	assert.Assert(t, leaf.IsDraining(), "'root.parent.leaf' queue should have been marked for removal")
	partition.partitionManager.cleanQueues(root)
	leaf = partition.GetQueue("root.parent.leaf")
	if leaf != nil {
		t.Fatal("leaf queue should have been cleaned up")
	}
	def = partition.GetQueue(defQueue)
	if def == nil {
		t.Fatal("default queue should still exist")
	}
}

func TestGetApplicationNoRoot(t *testing.T) {
	partition, err := newBasePartitionNoRootDefault()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	app := newApplication(appID1, "default", "root.custom")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "no error expected while adding the application")
	assert.Equal(t, partition.GetApplication(appID1), app, "partition failed to add app incorrect app returned")
	app2 := newApplication(appID2, "default", "unknown")
	err = partition.AddApplication(app2)
	if err == nil {
		t.Error("app-2 should not have been added to the partition")
	}
	if partition.GetApplication(appID2) != nil {
		t.Fatal("partition added app incorrectly should have failed")
	}
}
func TestGetApplication(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	app := newApplication(appID2, "default", "unknown")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "no error expected while adding the application")
	assert.Equal(t, partition.GetApplication(appID2), app, "partition failed to add app incorrect app returned")
}

func TestGetQueue(t *testing.T) {
	// get the partition
	partition, err := newBasePartition()
	assert.NilError(t, err, "test partition create failed with error")
	defer partition.userGroupCache.Stop()
	var nilQueue *objects.Queue
	// test partition has a root queue
	queue := partition.GetQueue("")
	assert.Equal(t, queue, nilQueue, "partition with just root returned not nil for empty request: %v", queue)
	queue = partition.GetQueue("unknown")
	assert.Equal(t, queue, nilQueue, "partition returned not nil for unqualified unknown request: %v", queue)
	queue = partition.GetQueue("root")
	assert.Equal(t, queue, partition.root, "partition did not return root as requested")

	parentConf := configs.QueueConfig{
		Name:   "parent",
		Parent: true,
		Queues: nil,
	}
	var parent *objects.Queue
	// manually add the queue in below the root
	parent, err = objects.NewConfiguredQueue(parentConf, queue, false, partition.appQueueMapping)
	assert.NilError(t, err, "failed to create parent queue")
	queue = partition.GetQueue("root.unknown")
	assert.Equal(t, queue, nilQueue, "partition returned not nil for non existing queue name request: %v", queue)
	queue = partition.GetQueue("root.parent")
	assert.Equal(t, queue, parent, "partition returned nil for existing queue name request")
}

func TestTryAllocate(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	// create a set of queues and apps: app-1 2 asks; app-2 1 ask (same size)
	// sub-leaf will have an app with 2 requests and thus more unconfirmed resources compared to leaf2
	// this should filter up in the parent and the 1st allocate should show an app-1 allocation
	// the ask with the higher priority is the second one added alloc-2 for app-1
	app := newApplication(appID1, "default", "root.parent.sub-leaf")

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	// add to the partition
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")
	err = app.AddAllocationAsk(newAllocationAsk(allocKey, appID1, res))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")
	err = app.AddAllocationAsk(newAllocationAskPriority("alloc-2", appID1, res, 2))
	assert.NilError(t, err, "failed to add ask alloc-2 to app-1")

	app = newApplication(appID2, "default", "root.leaf")
	// add to the partition
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-2 to partition")
	err = app.AddAllocationAsk(newAllocationAskPriority(allocKey, appID2, res, 2))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-2")

	expectedQueuesMaxLimits := make(map[string]map[string]any)
	expectedQueuesMaxLimits["root"] = make(map[string]any)
	expectedQueuesMaxLimits["root.leaf"] = make(map[string]any)
	expectedQueuesMaxLimits["root"][maxresources] = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 10, "vcores": 10})
	expectedQueuesMaxLimits["root.leaf"][maxresources] = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5, "vcores": 5})
	expectedQueuesMaxLimits["root"][maxapplications] = uint64(10)
	expectedQueuesMaxLimits["root.leaf"][maxapplications] = uint64(1)
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), nil, expectedQueuesMaxLimits)

	// first allocation should be app-1 and alloc-2
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not exist")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey2, "expected ask alloc-2 to be allocated")
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.Multiply(res, 1), expectedQueuesMaxLimits)

	// second allocation should be app-2 and alloc-1: higher up in the queue hierarchy
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not exist")
	assert.Equal(t, result.Request.GetApplicationID(), appID2, "expected application app-2 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.Multiply(res, 2), expectedQueuesMaxLimits)

	// third allocation should be app-1 and alloc-1
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not exist")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")
	assert.Assert(t, resources.IsZero(partition.root.GetPendingResource()), "pending resources should be set to zero")
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.Multiply(res, 3), expectedQueuesMaxLimits)
}

// allocate ask request with required node
func TestRequiredNodeReservation(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	node := partition.nodes.GetNode(nodeID1)
	if node == nil {
		t.Fatal("node-1 should have been created")
	}

	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "8"})
	assert.NilError(t, err, "failed to create resource")

	// add to the partition
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")
	ask := newAllocationAsk(allocKey, appID1, res)
	ask.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")
	assertLimits(t, getTestUserGroup(), nil)

	// first allocation should be app-1 and alloc-1
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not exist")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")
	assertLimits(t, getTestUserGroup(), res)

	ask2 := newAllocationAsk(allocKey2, appID1, res)
	ask2.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-2 to app-1")
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation attempt should not have returned an allocation")
	}
	// check if updated (must be after allocate call)
	assert.Equal(t, 1, len(app.GetReservations()), "app should have one reserved ask")
	assert.Equal(t, app.NodeReservedForAsk(allocKey2), nodeID1, "ask should have been reserved on node-1")
	assert.Assert(t, node.IsReserved(), "node should have been reserved")
	reservations := node.GetReservations()
	assert.Equal(t, len(reservations), 1, "node should have two reservations")
	_, _, resAsk := reservations[0].GetObjects()
	assert.Equal(t, resAsk.GetAllocationKey(), allocKey2, "alloc-2 should have been reserved on the node")
	assertLimits(t, getTestUserGroup(), res)

	// allocation that fits on the node should not be allocated
	var res2 *resources.Resource
	res2, err = resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	ask3 := newAllocationAsk(allocKey3, appID1, res2)
	ask3.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask3)
	assert.NilError(t, err, "failed to add ask alloc-3 to app-1")
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation attempt should not have returned an allocation")
	}

	// reservation count should be updated as tryAllocate should have added a reservation for the 3rd ask
	assert.Equal(t, 2, len(app.GetReservations()), "ask should not have been reserved, count changed")
	assert.Equal(t, app.NodeReservedForAsk(allocKey2), nodeID1, "alloc-2 should have been reserved on node-1")
	assert.Equal(t, app.NodeReservedForAsk(allocKey3), nodeID1, "alloc-3 should have been reserved on node-1")
	assert.Assert(t, node.IsReserved(), "node should have been reserved")
	reservations = node.GetReservations()
	assert.Equal(t, len(reservations), 2, "node should have two reservations")
	_, _, resAsk = reservations[0].GetObjects()
	_, _, resAsk2 := reservations[1].GetObjects()
	// nolint: staticcheck
	if !((resAsk.GetAllocationKey() == allocKey3 && resAsk2.GetAllocationKey() == allocKey2) ||
		(resAsk2.GetAllocationKey() == allocKey3 && resAsk.GetAllocationKey() == allocKey2)) {
		t.Fatal("missing reservation on the node")
	}
	assertLimits(t, getTestUserGroup(), res)
}

// allocate ask request with required node having non daemon set reservations
func TestRequiredNodeCancelOtherReservations(t *testing.T) {
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	// override the reservation delay, and cleanup when done
	objects.SetReservationDelay(10 * time.Nanosecond)
	defer objects.SetReservationDelay(2 * time.Second)

	// turn off the second node
	node2 := partition.GetNode(nodeID2)
	node2.SetSchedulable(false)

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "7"})
	assert.NilError(t, err, "failed to create resource")

	// only one resource for alloc fits on a node
	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	ask := newAllocationAsk("alloc-1", appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask to app")
	ask = newAllocationAsk("alloc-2", appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask to app")
	// calculate the resource size using the repeat request (reuse is possible using proto conversions in ask)
	res.MultiplyTo(2)
	assert.Assert(t, resources.Equals(res, app.GetPendingResource()), "pending resource not set as expected")
	assert.Assert(t, resources.Equals(res, partition.root.GetPendingResource()), "pending resource not set as expected on root queue")

	// the first one should be allocated
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("1st allocation did not return the correct allocation")
	}
	assert.Equal(t, objects.Allocated, result.ResultType, "allocation result type should have been allocated")

	// the second one should be reserved as the 2nd node is not scheduling
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("2nd allocation did not return the correct allocation")
	}
	// check if updated (must be after allocate call)
	assert.Equal(t, 1, len(app.GetReservations()), "allocation should have been reserved")
	assert.Equal(t, 1, len(app.GetQueue().GetReservedApps()), "queue reserved apps should be 1")
	assert.Equal(t, 1, partition.reservations, "partition reservations should be 1")

	res1, err := resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	// only one resource for alloc fits on a node
	app1 := newApplication(appID2, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app1)
	assert.NilError(t, err, "failed to add app-2 to partition")

	// required node set on ask
	ask2 := newAllocationAsk("alloc-2", appID2, res1)
	ask2.SetRequiredNode(nodeID1)
	err = app1.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-2 to app-1")

	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("1st allocation did not return the correct allocation")
	}
	assert.Equal(t, objects.Allocated, result.ResultType, "allocation result type should have been allocated")

	// earlier app (app1) reservation count should be zero
	assert.Equal(t, 0, len(app.GetReservations()), "allocation should not have been reserved")
	assert.Equal(t, 0, len(app.GetQueue().GetReservedApps()), "queue reserved apps should be 0")
	assert.Equal(t, 0, partition.reservations, "partition reservations should be 0")
}

// allocate ask request with required node having daemon set reservations
func TestRequiredNodeCancelDSReservations(t *testing.T) {
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	// override the reservation delay, and cleanup when done
	objects.SetReservationDelay(10 * time.Nanosecond)
	defer objects.SetReservationDelay(2 * time.Second)

	// turn off the second node
	node2 := partition.GetNode(nodeID2)
	node2.SetSchedulable(false)

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "7"})
	assert.NilError(t, err, "failed to create resource")

	// only one resource for alloc fits on a node
	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	ask := newAllocationAsk(allocKey, appID1, res)
	ask.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask 1 to app")
	ask = newAllocationAsk(allocKey2, appID1, res)
	ask.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask 2 to app")
	// calculate the resource size using the repeat request (reuse is possible using proto conversions in ask)
	res.MultiplyTo(2)
	assert.Assert(t, resources.Equals(res, app.GetPendingResource()), "pending resource not set as expected")
	assert.Assert(t, resources.Equals(res, partition.root.GetPendingResource()), "pending resource not set as expected on root queue")

	// the first one should be allocated
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("1st allocation did not return the correct allocation")
	}
	assert.Equal(t, objects.Allocated, result.ResultType, "allocation result type should have been allocated")

	// the second one should be reserved as the 2nd node is not scheduling
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("2nd allocation should not return allocation")
	}
	// check if updated (must be after allocate call)
	assert.Equal(t, 1, len(app.GetReservations()), "ask should have been reserved")
	assert.Equal(t, 1, len(app.GetQueue().GetReservedApps()), "queue reserved apps should be 1")
	assert.Equal(t, 1, partition.reservations, "partition reservations should be 1")

	res1, err := resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	// only one resource for alloc fits on a node
	app1 := newApplication(appID2, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app1)
	assert.NilError(t, err, "failed to add app-2 to partition")

	// required node set on ask
	ask2 := newAllocationAsk(allocKey3, appID2, res1)
	ask2.SetRequiredNode(nodeID1)
	err = app1.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-3 to app-1")

	// this is a reservation handled before we get here and we get a nil
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("3rd allocation should not return allocation")
	}
	// check the reservation count etc for each app
	assert.Equal(t, app.NodeReservedForAsk(allocKey2), nodeID1, "alloc-2 should be reserved on node-1")
	assert.Equal(t, 1, len(app.GetReservations()), "only one alloc on app-1 should have been reserved")
	assert.Equal(t, app1.NodeReservedForAsk(allocKey3), nodeID1, "alloc-3 should be reserved on node-1")
	assert.Equal(t, 1, len(app1.GetReservations()), "alloc-3 on app-2 should have been reserved")
	// both apps run in the same queue so just pick one app to get the queue
	assert.Equal(t, 2, len(app.GetQueue().GetReservedApps()), "queue reserved apps should be 2")
	assert.Equal(t, 2, partition.reservations, "partition reservations should be 2")
}

func TestRequiredNodeNotExist(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	// add app to the partition
	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	err := partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	// normal ask with node that does not exist
	var res *resources.Resource
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")
	ask := newAllocationAsk(allocKey, appID1, res)
	ask.SetRequiredNode("unknown")
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

	// try to allocate on the unknown node (handle panic if needed)
	defer func() {
		if r := recover(); r != nil {
			t.Fatal("panic on nil required node")
		}
	}()
	result := partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation should not have worked on unknown node")
	}
	assertLimits(t, getTestUserGroup(), nil)
}

// basic ds scheduling on specific node in first allocate run itself (without any need for reservation)
func TestRequiredNodeAllocation(t *testing.T) {
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result.Request.String())
	}

	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "4"})
	assert.NilError(t, err, "failed to create resource")

	// add to the partition
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	// normal ask
	ask := newAllocationAsk(allocKey, appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

	// first allocation should be app-1 and alloc-1
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not exist")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")
	assertLimits(t, getTestUserGroup(), res)

	// required node set on ask
	ask2 := newAllocationAsk(allocKey2, appID1, res)
	ask2.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-2 to app-1")

	// since node-1 available resource is larger than required ask gets allocated
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	// ensure there is no reservations
	assert.Equal(t, 0, len(app.GetReservations()), "ask should not have been reserved")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey2, "expected ask alloc-2 to be allocated")
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assertLimits(t, getTestUserGroup(), resources.Multiply(res, 2))
}

func assertPreemptedResource(t *testing.T, appSummary *objects.ApplicationSummary, memorySeconds int64, vcoresSecconds int64) {
	detailedResource := appSummary.PreemptedResource.TrackedResourceMap["UNKNOWN"]

	memValue, memPresent := detailedResource.Resources["memory"]
	vcoreValue, vcorePresent := detailedResource.Resources["vcore"]

	if memorySeconds != -1 {
		assert.Equal(t, memorySeconds, int64(memValue))
	} else {
		assert.Equal(t, memPresent, false)
	}

	if vcoresSecconds != -1 {
		assert.Equal(t, vcoresSecconds, int64(vcoreValue))
	} else {
		assert.Equal(t, vcorePresent, false)
	}
}

func TestPreemption(t *testing.T) {
	setupUGM()
	partition, app1, app2, alloc1, alloc2 := setupPreemption(t)
	defer partition.userGroupCache.Stop()

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "5"})
	assert.NilError(t, err, "failed to create resource")

	// ask 3
	ask3 := newAllocationAskPreempt(allocKey3, appID2, 1, res)
	err = app2.AddAllocationAsk(ask3)
	assert.NilError(t, err, "failed to add ask alloc-3 to app-2")

	// delay so that preemption delay passes
	// also make the delay 1 second to have a minimum non-zero resource*seconds measurement for preempted resources
	time.Sleep(time.Second)

	// third allocation should not succeed, as we are currently above capacity
	result := partition.tryAllocate()
	if result != nil {
		t.Fatal("unexpected allocation")
	}

	// alloc-2 (as it is newer) should now be marked preempted
	assert.Assert(t, !alloc1.IsPreempted(), "alloc-1 is preempted")
	assert.Assert(t, alloc2.IsPreempted(), "alloc-2 is not preempted")

	// allocation should still not do anything as we have not yet released the preempted allocation
	// but the ask should have a reservation
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("unexpected allocation")
	}

	// currently preempting resources in victim queue should be updated
	preemptingRes := partition.GetQueue("root.parent.leaf1").GetPreemptingResource()
	assert.Assert(t, resources.Equals(preemptingRes, res), "incorrect preempting resources")

	// release alloc-2
	partition.removeAllocation(&si.AllocationRelease{
		PartitionName:   "default",
		ApplicationID:   appID1,
		AllocationKey:   alloc2.GetAllocationKey(),
		TerminationType: si.TerminationType_STOPPED_BY_RM,
		Message:         "Preempted",
	})

	// currently preempting resources in victim queue should be zero
	preemptingRes = partition.GetQueue("root.parent.leaf1").GetPreemptingResource()
	assert.Assert(t, resources.IsZero(preemptingRes), "incorrect preempting resources")

	// allocation should now allocate
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("missing allocation")
	}
	assert.Equal(t, 0, len(app2.GetReservations()), "ask should not be reserved")
	assert.Equal(t, result.ResultType, objects.AllocatedReserved, "result type should be allocated from reservation")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey3, "expected ask alloc-3 to be allocated")
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10000}), getExpectedQueuesLimitsForPreemption())

	assertPreemptedResource(t, app1.GetApplicationSummary("default"), -1, 5000)

	assert.Assert(t, app2.GetApplicationSummary("default").PreemptedResource.TrackedResourceMap["UNKNOWN"] == nil)
}

// Preemption followed by a normal allocation
func TestPreemptionForRequiredNodeNormalAlloc(t *testing.T) {
	setupUGM()
	// set up the partition so we can try the real allocation
	partition, app := setupPreemptionForRequiredNode(t)
	// now try the allocation again: the normal path
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation should have returned a result")
	}
	// check if updated (must be after allocate call)
	assert.Equal(t, 0, len(app.GetReservations()), "no allocations on app should have been reserved")
	assert.Equal(t, 0, partition.reservations, "no allocations on partition should have been reserved")
}

// Preemption followed by a reserved allocation
func TestPreemptionForRequiredNodeReservedAlloc(t *testing.T) {
	setupUGM()
	// set up the partition so we can try the real allocation
	partition, app := setupPreemptionForRequiredNode(t)
	// now try the allocation again: the reserved path
	result := partition.tryReservedAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation attempt should have returned an allocation")
	}
	// check if updated (must be after allocate call)
	assert.Equal(t, 0, len(app.GetReservations()), "ask should have no longer be reserved")
	assert.Equal(t, result.ResultType, objects.AllocatedReserved, "result type is not the expected AllocatedReserved")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not be present")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey2, "expected ask alloc-2 to be allocated")
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 8000}), getExpectedQueuesLimitsForPreemption())
}

func TestPreemptionForRequiredNodeMultipleAttemptsAvoided(t *testing.T) {
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	app, testHandler := newApplicationWithHandler(appID1, "default", "root.parent.sub-leaf")
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "8"})
	assert.NilError(t, err, "failed to create resource")

	// add to the partition
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	// normal ask
	ask := newAllocationAsk(allocKey, appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

	// first allocation should be app-1 and alloc-1
	result := partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "alloc expected")
	alloc := result.Request

	// required node set on ask
	ask2 := newAllocationAsk(allocKey2, appID1, res)
	ask2.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-2 to app-1")
	partition.tryAllocate()

	// try multiple reserved allocation
	partition.tryReservedAllocate()
	partition.tryReservedAllocate()
	partition.tryReservedAllocate()
	partition.tryReservedAllocate()

	var eventCount int
	for _, event := range testHandler.GetEvents() {
		if allocRelease, ok := event.(*rmevent.RMReleaseAllocationEvent); ok {
			if allocRelease.ReleasedAllocations[0].AllocationKey == allocKey {
				eventCount++
			}
		}
	}
	assert.Equal(t, 1, eventCount)
	assert.Equal(t, true, ask2.HasTriggeredPreemption())
	assert.Equal(t, true, alloc.IsPreempted())
}

func getExpectedQueuesLimitsForPreemption() map[string]map[string]any {
	expectedQueuesMaxLimits := make(map[string]map[string]any)
	expectedQueuesMaxLimits["root"] = make(map[string]any)
	expectedQueuesMaxLimits["root.parent"] = make(map[string]any)
	expectedQueuesMaxLimits["root.parent.leaf1"] = make(map[string]any)
	expectedQueuesMaxLimits["root"][maxresources] = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 10, "vcores": 10})
	expectedQueuesMaxLimits["root.parent"][maxresources] = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5, "vcores": 5})
	expectedQueuesMaxLimits["root.parent.leaf1"][maxresources] = expectedQueuesMaxLimits["root.parent"][maxresources]
	expectedQueuesMaxLimits["root"][maxapplications] = uint64(10)
	expectedQueuesMaxLimits["root.parent"][maxapplications] = uint64(8)
	expectedQueuesMaxLimits["root.parent.leaf1"][maxapplications] = uint64(8)
	return expectedQueuesMaxLimits
}

func getExpectedQueuesLimitsForPreemptionWithRequiredNode() map[string]map[string]any {
	expectedQueuesMaxLimits := make(map[string]map[string]any)
	expectedQueuesMaxLimits["root"] = make(map[string]any)
	expectedQueuesMaxLimits["root.leaf"] = make(map[string]any)
	expectedQueuesMaxLimits["root.parent"] = make(map[string]any)
	expectedQueuesMaxLimits["root.parent.sub-leaf"] = make(map[string]any)
	expectedQueuesMaxLimits["root"][maxresources] = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 10, "vcores": 10})
	expectedQueuesMaxLimits["root.leaf"][maxresources] = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5, "vcores": 5})
	expectedQueuesMaxLimits["root.parent"][maxresources] = expectedQueuesMaxLimits["root.leaf"][maxresources]
	expectedQueuesMaxLimits["root.parent.sub-leaf"][maxresources] = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 3, "vcores": 3})
	expectedQueuesMaxLimits["root"][maxapplications] = uint64(10)
	expectedQueuesMaxLimits["root.leaf"][maxapplications] = uint64(1)
	expectedQueuesMaxLimits["root.parent"][maxapplications] = uint64(8)
	expectedQueuesMaxLimits["root.parent.sub-leaf"][maxapplications] = uint64(2)
	return expectedQueuesMaxLimits
}

// set up the partition with existing allocations so we can test preemption
func setupPreemption(t *testing.T) (*PartitionContext, *objects.Application, *objects.Application, *objects.Allocation, *objects.Allocation) {
	partition := createPreemptionQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	app1, _ := newApplicationWithHandler(appID1, "default", "root.parent.leaf1")
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "5"})
	assert.NilError(t, err, "failed to create resource")

	// add to the partition
	err = partition.AddApplication(app1)
	assert.NilError(t, err, "failed to add app-1 to partition")

	// ask 1
	ask := newAllocationAskPreempt(allocKey, appID1, 2, res)
	err = app1.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

	// first allocation should be app-1 and alloc-1
	result1 := partition.tryAllocate()
	if result1 == nil || result1.Request == nil {
		t.Fatal("result did not return any allocation")
	}
	assert.Equal(t, result1.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result1.Request.HasRelease(), "released allocation should not be present")
	assert.Equal(t, result1.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result1.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")
	assert.Equal(t, result1.NodeID, nodeID1, "expected alloc-1 on node-1")

	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 5000}), getExpectedQueuesLimitsForPreemption())

	// ask 2
	ask2 := newAllocationAskPreempt(allocKey2, appID1, 1, res)
	err = app1.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-2 to app-1")

	// second allocation should be app-1 and alloc-2
	result2 := partition.tryAllocate()
	if result2 == nil || result2.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result2.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result2.Request.HasRelease(), "released allocation should not be present")
	assert.Equal(t, result2.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result2.Request.GetAllocationKey(), allocKey2, "expected ask alloc-2 to be allocated")
	assert.Equal(t, result2.NodeID, nodeID2, "expected alloc-2 on node-2")
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10000}), getExpectedQueuesLimitsForPreemption())

	app2, _ := newApplicationWithHandler(appID2, "default", "root.parent.leaf2")

	// add to the partition
	err = partition.AddApplication(app2)
	assert.NilError(t, err, "failed to add app-1 to partition")

	return partition, app1, app2, result1.Request, result2.Request
}

// set up the partition in a state that we need for multiple tests
func setupPreemptionForRequiredNode(t *testing.T) (*PartitionContext, *objects.Application) {
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	app, testHandler := newApplicationWithHandler(appID1, "default", "root.parent.sub-leaf")
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "8"})
	assert.NilError(t, err, "failed to create resource")

	// add to the partition
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	// normal ask
	ask := newAllocationAsk(allocKey, appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

	// first allocation should be app-1 and alloc-1
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not be present")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 8000}), getExpectedQueuesLimitsForPreemptionWithRequiredNode())
	allocationKey := result.Request.GetAllocationKey()

	// required node set on ask
	ask2 := newAllocationAsk(allocKey2, appID1, res)
	ask2.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-2 to app-1")

	// since node-1 available resource is less than needed, reserve the node for alloc-2
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation attempt should not have returned an allocation")
	}
	// check if updated (must be after allocate call)
	assert.Equal(t, 1, len(app.GetReservations()), "application should have been reserved")
	assert.Equal(t, app.NodeReservedForAsk(allocKey2), nodeID1, "allocation should have been reserved on node-1")
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 8000}), getExpectedQueuesLimitsForPreemptionWithRequiredNode())

	// try through reserved scheduling cycle this should trigger preemption
	result = partition.tryReservedAllocate()
	if result != nil {
		t.Fatal("reserved allocation attempt should not have returned an allocation")
	}

	// check if there is a release event for the expected allocation
	var found bool
	for _, event := range testHandler.GetEvents() {
		if allocRelease, ok := event.(*rmevent.RMReleaseAllocationEvent); ok {
			found = allocRelease.ReleasedAllocations[0].AllocationKey == allocKey
			break
		}
	}
	assert.Assert(t, found, "release allocation event not found in list")
	// release allocation: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   partition.Name,
		ApplicationID:   appID1,
		AllocationKey:   allocationKey,
		TerminationType: si.TerminationType_PREEMPTED_BY_SCHEDULER,
	}
	releases, _ := partition.removeAllocation(release)
	assert.Equal(t, 0, len(releases), "not expecting any released allocations")
	// zero resource should be pruned
	assertUserGroupResourceMaxLimits(t, getTestUserGroup(), nil, getExpectedQueuesLimitsForPreemptionWithRequiredNode())
	return partition, app
}

func TestTryAllocateLarge(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	// override the reservation delay, and cleanup when done
	objects.SetReservationDelay(10 * time.Nanosecond)
	defer objects.SetReservationDelay(2 * time.Second)

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "100"})
	assert.NilError(t, err, "failed to create resource")

	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	// add to the partition
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	err = app.AddAllocationAsk(newAllocationAsk("alloc-1", appID1, res))
	assert.NilError(t, err, "failed to add large ask to app")
	assert.Assert(t, resources.Equals(res, app.GetPendingResource()), "pending resource not set as expected")
	result := partition.tryAllocate()
	if result != nil {
		t.Fatalf("allocation returned unexpected result: %s", result)
	}
	assert.Equal(t, 0, len(app.GetReservations()), "ask should not have been reserved")
	assertLimits(t, getTestUserGroup(), nil)
}

func TestAllocReserveNewNode(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned result: %s", result)
	}

	// override the reservation delay, and cleanup when done
	objects.SetReservationDelay(10 * time.Nanosecond)
	defer objects.SetReservationDelay(2 * time.Second)

	// turn off the second node
	node2 := partition.GetNode(nodeID2)
	node2.SetSchedulable(false)

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "8"})
	assert.NilError(t, err, "failed to create resource")

	// only one resource for alloc fits on a node
	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	ask := newAllocationAsk("alloc-1", appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask to app")
	ask2 := newAllocationAsk("alloc-2", appID1, res)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask2 to app")
	// calculate the resource size for two asks
	res.MultiplyTo(2)
	assert.Assert(t, resources.Equals(res, app.GetPendingResource()), "pending resource not set as expected")
	assert.Assert(t, resources.Equals(res, partition.root.GetPendingResource()), "pending resource not set as expected on root queue")

	// the first one should be allocated
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("1st allocation did not return the correct allocation")
	}
	assert.Equal(t, objects.Allocated, result.ResultType, "allocation result type should have been allocated")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 8000}))

	// the second one should be reserved as the 2nd node is not scheduling
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("2nd allocation did not return the correct allocation")
	}
	// check if updated (must be after allocate call)
	assert.Equal(t, 1, len(app.GetReservations()), "ask should have been reserved")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 8000}))

	// turn on 2nd node
	node2.SetSchedulable(true)
	result = partition.tryReservedAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "no result")
	assert.Equal(t, objects.AllocatedReserved, result.ResultType, "allocation result type should have been allocatedReserved")
	assert.Equal(t, "", result.ReservedNodeID, "reserved node should be reset after processing")
	assert.Equal(t, node2.NodeID, result.NodeID, "allocation should be fulfilled on new node")
	// check if all updated
	node1 := partition.GetNode(nodeID1)
	assert.Equal(t, 0, len(node1.GetReservationKeys()), "old node should have no more reservations")
	assert.Equal(t, 0, len(app.GetReservations()), "ask should have been reserved")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 16000}))
	alloc2 := node2.GetAllocation("alloc-2")
	assert.Assert(t, alloc2 != nil, "alloc was nil")
	assert.Equal(t, nodeID2, alloc2.GetNodeID(), "wrong node id")
}

func TestTryAllocateReserve(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryReservedAllocate(); result != nil {
		t.Fatalf("empty cluster reserved allocate returned allocation: %s", result)
	}

	// create a set of queues and apps: app-1 2 asks; app-2 1 ask (same size)
	// sub-leaf will have an app with 2 requests and thus more unconfirmed resources compared to leaf2
	// this should filter up in the parent and the 1st allocate should show an app-1 allocation
	// the ask with the higher priority is the second one added alloc-2 for app-1
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	err = app.AddAllocationAsk(newAllocationAsk("alloc-1", appID1, res))
	assert.NilError(t, err, "failed to add ask alloc-1 to app")

	ask := newAllocationAsk(allocKey2, appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-2 to app")
	node2 := partition.GetNode(nodeID2)
	if node2 == nil {
		t.Fatal("expected node-2 to be returned got nil")
	}
	partition.reserve(app, node2, ask)
	if app.NodeReservedForAsk(allocKey2) != nodeID2 {
		t.Fatalf("reservation failure for alloc-2 and node-2")
	}

	// first allocation should be app-1 and alloc-2
	result := partition.tryReservedAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.AllocatedReserved, "result type is not the expected allocated from reserved")
	assert.Equal(t, result.ReservedNodeID, "", "node should not be set for allocated from reserved")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not be present")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey2, "expected ask alloc-2 to be allocated")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1000}))

	// reservations should have been removed: it is in progress
	if app.NodeReservedForAsk(allocKey2) != "" {
		t.Fatalf("reservation removal failure for ask2 and node2")
	}

	// no reservations left this should return nil
	result = partition.tryReservedAllocate()
	if result != nil {
		t.Fatalf("reserved allocation should not return any allocation: %s", result)
	}
	// try non-reserved this should allocate
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not be present")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), "alloc-1", "expected ask alloc-1 to be allocated")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 2000}))

	if !resources.IsZero(partition.root.GetPendingResource()) {
		t.Fatalf("pending allocations should be set to zero")
	}
}

// tryScheduleCycle runs the steps of ClusterContext.schedule for one partition.
func tryScheduleCycle(pc *PartitionContext) *objects.AllocationResult {
	result := pc.tryReservedAllocate()
	if result == nil {
		result = pc.tryPlaceholderAllocate()
		if result == nil {
			result = pc.tryAllocate()
		}
	}
	return result
}

// Asks that can never be placed must not keep other asks out of the cluster forever.
// Two nodes with 7 of 8 GPUs free, and asks for 8 GPUs that can reserve a node but never allocate.
func TestReservationMaxTimeUnplaceableAsks(t *testing.T) {
	tests := []struct {
		name        string
		appIDs      []string
		placeholder bool
	}{
		{name: "one gang", appIDs: []string{"app-a"}, placeholder: true},
		{name: "more placeholders than nodes", appIDs: []string{"app-a", "app-b"}, placeholder: true},
		{name: "non placeholder asks", appIDs: []string{"app-a"}},
		{name: "more non placeholder asks than nodes", appIDs: []string{"app-a", "app-b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setupUGM()
			objects.SetReservationDelay(10 * time.Millisecond)
			defer objects.SetReservationDelay(2 * time.Second)
			partition, err := newPartitionContext(configs.PartitionConfig{
				Name: "test",
				Queues: []configs.QueueConfig{{
					Name:      "root",
					Parent:    true,
					SubmitACL: "*",
					Queues: []configs.QueueConfig{{
						Name:       "default",
						Properties: map[string]string{configs.ReservationMaxTime: "50ms"},
					}},
				}},
			}, rmID, nil, false)
			assert.NilError(t, err, "partition create failed")
			defer partition.userGroupCache.Stop()

			gpu := func(num resources.Quantity) *resources.Resource {
				return resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": num})
			}
			assert.NilError(t, partition.AddNode(newNodeMaxResource(nodeID1, gpu(8))))
			assert.NilError(t, partition.AddNode(newNodeMaxResource(nodeID2, gpu(8))))
			assert.NilError(t, partition.AddApplication(newApplication("in-use", "default", "root.default")))
			for key, node := range map[string]string{"in-use-1": nodeID1, "in-use-2": nodeID2} {
				_, _, err = partition.UpdateAllocation(newAllocation(key, "in-use", node, gpu(1)))
				assert.NilError(t, err, "existing allocation should have been added")
			}

			apps := make([]*objects.Application, 0, len(tt.appIDs))
			for _, appID := range tt.appIDs {
				app := newApplication(appID, "default", "root.default")
				if tt.placeholder {
					app = newApplicationTG(appID, "default", "root.default", gpu(16))
				}
				assert.NilError(t, partition.AddApplication(app))
				for _, key := range []string{appID + "-1", appID + "-2"} {
					ask := newAllocationAsk(key, appID, gpu(8))
					if tt.placeholder {
						ask = newAllocationAskTG(key, appID, "tg", gpu(8), true)
					}
					assert.NilError(t, app.AddAllocationAsk(ask))
				}
				apps = append(apps, app)
			}
			held := func() int {
				num := 0
				for _, app := range apps {
					num += len(app.GetReservations())
				}
				return num
			}

			assert.NilError(t, common.WaitForCondition(time.Millisecond, 5*time.Second, func() bool {
				tryScheduleCycle(partition)
				return held() == 2
			}), "both nodes should have been reserved")

			small := newApplication("small", "default", "root.default")
			assert.NilError(t, partition.AddApplication(small))
			assert.NilError(t, small.AddAllocationAsk(newAllocationAsk("small-1", "small", gpu(1))))
			assert.NilError(t, common.WaitForCondition(time.Millisecond, 5*time.Second, func() bool {
				result := tryScheduleCycle(partition)
				return result != nil && result.Request.GetAllocationKey() == "small-1"
			}), "ask that fits should be allocated once a reservation expired")

			// the asks keep their claim on the nodes and the partition counter must follow the cancellations
			assert.NilError(t, common.WaitForCondition(time.Millisecond, 5*time.Second, func() bool {
				tryScheduleCycle(partition)
				return held() == 2 && partition.getReservationCount() == 2
			}), "nodes should be reserved again and counted once")
		})
	}
}

// With no queue limit set the only limit is the cluster size. A full cluster recovers when the reserved node drains,
// so the shorter wait for a reservation over a limit must not apply.
func TestReservationMaxTimeFullCluster(t *testing.T) {
	setupUGM()
	objects.SetReservationDelay(10 * time.Millisecond)
	defer objects.SetReservationDelay(2 * time.Second)
	partition, err := newPartitionContext(configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{{
			Name:      "root",
			Parent:    true,
			SubmitACL: "*",
			Queues: []configs.QueueConfig{{
				Name:       "default",
				Properties: map[string]string{configs.ReservationMaxTime: "4s"},
			}},
		}},
	}, rmID, nil, false)
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	gpu := func(num resources.Quantity) *resources.Resource {
		return resources.NewResourceFromMap(map[string]resources.Quantity{"gpu": num})
	}
	assert.NilError(t, partition.AddNode(newNodeMaxResource(nodeID1, gpu(10))))
	assert.NilError(t, partition.AddNode(newNodeMaxResource(nodeID2, gpu(10))))
	assert.NilError(t, partition.AddApplication(newApplication("in-use", "default", "root.default")))
	for key, used := range map[string]resources.Quantity{nodeID1: 6, nodeID2: 7} {
		_, _, err = partition.UpdateAllocation(newAllocation("in-use-"+key, "in-use", key, gpu(used)))
		assert.NilError(t, err, "existing allocation should have been added")
	}

	big := newApplication("big", "default", "root.default")
	assert.NilError(t, partition.AddApplication(big))
	ask := newAllocationAsk("big-1", "big", gpu(5))
	assert.NilError(t, big.AddAllocationAsk(ask))
	assert.NilError(t, common.WaitForCondition(time.Millisecond, 5*time.Second, func() bool {
		tryScheduleCycle(partition)
		return big.NodeReservedForAsk("big-1") != ""
	}), "ask should have reserved a node")
	reserved := big.NodeReservedForAsk("big-1")

	// higher priority asks fill the other node, which leaves less free in the cluster than the reservation needs
	others := newApplication("others", "default", "root.default")
	assert.NilError(t, partition.AddApplication(others))
	for i := range 20 {
		assert.NilError(t, others.AddAllocationAsk(newAllocationAskAll("other-"+strconv.Itoa(i), "others", "", gpu(1), 10, false, nil)))
	}
	for start := time.Now(); time.Since(start) < 1200*time.Millisecond; time.Sleep(time.Millisecond) {
		tryScheduleCycle(partition)
	}
	assert.Equal(t, big.NodeReservedForAsk("big-1"), reserved, "reservation should still be held past a quarter of the max time")

	partition.removeAllocation(&si.AllocationRelease{
		PartitionName:   "default",
		ApplicationID:   "in-use",
		AllocationKey:   "in-use-" + reserved,
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	})
	assert.NilError(t, common.WaitForCondition(time.Millisecond, 5*time.Second, func() bool {
		tryScheduleCycle(partition)
		return ask.IsAllocated()
	}), "ask should have been allocated once the reserved node drained")
	assert.Equal(t, ask.GetNodeID(), reserved, "ask should be allocated on the reserved node")
}

func TestTryAllocateWithReserved(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if alloc := partition.tryReservedAllocate(); alloc != nil {
		t.Fatalf("empty cluster reserved allocate returned allocation: %v", alloc)
	}

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "5"})
	assert.NilError(t, err, "failed to create resource")

	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")

	ask := newAllocationAsk(allocKey, appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app")

	ask2 := newAllocationAsk(allocKey2, appID1, res)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask alloc-2 to app")

	// reserve one node: scheduling should happen on the other
	node2 := partition.GetNode(nodeID2)
	assert.Assert(t, node2 != nil, "expected node-2 to be returned got nil")
	partition.reserve(app, node2, ask)
	if app.NodeReservedForAsk(allocKey) != nodeID2 {
		t.Fatal("reservation failure for alloc-1 and node-2")
	}
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return correct an allocation")
	}
	assert.Equal(t, objects.AllocatedReserved, result.ResultType, "expected reserved allocation to be returned")
	assert.Equal(t, "", result.ReservedNodeID, "reserved node should be reset after processing")
	assert.Equal(t, 0, len(node2.GetReservationKeys()), "reservation should have been removed from node")
	assert.Equal(t, "", app.NodeReservedForAsk(allocKey), "reservation cleanup for ask on app failed")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 5000}))

	// node2 is unreserved now so the next one should allocate on the 2nd node (fair sharing)
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return correct allocation")
	}
	assert.Equal(t, objects.Allocated, result.ResultType, "expected allocated allocation to be returned")
	assert.Equal(t, node2.NodeID, result.NodeID, "expected allocation on node2 to be returned")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10000}))
}

// remove the reserved ask while allocating in flight for the ask
func TestScheduleRemoveReservedAsk(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	// override the reservation delay, and cleanup when done
	objects.SetReservationDelay(10 * time.Nanosecond)
	defer objects.SetReservationDelay(2 * time.Second)

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "4"})
	assert.NilError(t, err, "resource creation failed")
	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app app-1 to partition")
	for i := 1; i <= 4; i++ {
		ask := newAllocationAsk(fmt.Sprintf("alloc-%d", i), appID1, res)
		err = app.AddAllocationAsk(ask)
		assert.NilError(t, err, fmt.Sprintf("failed to add ask alloc-%d to app", i))
	}

	// calculate the resource size using the repeat request
	pending := resources.Multiply(res, 4)
	assert.Assert(t, resources.Equals(pending, app.GetPendingResource()), "pending resource not set as expected")

	// allocate the ask
	for i := 1; i <= 4; i++ {
		result := partition.tryAllocate()
		if result == nil || result.Request == nil || result.ResultType != objects.Allocated {
			t.Fatalf("expected allocated allocation to be returned (step %d)", i)
		}
	}
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 16000}))

	// add an asks which should reserve
	ask := newAllocationAsk("alloc-5", appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-5 to app")
	ask = newAllocationAsk("alloc-6", appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-6 to app")
	pending = resources.Multiply(res, 2)
	assert.Assert(t, resources.Equals(pending, app.GetPendingResource()), "pending resource not set as expected")
	// allocate so we get reservations
	for i := 1; i <= 2; i++ {
		result := partition.tryAllocate()
		if result != nil {
			t.Fatalf("expected reservations to be created not allocation to be returned (step %d) %s", i, result)
		}
		assert.Equal(t, len(app.GetReservations()), i, "application reservations incorrect")
	}
	assert.Equal(t, len(app.GetReservations()), 2, "application reservations should be 2")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 16000}))

	// add a node
	node := newNodeMaxResource("node-3", res)
	err = partition.AddNode(node)
	assert.NilError(t, err, "failed to add node node-3 to the partition")
	// Try to allocate one of the reservation. We go directly to the root queue not using the partition otherwise
	// we confirm before we get back in the test code and cannot remove the ask
	result := partition.root.TryReservedAllocate(partition.GetNodeIterator)
	if result == nil || result.Request == nil || result.ResultType != objects.AllocatedReserved {
		t.Fatalf("expected allocatedReserved allocation to be returned")
	}
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 20000}))

	// before confirming remove the ask: do what the scheduler does when it gets a request from a
	// shim in processAllocationReleaseByAllocationKey()
	// make sure we are counting correctly and leave the other reservation intact
	removeAskID := "alloc-5"
	if result.Request.GetAllocationKey() == "alloc-6" {
		removeAskID = "alloc-6"
	}
	released := app.RemoveAllocationAsk(removeAskID)
	assert.Equal(t, released, 1, "expected one reservations to be released")
	assert.Equal(t, len(app.GetReservations()), 1, "application reservations should be 1")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 20000}))

	// now confirm the allocation: this should not remove the reservation
	rmAlloc := partition.allocate(result)
	assert.Assert(t, rmAlloc != nil && rmAlloc.Request != nil, "no result")
	assert.Equal(t, "", rmAlloc.ReservedNodeID, "reserved node should be reset after processing")
	assert.Equal(t, len(app.GetReservations()), 1, "application reservations should be kept at 1")
	assertLimits(t, getTestUserGroup(), resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 20000}))
}

// update the config with nodes registered and make sure that the root max and guaranteed are not changed
func TestUpdateRootQueue(t *testing.T) {
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "20"})
	assert.NilError(t, err, "resource creation failed")
	assert.Assert(t, resources.Equals(res, partition.totalPartitionResource), "partition resource not set as expected")
	assert.Assert(t, resources.Equals(res, partition.root.GetMaxResource()), "root max resource not set as expected")

	conf := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues:    nil,
				Limits: []configs.Limit{
					{
						Limit: "root queue limit",
						Users: []string{
							"testuser",
						},
						Groups: []string{
							"testgroup",
						},
						MaxResources: map[string]string{
							"memory": "10",
							"vcores": "10",
						},
						MaxApplications: 2,
					},
				},
			},
		},
		PlacementRules: nil,
		Limits:         nil,
		NodeSortPolicy: configs.NodeSortingPolicy{},
	}

	err = partition.updatePartitionDetails(conf)
	assert.NilError(t, err, "partition update failed")
	// resources should not have changed
	assert.Assert(t, resources.Equals(res, partition.totalPartitionResource), "partition resource not set as expected")
	assert.Assert(t, resources.Equals(res, partition.root.GetMaxResource()), "root max resource not set as expected")
	// make sure the update went through
	assert.Equal(t, partition.GetQueue("root.leaf").CurrentState(), objects.Draining.String(), "leaf queue should have been marked for removal")
	assert.Equal(t, partition.GetQueue("root.parent").CurrentState(), objects.Draining.String(), "parent queue should have been marked for removal")

	// add new node, node 3 with 'memory' resource type
	res, err = resources.NewResourceFromConf(map[string]string{"memory": "50"})
	assert.NilError(t, err, "resource creation failed")
	err = partition.AddNode(newNodeMaxResource("node-3", res))
	assert.NilError(t, err, "test node3 add failed unexpected")

	// root max resource gets updated with 'memory' resource type
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "20", "memory": "50"})
	assert.NilError(t, err, "resource creation failed")
	assert.Assert(t, resources.Equals(res, partition.totalPartitionResource), "partition resource not set as expected")
	assert.Assert(t, resources.Equals(res, partition.root.GetMaxResource()), "root max resource not set as expected")

	// remove node, node 3. root max resource won't have 'memory' resource type and updated with less 'vcore'
	partition.removeNode("node-3")
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "20"})
	assert.NilError(t, err, "resource creation failed")
	assert.Assert(t, resources.Equals(res, partition.root.GetMaxResource()), "root max resource not set as expected")
	assert.Assert(t, resources.Equals(res, partition.totalPartitionResource), "partition resource not set as expected")
	assert.Equal(t, len(res.Resources), len(partition.root.GetMaxResource().Resources), "expected pruned resource on queue without memory set")
	assert.Equal(t, len(res.Resources), len(partition.totalPartitionResource.Resources), "expected pruned resource on partition without memory set")
	// remove node, node 2. root max resource gets updated with less 'vcores'
	partition.removeNode("node-2")
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "resource creation failed")
	assert.Assert(t, resources.Equals(res, partition.root.GetMaxResource()), "root max resource not set as expected")
	assert.Assert(t, resources.Equals(res, partition.totalPartitionResource), "partition resource not set as expected")
	assert.Equal(t, len(res.Resources), len(partition.root.GetMaxResource().Resources), "expected pruned resource on queue without memory set")
	assert.Equal(t, len(res.Resources), len(partition.totalPartitionResource.Resources), "expected pruned resource on partition without memory set")

	// remove node, node 1. root max resource should set to nil
	partition.removeNode("node-1")
	assert.Assert(t, resources.Equals(nil, partition.root.GetMaxResource()), "root max resource not set as expected")
	assert.Assert(t, partition.totalPartitionResource.IsEmpty(), "partition resource not set as expected")
}

// transition an application to completed state and wait for it to be processed into the completedApplications map
func completeApplicationAndWait(app *objects.Application, pc *PartitionContext) error {
	currentCount := len(pc.GetCompletedApplications())
	err := app.HandleApplicationEvent(objects.CompleteApplication)
	if err != nil {
		return err
	}

	err = common.WaitForCondition(10*time.Millisecond, time.Duration(1000)*time.Millisecond, func() bool {
		newCount := len(pc.GetCompletedApplications())
		return newCount == currentCount+1
	})

	return err
}

func TestCompleteApp(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	app := newApplication("completed", "default", defQueue)
	app.SetState(objects.Completing.String())
	err = partition.AddApplication(app)
	assert.NilError(t, err, "no error expected while adding the application")
	assert.Equal(t, 1, len(partition.GetApplications()), "the partition should have 1 app")
	assert.Equal(t, 0, len(partition.GetCompletedApplications()), "the partition should not have any completed apps")
	// complete the application
	err = completeApplicationAndWait(app, partition)
	assert.NilError(t, err, "the completed application should have been processed")
	assert.Equal(t, 0, len(partition.GetApplications()), "the partition should have no active app")
	assert.Equal(t, 1, len(partition.GetCompletedApplications()), "the partition should have 1 completed app")
}

// The app to queue mapping is only kept for active applications: completing or failing removes it.
func TestTerminatedAppRemovesQueueMapping(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	completed := newApplication("completed", "default", defQueue)
	failed := newApplication("failed", "default", defQueue)
	for _, app := range []*objects.Application{completed, failed} {
		err = partition.AddApplication(app)
		assert.NilError(t, err, "no error expected while adding the application")
		assert.Equal(t, app.GetQueue(), partition.appQueueMapping.GetQueueByAppId(app.ApplicationID), "mapping not set for %s", app.ApplicationID)
	}

	completed.SetState(objects.Completing.String())
	err = completeApplicationAndWait(completed, partition)
	assert.NilError(t, err, "the completed application should have been processed")
	currentCount := len(partition.GetCompletedApplications())
	failed.SetState(objects.Failing.String())
	err = failed.HandleApplicationEvent(objects.FailApplication)
	assert.NilError(t, err, "no error expected while failing the application")
	err = common.WaitForCondition(10*time.Millisecond, time.Second, func() bool {
		return len(partition.GetCompletedApplications()) == currentCount+1
	})
	assert.NilError(t, err, "the failed application should have been processed")

	for _, app := range []*objects.Application{completed, failed} {
		assert.Assert(t, partition.appQueueMapping.GetQueueByAppId(app.ApplicationID) == nil, "mapping left for %s", app.ApplicationID)
	}
}

func TestCleanupFailedApps(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	newApp1 := newApplication("newApp1", "default", defQueue)
	newApp2 := newApplication("newApp2", "default", defQueue)

	err = partition.AddApplication(newApp1)
	assert.NilError(t, err, "no error expected while adding the app")
	err = partition.AddApplication(newApp2)
	assert.NilError(t, err, "no error expected while adding the app")

	assert.Equal(t, 2, len(partition.GetApplications()), "the partition should have 2 apps")
	newApp1.SetState(objects.Expired.String())
	assert.Equal(t, 1, len(partition.getAppsByState(objects.Expired.String())), "the partition should have 1 expired apps")

	partition.cleanupExpiredApps()
	assert.Equal(t, 1, len(partition.GetApplications()), "the partition should have 1 app")
	assert.Equal(t, 0, len(partition.getAppsByState(objects.Expired.String())), "the partition should have 0 expired apps")
	assert.Assert(t, partition.appQueueMapping.GetQueueByAppId("newApp1") == nil, "expired app should have lost its queue mapping")
	assert.Assert(t, partition.appQueueMapping.GetQueueByAppId("newApp2") != nil, "active app should keep its queue mapping")
}

func TestCleanupCompletedApps(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	completedApp1 := newApplication("completedApp1", "default", defQueue)
	completedApp2 := newApplication("completedApp2", "default", defQueue)

	err = partition.AddApplication(completedApp1)
	assert.NilError(t, err, "no error expected while adding the app")
	err = partition.AddApplication(completedApp2)
	assert.NilError(t, err, "no error expected while adding the app")

	assert.Equal(t, 2, len(partition.GetApplications()), "the partition should have 2 apps")
	assert.Equal(t, 0, len(partition.GetCompletedApplications()), "the partition should have 0 completed apps")

	// complete the applications using the event system
	completedApp1.SetState(objects.Completing.String())
	err = completeApplicationAndWait(completedApp1, partition)
	assert.NilError(t, err, "the completed application should have been processed")
	completedApp2.SetState(objects.Completing.String())
	err = completeApplicationAndWait(completedApp2, partition)
	assert.NilError(t, err, "the completed application should have been processed")

	assert.Equal(t, 0, len(partition.GetApplications()), "the partition should have 0 apps")
	assert.Equal(t, 2, len(partition.GetCompletedApplications()), "the partition should have 2 completed apps")
	assert.Equal(t, 2, len(partition.getCompletedAppsByState(objects.Completed.String())), "the partition should have 2 completed apps")

	// mark the app for removal
	completedApp1.SetState(objects.Expired.String())
	assert.Equal(t, 1, len(partition.getCompletedAppsByState(objects.Expired.String())), "the partition should have 1 expired apps")
	assert.Equal(t, 1, len(partition.getCompletedAppsByState(objects.Completed.String())), "the partition should have 1 completed apps")

	partition.cleanupExpiredApps()
	assert.Equal(t, 1, len(partition.GetCompletedApplications()), "the partition should have 1 completed app")
	assert.Equal(t, 0, len(partition.getCompletedAppsByState(objects.Expired.String())), "the partition should have 0 expired apps")
}

func TestCleanupRejectedApps(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	rejectedApp := newApplication("new", "default", defQueue)
	rejectedMessage := fmt.Sprintf("Failed to place application %s: application rejected: no placement rule matched", rejectedApp.ApplicationID)

	partition.AddRejectedApplication(rejectedApp, rejectedMessage)
	cloneRejectedApp := partition.getRejectedApplication(rejectedApp.ApplicationID)
	assert.Equal(t, rejectedApp, cloneRejectedApp)
	assert.Equal(t, partition.rejectedApplications[rejectedApp.ApplicationID], cloneRejectedApp)
	assert.Equal(t, cloneRejectedApp.GetRejectedMessage(), rejectedMessage)
	assert.Equal(t, cloneRejectedApp.CurrentState(), objects.Rejected.String())
	assert.Assert(t, !cloneRejectedApp.FinishedTime().IsZero())

	assert.Equal(t, 1, len(partition.rejectedApplications), "the rejectedApplications of the partition should have 1 app")
	assert.Equal(t, 1, len(partition.getRejectedAppsByState(objects.Rejected.String())), "the partition should have 1 rejected app")
	rejectedApp.SetState(objects.Expired.String())
	assert.Equal(t, 0, len(partition.getRejectedAppsByState(objects.Rejected.String())), "the partition should have 0 rejected app")

	partition.cleanupExpiredApps()
	assert.Equal(t, 0, len(partition.rejectedApplications), "the partition should not have app")
	assert.Assert(t, partition.getRejectedApplication(rejectedApp.ApplicationID) == nil, "rejected application should have been deleted")
	assert.Equal(t, 0, len(partition.getRejectedAppsByState(objects.Expired.String())), "the partition should have 0 expired app")
}

func TestAddRejectedApplicationConcurrent(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	var wg sync.WaitGroup
	numGoroutines := 20
	appsPerGoroutine := 10
	start := make(chan struct{})

	// Concurrent Writers
	for i := range numGoroutines {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start
			for j := range appsPerGoroutine {
				appID := fmt.Sprintf("app-%d-%d", workerID, j)
				app := newApplication(appID, "default", defQueue)
				partition.AddRejectedApplication(app, "rejected reason")
			}
		}(i)
	}

	// Concurrent Readers
	for i := range numGoroutines {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start
			for j := range appsPerGoroutine {
				_ = partition.GetRejectedApplications()
				appID := fmt.Sprintf("app-%d-%d", workerID, j)
				_ = partition.getRejectedApplication(appID)
				_ = partition.getRejectedAppsByState(objects.Rejected.String())
			}
		}(i)
	}

	close(start)
	wg.Wait()
	assert.Equal(t, numGoroutines*appsPerGoroutine, len(partition.GetRejectedApplications()), "all rejected applications should be tracked")
}

func TestAddRejectedApplicationConcurrentWithCleanup(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	var wg sync.WaitGroup
	numGoroutines := 20
	appsPerGoroutine := 10
	start := make(chan struct{})

	// Concurrent Writers
	for i := range numGoroutines {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start
			for j := range appsPerGoroutine {
				appID := fmt.Sprintf("cleanup-app-%d-%d", workerID, j)
				app := newApplication(appID, "default", defQueue)
				partition.AddRejectedApplication(app, "rejected reason")
				if j%2 == 0 {
					app.SetState(objects.Expired.String())
				}
			}
		}(i)
	}

	// Concurrent Cleaners and Readers
	for range numGoroutines {
		wg.Go(func() {
			<-start
			for range appsPerGoroutine {
				partition.cleanupExpiredApps()
				_ = partition.GetRejectedApplications()
				_ = partition.getRejectedAppsByState(objects.Expired.String())
				_ = partition.getRejectedAppsByState(objects.Rejected.String())
			}
		})
	}

	close(start)
	wg.Wait()
	partition.cleanupExpiredApps()
	assert.Equal(t, 0, len(partition.getRejectedAppsByState(objects.Expired.String())), "no expired apps should remain after cleanup")
}

func TestAddRejectedApplicationDuplicate(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	var wg sync.WaitGroup
	numGoroutines := 20
	appID := "duplicate-app"
	start := make(chan struct{})

	for range numGoroutines {
		wg.Go(func() {
			<-start
			app := newApplication(appID, "default", defQueue)
			partition.AddRejectedApplication(app, "duplicate rejected reason")
		})
	}

	close(start)
	wg.Wait()
	assert.Equal(t, 1, len(partition.GetRejectedApplications()), "duplicate rejected app should only have 1 entry")
}

func TestUpdateNode(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "test partition create failed with error")
	defer partition.userGroupCache.Stop()

	newRes, err := resources.NewResourceFromConf(map[string]string{"memory": "400M", "vcore": "30"})
	assert.NilError(t, err, "failed to create resource")

	err = partition.AddNode(newNodeMaxResource("test", newRes))
	assert.NilError(t, err, "test node add failed unexpected")
	assert.Equal(t, 1, partition.nodes.GetNodeCount(), "node list not correct")

	if !resources.Equals(newRes, partition.GetTotalPartitionResource()) {
		t.Errorf("Expected partition resource %s, doesn't match with actual partition resource %s", newRes, partition.GetTotalPartitionResource())
	}

	// delta resource for a node with mem as 450 and vcores as 40 (both mem and vcores has increased)
	delta, err := resources.NewResourceFromConf(map[string]string{"memory": "50M", "vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	partition.updatePartitionResource(delta)

	expectedRes, err := resources.NewResourceFromConf(map[string]string{"memory": "450M", "vcore": "40"})
	assert.NilError(t, err, "failed to create resource")

	if !resources.Equals(expectedRes, partition.GetTotalPartitionResource()) {
		t.Errorf("Expected partition resource %s, doesn't match with actual partition resource %s", expectedRes, partition.GetTotalPartitionResource())
	}

	// delta resource for a node with mem as 400 and vcores as 30 (both mem and vcores has decreased)
	delta = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": -50000000, "vcore": -10000})
	partition.updatePartitionResource(delta)

	expectedRes, err = resources.NewResourceFromConf(map[string]string{"memory": "400M", "vcore": "30"})
	assert.NilError(t, err, "failed to create resource")

	if !resources.Equals(expectedRes, partition.GetTotalPartitionResource()) {
		t.Errorf("Expected partition resource %s, doesn't match with actual partition resource %s", expectedRes, partition.GetTotalPartitionResource())
	}

	// delta resource for a node with mem as 450 and vcores as 10 (mem has increased but vcores has decreased)
	delta = resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 50000000, "vcore": -20000})
	partition.updatePartitionResource(delta)

	expectedRes, err = resources.NewResourceFromConf(map[string]string{"memory": "450M", "vcore": "10"})
	assert.NilError(t, err, "failed to create resource")

	if !resources.Equals(expectedRes, partition.GetTotalPartitionResource()) {
		t.Errorf("Expected partition resource %s, doesn't match with actual partition resource %s", expectedRes, partition.GetTotalPartitionResource())
	}

	// clear out and make sure it is pruned
	delta = resources.Multiply(expectedRes, -1)
	partition.updatePartitionResource(delta)
	assert.Assert(t, partition.GetTotalPartitionResource().IsEmpty())
}

func tgApp(t *testing.T) *objects.Application {
	tgRes, err := resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	tags := map[string]string{
		siCommon.AppTagNamespaceResourceGuaranteed: "{\"resources\":{\"vcore\":{\"value\":111}}}",
		siCommon.AppTagNamespaceResourceQuota:      "{\"resources\":{\"vcore\":{\"value\":2222}}}",
		siCommon.AppTagNamespaceResourceMaxApps:    "1",
	}
	return newApplicationTGTags(appID1, "default", "root.limited", tgRes, tags)
}

func TestAddTGApplication_NotFit(t *testing.T) {
	limit := map[string]string{"vcore": "1"}
	partition, err := newLimitedPartition(limit)
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add an app with TG that does not fit in the queue
	err = partition.AddApplication(tgApp(t))
	if err == nil {
		t.Error("app-1 should be rejected due to TG request")
	}
	queue := partition.GetQueue("root.limited")
	assert.Assert(t, resources.Equals(queue.GetMaxResource(), resources.NewResourceFromMap(map[string]resources.Quantity{
		"vcore": 1000,
	})), "max resource changed unexpectedly")
	assert.Assert(t, queue.GetGuaranteedResource() == nil)
	assert.Equal(t, queue.GetMaxApps(), uint64(2), "max running apps should be 2")
}

func TestAddTGApplication_Fit(t *testing.T) {
	// add an app with TG that does fit in the queue
	limit := map[string]string{"vcore": "100"}
	partition, err := newLimitedPartition(limit)
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	app := tgApp(t)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	assert.Equal(t, partition.getApplication(appID1), app, "partition failed to add app incorrect app returned")
	queue := partition.GetQueue("root.limited")
	assert.Assert(t, resources.Equals(queue.GetMaxResource(), resources.NewResourceFromMap(map[string]resources.Quantity{
		"vcore": 100000,
	})), "max resource changed unexpectedly")
	assert.Assert(t, queue.GetGuaranteedResource() == nil)
	assert.Equal(t, queue.GetMaxApps(), uint64(2), "max running apps should be 2")
}

func TestAddTGApplication_OtherLimit(t *testing.T) {
	// add an app with TG that does fit in the queue as the resource is not limited in the queue
	limit := map[string]string{"second": "100"}
	partition, err := newLimitedPartition(limit)
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	app := tgApp(t)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	assert.Equal(t, partition.getApplication(appID1), app, "partition failed to add app incorrect app returned")
	queue := partition.GetQueue("root.limited")
	assert.Assert(t, resources.Equals(queue.GetMaxResource(), resources.NewResourceFromMap(map[string]resources.Quantity{
		"second": 100,
	})), "max resource changed unexpectedly")
	assert.Assert(t, queue.GetGuaranteedResource() == nil)
	assert.Equal(t, queue.GetMaxApps(), uint64(2), "max running apps should be 2")
}

func TestAddTGAppDynamic(t *testing.T) {
	partition, err := newPlacementPartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add an app with TG that does fit in the dynamic queue (no limit)
	var tgRes *resources.Resource
	tgRes, err = resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	tags := map[string]string{"taskqueue": "unlimited"}
	app := newApplicationTGTags(appID1, "default", "unknown", tgRes, tags)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	assert.Equal(t, app.GetQueuePath(), "root.unlimited", "app-1 not placed in expected queue")

	jsonMaxRes := "{\"resources\":{\"vcore\":{\"value\":10000}}}"
	tags = map[string]string{
		"taskqueue":                             "same",
		siCommon.AppTagNamespaceResourceQuota:   jsonMaxRes,
		siCommon.AppTagNamespaceResourceMaxApps: "1",
	}
	app = newApplicationTGTags(appID2, "default", "unknown", tgRes, tags)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-2 should have been added to the partition")
	assert.Equal(t, partition.getApplication(appID2), app, "partition failed to add app incorrect app returned")
	assert.Equal(t, app.GetQueuePath(), "root.same", "app-2 not placed in expected queue")
	queue := partition.GetQueue("root.same")
	assert.Assert(t, queue.GetGuaranteedResource() == nil, "guaranteed resource should be unset")
	maxRes := queue.GetMaxResource()
	assert.Assert(t, maxRes != nil, "maximum resource should have been set")
	assert.Assert(t, resources.Equals(maxRes, resources.NewResourceFromMap(map[string]resources.Quantity{
		"vcore": 10000,
	})), "max resource set on the queue does not match the JSON tag")
	assert.Equal(t, queue.GetMaxApps(), uint64(1), "max running apps should be 1")

	jsonMaxRes = "{\"resources\":{\"vcore\":{\"value\":1000}}}"
	jsonGuaranteedRes := "{\"resources\":{\"vcore\":{\"value\":111}}}"
	tags = map[string]string{
		"taskqueue":                                "smaller",
		siCommon.AppTagNamespaceResourceQuota:      jsonMaxRes,
		siCommon.AppTagNamespaceResourceGuaranteed: jsonGuaranteedRes,
		siCommon.AppTagNamespaceResourceMaxApps:    "1",
	}
	app = newApplicationTGTags(appID3, "default", "unknown", tgRes, tags)
	err = partition.AddApplication(app)
	if err == nil {
		t.Error("app-3 should not have been added to the partition: TG & dynamic limit")
	}
	if partition.getApplication(appID3) != nil {
		t.Fatal("partition added app incorrectly should have failed")
	}
	queue = partition.GetQueue("root.smaller")
	if queue == nil {
		t.Fatal("queue should have been added, even if app failed")
	}
	maxRes = queue.GetMaxResource()
	assert.Assert(t, maxRes != nil, "maximum resource should have been set")
	assert.Assert(t, resources.Equals(maxRes, resources.NewResourceFromMap(map[string]resources.Quantity{
		"vcore": 1000,
	})), "max resource set on the queue does not match the JSON tag")
	guaranteedRes := queue.GetGuaranteedResource()
	assert.Assert(t, guaranteedRes != nil, "guaranteed resource should have been set")
	assert.Assert(t, resources.Equals(guaranteedRes, resources.NewResourceFromMap(map[string]resources.Quantity{
		"vcore": 111,
	})), "guaranteed resource set on the queue does not match the JSON tag")
	assert.Equal(t, queue.GetMaxApps(), uint64(1), "max running apps should be 1")
}

func TestPlaceholderSmallerThanReal(t *testing.T) {
	setupUGM()

	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	tgRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "second": 5})
	phRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2, "second": 2})

	// add node to allow allocation
	node := setupNode(t, nodeID1, partition, tgRes)

	// add the app with placeholder request
	app := newApplicationTG(appID1, "default", "root.default", tgRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// add an ask for a placeholder and allocate
	ask := newAllocationAskTG(phID, appID1, taskGroup, phRes, true)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app")
	assertPlaceholderData(t, app, 1, 0, 0)

	// try to allocate a placeholder via normal allocate
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected placeholder ph-1 to be allocated")
	}
	assert.Equal(t, phID, result.Request.GetAllocationKey(), "expected allocation of ph-1 to be returned")
	assert.Assert(t, resources.Equals(phRes, app.GetQueue().GetAllocatedResource()), "placeholder size should be allocated on queue")
	assert.Assert(t, resources.Equals(phRes, node.GetAllocatedResource()), "placeholder size should be allocated on node")
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "placeholder allocation should be registered on the partition")
	assertLimits(t, getTestUserGroup(), phRes)

	// add an ask which is larger than the placeholder
	ask = newAllocationAskTG(allocKey, appID1, taskGroup, tgRes, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app with correct TG")
	// allocate should trigger release of placeholder nothing else
	if partition.tryPlaceholderAllocate() != nil {
		t.Fatal("allocation should not have matched placeholder")
	}
	assert.Assert(t, result.Request.IsReleased(), "placeholder should be released")
	assertLimits(t, getTestUserGroup(), phRes)

	// release placeholder: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   partition.Name,
		ApplicationID:   appID1,
		AllocationKey:   result.Request.GetAllocationKey(),
		TerminationType: si.TerminationType_TIMEOUT,
	}
	assert.Equal(t, 1, partition.getPhAllocationCount(), "ph should be registered")

	released, _ := partition.removeAllocation(release)
	assert.Equal(t, 0, partition.getPhAllocationCount(), "ph should not be registered")
	assertPlaceholderData(t, app, 1, 1, 0)

	assert.Equal(t, 0, len(released), "expected no releases")
	assert.Assert(t, resources.IsZero(node.GetAllocatedResource()), "nothing should be allocated on node")
	assert.Assert(t, resources.IsZero(app.GetQueue().GetAllocatedResource()), "nothing should be allocated on queue")
	assert.Equal(t, 0, partition.GetTotalAllocationCount(), "no allocation should be registered on the partition")
	// zero resource should be pruned
	assertLimits(t, getTestUserGroup(), nil)
}

// one real allocation should trigger cleanup of all placeholders
func TestPlaceholderSmallerMulti(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	phCount := 5
	phRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2, "second": 2})
	tgRes := resources.Multiply(phRes, int64(phCount))

	// add node to allow allocation
	node := setupNode(t, nodeID1, partition, tgRes)

	// add the app with placeholder request
	app := newApplicationTG(appID1, "default", "root.default", tgRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	phs := make(map[string]*objects.Allocation, phCount)
	for i := range phCount {
		// add an ask for a placeholder and allocate
		id := "ph-" + strconv.Itoa(i)
		ask := newAllocationAskTG(id, appID1, taskGroup, phRes, true)
		err = app.AddAllocationAsk(ask)
		assert.NilError(t, err, "failed to add placeholder ask %s to app", id)
		// try to allocate a placeholder via normal allocate
		result := partition.tryAllocate()
		if result == nil || result.Request == nil {
			t.Fatalf("expected placeholder %s to be allocated", id)
		}
		assert.Equal(t, id, result.Request.GetAllocationKey(), "expected allocation of %s to be returned", id)
		phs[id] = result.Request
	}
	assertPlaceholderData(t, app, int64(phCount), 0, 0)

	assert.Assert(t, resources.Equals(tgRes, app.GetQueue().GetAllocatedResource()), "all placeholders should be allocated on queue")
	assert.Assert(t, resources.Equals(tgRes, node.GetAllocatedResource()), "all placeholders should be allocated on node")
	assert.Equal(t, phCount, partition.GetTotalAllocationCount(), "placeholder allocation should be counted as normal allocations on the partition")
	assert.Equal(t, phCount, partition.getPhAllocationCount(), "placeholder allocation should be counted as placeholders on the partition")
	assertLimits(t, getTestUserGroup(), tgRes)

	// add an ask which is larger than the placeholder
	ask := newAllocationAskTG(allocKey, appID1, taskGroup, tgRes, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app with correct TG")
	// allocate should trigger release of placeholder nothing else
	if partition.tryPlaceholderAllocate() != nil {
		t.Fatal("allocation should not have matched placeholder")
	}
	for id, ph := range phs {
		assert.Assert(t, ph.IsReleased(), "placeholder %s should be released", id)
	}
	assertLimits(t, getTestUserGroup(), tgRes)

	// release placeholders: do what the context would do after the shim processing
	for id, ph := range phs {
		assert.Assert(t, ph.IsReleased(), "placeholder %s should be released", id)
		release := &si.AllocationRelease{
			PartitionName:   partition.Name,
			ApplicationID:   appID1,
			AllocationKey:   ph.GetAllocationKey(),
			TerminationType: si.TerminationType_TIMEOUT,
		}
		released, _ := partition.removeAllocation(release)
		assert.Equal(t, 0, len(released), "expected no releases")
	}
	// check the tracking details for the placeholders
	assertPlaceholderData(t, app, int64(phCount), int64(phCount), 0)

	assert.Assert(t, resources.IsZero(node.GetAllocatedResource()), "nothing should be allocated on node")
	assert.Assert(t, resources.IsZero(app.GetQueue().GetAllocatedResource()), "nothing should be allocated on queue")
	assert.Equal(t, 0, partition.GetTotalAllocationCount(), "no allocation should be registered on the partition")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "no placeholder allocation should be on the partition")
	assertLimits(t, getTestUserGroup(), nil)
}

func TestPlaceholderBiggerThanReal(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	if result := partition.tryPlaceholderAllocate(); result != nil {
		t.Fatalf("empty cluster placeholder allocate returned allocation: %s", result)
	}

	tgRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 5, "second": 5})
	phRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2, "second": 2})
	smallRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1, "second": 1})

	// add node to allow allocation
	node := setupNode(t, nodeID1, partition, tgRes)

	// add the app with placeholder request
	app := newApplicationTG(appID1, "default", "root.default", tgRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// add an ask for a placeholder and allocate
	ask := newAllocationAskTG(phID, appID1, taskGroup, phRes, true)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app")
	// try to allocate a placeholder via normal allocate
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected placeholder ph-1 to be allocated")
	}
	assertPlaceholderData(t, app, 1, 0, 0)

	assert.Equal(t, phID, result.Request.GetAllocationKey(), "expected allocation of ph-1 to be returned")
	assert.Assert(t, resources.Equals(phRes, app.GetQueue().GetAllocatedResource()), "placeholder size should be allocated on queue")
	assert.Assert(t, resources.Equals(phRes, node.GetAllocatedResource()), "placeholder size should be allocated on node")
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "placeholder allocation should be registered on the partition")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder allocation should be registered")
	assertLimits(t, getTestUserGroup(), phRes)

	// add a new ask with smaller request and allocate
	ask = newAllocationAskTG(allocKey, appID1, taskGroup, smallRes, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app with correct TG")
	result2 := partition.tryPlaceholderAllocate()
	if result2 == nil || result2.Request == nil {
		t.Fatal("allocation should have matched placeholder")
	}
	assert.Equal(t, objects.Replaced, result2.ResultType, "expected replacement result type to be returned")
	assert.Check(t, result2.Request.HasRelease(), "placeholder should have been linked")
	// no updates yet on queue and node
	assert.Assert(t, resources.Equals(phRes, app.GetQueue().GetAllocatedResource()), "placeholder size should still be allocated on queue")
	assert.Assert(t, resources.Equals(phRes, node.GetAllocatedResource()), "placeholder size should still be allocated on node")
	assertLimits(t, getTestUserGroup(), phRes)
	result2.Request.SetNodeID(result2.NodeID)

	// replace the placeholder: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   partition.Name,
		ApplicationID:   appID1,
		AllocationKey:   result.Request.GetAllocationKey(),
		TerminationType: si.TerminationType_PLACEHOLDER_REPLACED,
	}
	released, confirmed := partition.removeAllocation(release)
	assert.Equal(t, 0, len(released), "no allocation should be released")
	if confirmed == nil {
		t.Fatal("one allocation should be confirmed")
	}
	assertPlaceholderData(t, app, 1, 0, 1)

	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "real allocation should be registered on the partition")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "no placeholder allocation should be registered")
	assert.Assert(t, resources.Equals(smallRes, app.GetQueue().GetAllocatedResource()), "real size should be allocated on queue")
	assert.Assert(t, resources.Equals(smallRes, node.GetAllocatedResource()), "real size should be allocated on node")
	assert.Assert(t, !app.IsCompleting(), "application with allocation should not be in COMPLETING state")
	assertLimits(t, getTestUserGroup(), smallRes)
}

func TestPlaceholderMatch(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	tgRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "second": 10})
	phRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2, "second": 2})

	// add node to allow allocation
	setupNode(t, nodeID1, partition, tgRes)

	// add the app with placeholder request
	app := newApplicationTG(appID1, "default", "root.default", tgRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// add an ask for a placeholder and allocate
	ask := newAllocationAskTG(phID, appID1, taskGroup, phRes, true)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app")
	assertPlaceholderData(t, app, 1, 0, 0)
	// try to allocate a placeholder via normal allocate
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected placeholder ph-1 to be allocated")
	}
	phAllocationKey := result.Request.GetAllocationKey()
	assert.Equal(t, phID, phAllocationKey, "expected allocation of ph-1 to be returned")
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "placeholder allocation should be registered as allocation")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder allocation should be registered")
	assertLimits(t, getTestUserGroup(), phRes)

	// add a new ask with an unknown task group (should allocate directly)
	ask = newAllocationAskTG(allocKey, appID1, "unknown", phRes, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-2 to app")
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected ask to be allocated (unmatched task group)")
	}
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "allocations should be registered: ph + normal")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder allocation should be registered")
	assert.Equal(t, allocKey, result.Request.GetAllocationKey(), "expected allocation of alloc-1 to be returned")
	assertPlaceholderData(t, app, 1, 0, 0)
	assertLimits(t, getTestUserGroup(), resources.Multiply(phRes, 2))

	// add a new ask the same task group as the placeholder
	ask = newAllocationAskTG(allocKey2, appID1, taskGroup, phRes, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-2 to app")
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("expected ask not to be allocated (matched task group)")
	}
	assertPlaceholderData(t, app, 1, 0, 0)
	assertLimits(t, getTestUserGroup(), resources.Multiply(phRes, 2))

	// replace the placeholder should work
	result = partition.tryPlaceholderAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation should have matched placeholder")
	}
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "allocations should be registered: ph + normal")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder allocation should be registered")
	assert.Equal(t, allocKey2, result.Request.GetAllocationKey(), "expected allocation of alloc-2 to be returned")
	assertPlaceholderData(t, app, 1, 0, 0)

	// release placeholder: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   appID1,
		AllocationKey:   phAllocationKey,
		TerminationType: si.TerminationType_PLACEHOLDER_REPLACED,
	}
	released, confirmed := partition.removeAllocation(release)
	assert.Equal(t, len(released), 0, "not expecting any released allocations")
	if confirmed == nil {
		t.Fatal("confirmed allocation should not be nil")
	}
	assertPlaceholderData(t, app, 1, 0, 1)
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "two allocations should be registered")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "no placeholder allocation should be registered")
	assertLimits(t, getTestUserGroup(), resources.Multiply(phRes, 2))

	// add a new ask the same task group as the placeholder
	// all placeholders are used so direct allocation is expected
	ask = newAllocationAskTG("no_ph_used", appID1, taskGroup, phRes, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask no_ph_used to app")
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected ask to be allocated no placeholders left")
	}
	assertLimits(t, getTestUserGroup(), resources.Multiply(phRes, 3))
	assert.Equal(t, 3, partition.GetTotalAllocationCount(), "three allocations should be registered")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "no placeholder allocation should be registered")
	assertPlaceholderData(t, app, 1, 0, 1)
}

func TestPreemptedPlaceholderSkip(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	tgRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10, "second": 10})
	phRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2, "second": 2})

	// add node to allow allocation
	setupNode(t, nodeID1, partition, tgRes)

	// add the app with placeholder request
	app := newApplicationTG(appID1, "default", "root.default", tgRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// add an ask for a placeholder and allocate
	ask := newAllocationAskTG(phID, appID1, taskGroup, phRes, true)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app")
	assertPlaceholderData(t, app, 1, 0, 0)
	// try to allocate a placeholder via normal allocate
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected placeholder ph-1 to be allocated")
	}
	ph := result.Request
	phAllocationKey := result.Request.GetAllocationKey()
	assert.Equal(t, phID, phAllocationKey, "expected allocation of ph-1 to be returned")
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "placeholder allocation should be registered as allocation")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder allocation should be registered")

	// add a new ask the same task group as the placeholder
	ask = newAllocationAskTG(allocKey, appID1, taskGroup, phRes, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app")
	alloc := partition.tryAllocate()
	if alloc != nil {
		t.Fatal("expected ask not to be allocated (matched task group)")
	}

	// mark the placeholder as preempted (shortcut not interested in usage accounting etc.)
	err = ph.MarkPreempted()
	assert.NilError(t, err, "failed to mark preempted placeholder")

	// replace the placeholder should NOT work
	result = partition.tryPlaceholderAllocate()
	if result != nil {
		t.Fatal("allocation should not have matched placeholder")
	}

	// release placeholder: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   appID1,
		AllocationKey:   phAllocationKey,
		TerminationType: si.TerminationType_PREEMPTED_BY_SCHEDULER,
	}
	released, confirmed := partition.removeAllocation(release)
	assert.Equal(t, len(released), 0, "expecting no released allocation")
	if confirmed != nil {
		t.Fatal("confirmed allocation should be nil")
	}
	// preemption shows as timedout
	assertPlaceholderData(t, app, 1, 1, 0)
	assert.Equal(t, 0, partition.GetTotalAllocationCount(), "no allocation should be registered")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "no placeholder allocation should be registered")

	// normal allocate should work as we have no placeholders left
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected ask to be allocated (no placeholder left)")
	}
	assert.Equal(t, allocKey, result.Request.GetAllocationKey(), "expected allocation of alloc-1 to be returned")
	// no change is the placeholder tracking
	assertPlaceholderData(t, app, 1, 1, 0)
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "allocation should be registered as allocation")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "placeholder allocation should be registered")
}

// simple direct replace with one node
//
//nolint:funlen
func TestTryPlaceholderAllocate(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	if result := partition.tryPlaceholderAllocate(); result != nil {
		t.Fatalf("empty cluster placeholder allocate returned allocation: %s", result)
	}

	var tgRes, res *resources.Resource
	tgRes, err = resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	// add node to allow allocation
	node := setupNode(t, nodeID1, partition, tgRes)

	// add the app with placeholder request
	app := newApplicationTG(appID1, "default", "root.default", tgRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// add an ask for a placeholder and allocate
	ask := newAllocationAskTG(phID, appID1, taskGroup, res, true)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app")
	assertPlaceholderData(t, app, 1, 0, 0)

	// try to allocate placeholder should just return
	result := partition.tryPlaceholderAllocate()
	if result != nil {
		t.Fatalf("placeholder ask should not be allocated: %s", result)
	}
	assertLimits(t, getTestUserGroup(), nil)
	// try to allocate a placeholder via normal allocate
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected first placeholder to be allocated")
	}
	assert.Equal(t, node.GetAllocation(result.Request.GetAllocationKey()), result.Request, "placeholder allocation not found on node")
	assert.Assert(t, result.Request.IsPlaceholder(), "placeholder alloc should return a placeholder allocation")
	assert.Equal(t, result.ResultType, objects.Allocated, "placeholder alloc should return an allocated result")
	if !resources.Equals(app.GetPlaceholderResource(), res) {
		t.Fatalf("placeholder allocation not updated as expected: got %s, expected %s", app.GetPlaceholderResource(), res)
	}
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "placeholder allocation should be counted as alloc")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder allocation should be registered")
	assertLimits(t, getTestUserGroup(), res)
	// add a second ph ask and run it again it should not match the already allocated placeholder
	ask = newAllocationAskTG("ph-2", appID1, taskGroup, res, true)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-2 to app")
	assertPlaceholderData(t, app, 2, 0, 0)

	// try to allocate placeholder should just return
	result = partition.tryPlaceholderAllocate()
	if result != nil {
		t.Fatalf("placeholder ask should not be allocated: %s", result)
	}
	assertLimits(t, getTestUserGroup(), res)
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected 2nd placeholder to be allocated")
	}
	assert.Equal(t, node.GetAllocation(result.Request.GetAllocationKey()), result.Request, "placeholder allocation 2 not found on node")
	if !resources.Equals(app.GetPlaceholderResource(), resources.Multiply(res, 2)) {
		t.Fatalf("placeholder allocation not updated as expected: got %s, expected %s", app.GetPlaceholderResource(), resources.Multiply(res, 2))
	}
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "placeholder allocation should be counted as alloc")
	assert.Equal(t, 2, partition.getPhAllocationCount(), "placeholder allocation should be registered")
	assertLimits(t, getTestUserGroup(), resources.Multiply(res, 2))

	// not mapping to the same taskgroup should not do anything
	ask = newAllocationAskTG(allocKey, appID1, "tg-unk", res, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app")
	result = partition.tryPlaceholderAllocate()
	if result != nil {
		t.Fatalf("allocation should not have matched placeholder: %s", result)
	}
	assertLimits(t, getTestUserGroup(), resources.Multiply(res, 2))

	// add an ask with the TG
	ask = newAllocationAskTG(allocKey2, appID1, taskGroup, res, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-2 to app with correct TG")
	result = partition.tryPlaceholderAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation should have matched placeholder")
	}
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "placeholder replacement should not be counted as alloc")
	assert.Equal(t, 2, partition.getPhAllocationCount(), "placeholder allocation should be registered")
	assert.Equal(t, result.ResultType, objects.Replaced, "result type is not the expected allocated replaced")
	assert.Check(t, result.Request.HasRelease(), "released allocation should be present")
	assertLimits(t, getTestUserGroup(), resources.Multiply(res, 2))
	phAllocationKey := result.Request.GetRelease().GetAllocationKey()
	// placeholder is not released until confirmed by the shim
	if !resources.Equals(app.GetPlaceholderResource(), resources.Multiply(res, 2)) {
		t.Fatalf("placeholder allocation not updated as expected: got %s, expected %s", app.GetPlaceholderResource(), resources.Multiply(res, 2))
	}
	assert.Assert(t, resources.IsZero(app.GetAllocatedResource()), "allocated resources should still be zero")
	// release placeholder: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   appID1,
		AllocationKey:   phAllocationKey,
		TerminationType: si.TerminationType_PLACEHOLDER_REPLACED,
	}
	released, confirmed := partition.removeAllocation(release)
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "still should have 2 allocation after 1 placeholder release")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder allocation should be removed")
	assert.Equal(t, len(released), 0, "not expecting any released allocations")
	if confirmed == nil {
		t.Fatal("confirmed allocation should not be nil")
	}
	assert.Equal(t, confirmed.GetAllocationKey(), result.Request.GetAllocationKey(), "confirmed allocation has unexpected AllocationKey")
	if !resources.Equals(app.GetPlaceholderResource(), res) {
		t.Fatalf("placeholder allocations not updated as expected: got %s, expected %s", app.GetPlaceholderResource(), res)
	}
	if !resources.Equals(app.GetAllocatedResource(), res) {
		t.Fatalf("allocations not updated as expected: got %s, expected %s", app.GetAllocatedResource(), res)
	}
	assertPlaceholderData(t, app, 2, 0, 1)

	assertLimits(t, getTestUserGroup(), resources.Multiply(res, 2))
}

// The failure is triggered by the predicate plugin and is hidden in the alloc handling
func TestFailReplacePlaceholder(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	if result := partition.tryPlaceholderAllocate(); result != nil {
		t.Fatalf("empty cluster placeholder allocate returned allocation: %s", result)
	}
	// plugin to let the pre-check fail on node-1 only, means we cannot replace the placeholder
	plugin := mock.NewPredicatePlugin(false, false, map[string]int{nodeID1: 0, nodeID2: 1})
	plugins.RegisterSchedulerPlugin(plugin)
	defer plugins.UnregisterSchedulerPlugins()
	var tgRes, res *resources.Resource
	tgRes, err = resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	// add node to allow allocation
	node := setupNode(t, nodeID1, partition, tgRes)

	// add the app with placeholder request
	app := newApplicationTG(appID1, "default", "root.default", tgRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// add an ask for a placeholder and allocate
	ask := newAllocationAskTG(phID, appID1, taskGroup, res, true)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app")
	assertPlaceholderData(t, app, 1, 0, 0)

	// try to allocate a placeholder via normal allocate
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("expected first placeholder to be allocated")
	}
	assert.Equal(t, partition.GetTotalAllocationCount(), 1, "placeholder allocation should be counted as alloc")
	assert.Equal(t, partition.getPhAllocationCount(), 1, "placeholder allocation should be counted as placeholder")
	assert.Equal(t, node.GetAllocation(result.Request.GetAllocationKey()), result.Request, "placeholder allocation not found on node")
	assert.Assert(t, result.Request.IsPlaceholder(), "placeholder alloc should return a placeholder allocation")
	assert.Equal(t, result.ResultType, objects.Allocated, "placeholder alloc should return an allocated result type")
	assert.Equal(t, result.NodeID, nodeID1, "should be allocated on node-1")
	assert.Assert(t, resources.Equals(app.GetPlaceholderResource(), res), "placeholder allocation not updated as expected: got %s, expected %s", app.GetPlaceholderResource(), res)
	assertLimits(t, getTestUserGroup(), res)

	// add 2nd node to allow allocation
	node2 := setupNode(t, nodeID2, partition, tgRes)
	assertLimits(t, getTestUserGroup(), res)
	// add an ask with the TG
	ask = newAllocationAskTG(allocKey, appID1, taskGroup, res, false)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask alloc-1 to app with correct TG")
	result = partition.tryPlaceholderAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation should have matched placeholder")
	}
	assert.Equal(t, partition.GetTotalAllocationCount(), 1, "placeholder replacement should not be counted as alloc")
	assert.Equal(t, partition.getPhAllocationCount(), 1, "placeholder allocation should not change")
	assert.Equal(t, result.ResultType, objects.Replaced, "result type is not the expected allocated replaced")
	assert.Check(t, result.Request.HasRelease(), "released allocation should be present")
	// allocation must be added as it is on a different node
	assert.Equal(t, result.NodeID, nodeID2, "should be allocated on node-2")
	assert.Assert(t, resources.IsZero(app.GetAllocatedResource()), "allocated resources should be zero")
	assert.Assert(t, resources.Equals(node.GetAllocatedResource(), res), "node-1 allocation not updated as expected: got %s, expected %s", node.GetAllocatedResource(), res)
	assert.Assert(t, resources.Equals(node2.GetAllocatedResource(), res), "node-2 allocation not updated as expected: got %s, expected %s", node2.GetAllocatedResource(), res)

	phAllocationKey := result.Request.GetRelease().GetAllocationKey()
	// placeholder is not released until confirmed by the shim
	assert.Assert(t, resources.Equals(app.GetPlaceholderResource(), res), "placeholder allocation not updated as expected: got %s, expected %s", app.GetPlaceholderResource(), resources.Multiply(res, 2))
	assertLimits(t, getTestUserGroup(), res)

	// release placeholder: do what the context would do after the shim processing
	release := &si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   appID1,
		AllocationKey:   phAllocationKey,
		TerminationType: si.TerminationType_PLACEHOLDER_REPLACED,
	}
	released, confirmed := partition.removeAllocation(release)
	assert.Equal(t, partition.GetTotalAllocationCount(), 1, "still should have 1 allocation after placeholder release")
	assert.Equal(t, partition.getPhAllocationCount(), 0, "placeholder allocation should be removed")
	assert.Equal(t, len(released), 0, "not expecting any released allocations")
	if confirmed == nil {
		t.Fatal("confirmed allocation should not be nil")
	}
	assert.Equal(t, confirmed.GetAllocationKey(), result.Request.GetAllocationKey(), "confirmed allocation has unexpected AllocationKey")
	assert.Assert(t, resources.IsZero(app.GetPlaceholderResource()), "placeholder resources should be zero")
	assert.Assert(t, resources.Equals(app.GetAllocatedResource(), res), "allocations not updated as expected: got %s, expected %s", app.GetAllocatedResource(), res)
	assert.Assert(t, resources.IsZero(node.GetAllocatedResource()), "node-1 allocated resources should be zero")
	assert.Assert(t, resources.Equals(node2.GetAllocatedResource(), res), "node-2 allocations not set as expected: got %s, expected %s", node2.GetAllocatedResource(), res)
	assert.Assert(t, !app.IsCompleting(), "application with allocation should not be in COMPLETING state")
	assertPlaceholderData(t, app, 1, 0, 1)
	assertLimits(t, getTestUserGroup(), res)
}

func TestUpdateAllocation(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	_, allocCreated, err := partition.UpdateAllocation(nil)
	assert.NilError(t, err, "nil alloc should not return an error")
	assert.Check(t, !allocCreated, "alloc should not have been created")
	_, allocCreated, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&si.Allocation{}))
	assert.Error(t, err, "allocation contains no resources")
	assert.Check(t, !allocCreated, "alloc should not have been created")

	// add the app to add an ask to
	app := newApplication(appID1, "default", "root.leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// a simple alloc
	var res *resources.Resource
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	alloc := si.Allocation{
		AllocationKey:    "ask-key-1",
		ApplicationID:    appID1,
		NodeID:           nodeID1,
		ResourcePerAlloc: res.ToProto(),
	}
	_, allocCreated, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
	assert.NilError(t, err, "failed to add alloc to app")
	assert.Check(t, allocCreated, "alloc should have been created")
	if !resources.Equals(app.GetAllocatedResource(), res) {
		t.Fatal("app not updated by adding alloc, no error thrown")
	}
	// update to existing alloc with missing existing node
	partition.GetApplication(appID1).GetAllocationAsk("ask-key-1").SetNodeID("invalid")
	_, allocCreated, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
	if err == nil {
		t.Fatal("update of alloc on non-existing node should have failed")
	}
	assert.Check(t, !allocCreated, "alloc should not have been created")
	partition.GetApplication(appID1).GetAllocationAsk("ask-key-1").SetNodeID(nodeID1)
	// update to existing alloc with changed resources
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "5"})
	assert.NilError(t, err, "failed to create resource")
	alloc = si.Allocation{
		AllocationKey:    "ask-key-1",
		ApplicationID:    appID1,
		NodeID:           nodeID1,
		ResourcePerAlloc: res.ToProto(),
	}
	_, allocCreated, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
	assert.NilError(t, err, "failed to update alloc on app")
	assert.Check(t, !allocCreated, "alloc should not have been created")
	if !resources.Equals(app.GetAllocatedResource(), res) {
		t.Fatal("app not updated with new resources")
	}
	// check invalid node
	alloc = si.Allocation{
		AllocationKey:    "ask-key-2",
		ApplicationID:    appID1,
		NodeID:           "missing",
		ResourcePerAlloc: res.ToProto(),
	}
	_, allocCreated, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
	if err == nil {
		t.Fatal("alloc on non-existing node should have failed")
	}
	assert.Check(t, !allocCreated, "alloc should not have been created")
}

func TestUpdateAllocationWithQuotaPreemption(t *testing.T) {
	setupUGM()
	partition := createQuotaPreemptionQueuesNodes(t)
	defer partition.userGroupCache.Stop()

	leafQueueConf := []configs.QueueConfig{createLeafQueueConfig(map[string]string{"memory": "5", "vcore": "5"}, map[string]string{configs.QuotaPreemptionDelay: "1s"})}
	leafQueueConf1 := []configs.QueueConfig{createLeafQueueConfig(map[string]string{"memory": "5", "vcore": "5"}, nil)}
	leafQueueConf2 := []configs.QueueConfig{createLeafQueueConfig(map[string]string{"memory": "5", "vcore": "5"}, map[string]string{configs.QuotaPreemptionDelay: "0s"})}
	leafQueueConf3 := []configs.QueueConfig{createLeafQueueConfig(nil, map[string]string{configs.QuotaPreemptionDelay: "10s"})}
	leafQueueConf4 := []configs.QueueConfig{createLeafQueueConfig(map[string]string{"memory": "12", "vcore": "12"}, map[string]string{configs.QuotaPreemptionDelay: "1s"})}
	allocRes := &objects.AllocationResult{ResultType: objects.Allocated}
	tests := []struct {
		name             string
		partitionContext *PartitionContext
		leafQueueConfig  []configs.QueueConfig
		allocResult      *objects.AllocationResult
		releasedEvents   int
	}{
		{"preemption enabled at partition level", partition, leafQueueConf, nil, 1},
		{"preemption enabled at partition level but not at queue level, delay not defined explicitly", partition, leafQueueConf1, nil, 0},
		{"preemption enabled at partition level but not at queue level, delay defined as 0s", partition, leafQueueConf2, nil, 0},
		{"preemption enabled at partition level but max resources not defined at queue level", partition, leafQueueConf3, allocRes, 0},
		{"preemption enabled at partition level but max resources higher than usage at queue level", partition, leafQueueConf4, allocRes, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			partition = tt.partitionContext

			var testHandler *rmproxy.MockedRMProxy
			// add the app to add an ask to
			app, testHandler := newApplicationWithHandler(appID1, "default", "root.leaf")
			err := partition.AddApplication(app)
			assert.NilError(t, err, "app-1 should have been added to the partition")

			// Add simple allocations
			var i int
			maxAllocs := 5
			for i = 1; i <= maxAllocs; i++ {
				var res *resources.Resource
				res, err = resources.NewResourceFromConf(map[string]string{"vcore": "2"})
				assert.NilError(t, err, "failed to create resource")
				alloc := si.Allocation{
					AllocationKey:    "ask-key-" + strconv.Itoa(i),
					ApplicationID:    appID1,
					NodeID:           nodeID1,
					ResourcePerAlloc: res.ToProto(),
				}
				_, allocCreated, allocCreatedErr := partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
				assert.NilError(t, allocCreatedErr, "failed to add alloc to app")
				assert.Check(t, allocCreated, "alloc should have been created")
			}
			totalRes, err := resources.NewResourceFromConf(map[string]string{"vcore": "10"})
			assert.NilError(t, err, "failed to create resource")
			if !resources.Equals(app.GetAllocatedResource(), totalRes) {
				t.Fatal("app not updated by adding alloc, no error thrown")
			}

			// There is a queue setup as the config must be valid when we run
			root := partition.GetQueue("root")
			if root == nil {
				t.Error("root queue not found in partition")
			}

			err = partition.updateQueues(tt.leafQueueConfig, root)
			assert.NilError(t, err, "config should have been updated")

			leaf := partition.GetQueue("root.leaf")
			if leaf == nil {
				t.Error("root queue not found in partition")
			}
			assert.Equal(t, len(leaf.GetApplication(appID1).GetAllAllocations()), maxAllocs)

			// update to existing alloc with changed resources
			res, err := resources.NewResourceFromConf(map[string]string{"vcore": "3"})
			assert.NilError(t, err, "failed to create resource")
			alloc := si.Allocation{
				AllocationKey:    "ask-key-1",
				ApplicationID:    appID1,
				NodeID:           nodeID1,
				ResourcePerAlloc: res.ToProto(),
			}
			_, allocCreated, err := partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
			assert.NilError(t, err, "failed to update alloc on app")
			assert.Check(t, !allocCreated, "alloc should not have been created")

			totalRes, err = resources.NewResourceFromConf(map[string]string{"vcore": "11"})
			assert.NilError(t, err, "failed to create resource")
			if !resources.Equals(app.GetAllocatedResource(), totalRes) {
				t.Fatal("app not updated with new resources")
			}
			assert.Equal(t, len(leaf.GetApplication(appID1).GetAllAllocations()), 5)

			res, err = resources.NewResourceFromConf(map[string]string{"vcore": "1"})
			assert.NilError(t, err, "failed to create resource")
			err = app.AddAllocationAsk(newAllocationAsk("ask-key-6", appID1, res))
			assert.NilError(t, err, "failed to add ask ask-key-2 to app-1")

			// delay so that preemption delay of 1 sec expires
			time.Sleep(1100 * time.Millisecond)

			// call quota preemption on root always
			partition.root.TryQuotaPreemption()

			// delay so that events are sent out
			time.Sleep(100 * time.Millisecond)

			if tt.allocResult == nil {
				eventsList := testHandler.GetEvents()
				eventsCount := 0
				for _, event := range eventsList {
					if allocRelease, ok := event.(*rmevent.RMReleaseAllocationEvent); ok {
						assert.Equal(t, len(allocRelease.ReleasedAllocations), 3)
						assert.Equal(t, allocRelease.ReleasedAllocations[0].GetTerminationType(), si.TerminationType_PREEMPTED_BY_SCHEDULER, "")
						assert.Assert(t, strings.Contains(allocRelease.ReleasedAllocations[0].AllocationKey, "ask-key"), "wrong allocation released on quota preemption")
						eventsCount++
					}
				}
				assert.Equal(t, eventsCount, tt.releasedEvents, "unexpected release events count")
			}
			leaf.ResetPreemptionTime()
			partition.removeApplication(appID1)
		})
	}
}

func TestUpdateAllocationWithAsk(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	askCreated, _, err := partition.UpdateAllocation(nil)
	assert.NilError(t, err, "nil ask should not return an error")
	assert.Check(t, !askCreated, "ask should not have been created")
	askCreated, _, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&si.Allocation{}))
	assert.Error(t, err, "allocation contains no resources")
	assert.Check(t, !askCreated, "ask should not have been creatd")

	// add the app to add an ask to
	app := newApplication(appID1, "default", "root.leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// a simple ask
	var res *resources.Resource
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	ask := si.Allocation{
		AllocationKey:    "ask-key-1",
		ApplicationID:    appID1,
		ResourcePerAlloc: res.ToProto(),
	}
	askCreated, _, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&ask))
	assert.NilError(t, err, "failed to add ask to app")
	assert.Check(t, askCreated, "ask should have been created")
	if !resources.Equals(app.GetPendingResource(), res) {
		t.Fatal("app not updated by adding ask, no error thrown")
	}
	assertLimits(t, getTestUserGroup(), nil)
	// transition to allocated
	alloc := si.Allocation{
		AllocationKey:    "ask-key-1",
		ApplicationID:    appID1,
		NodeID:           nodeID1,
		ResourcePerAlloc: res.ToProto(),
	}
	askCreated, allocCreated, err := partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
	assert.NilError(t, err, "failed to transition ask to allocated")
	assert.Check(t, !askCreated, "ask should not have been created")
	assert.Check(t, allocCreated, "alloc should have been created")
	if !resources.Equals(app.GetAllocatedResource(), res) {
		t.Fatal("app resources not updated")
	}
	// ask with zero resources should fail
	ask = si.Allocation{
		AllocationKey:    "ask-key-2",
		ApplicationID:    appID1,
		ResourcePerAlloc: resources.NewResource().ToProto(),
	}
	askCreated, _, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&ask))
	if err == nil {
		t.Fatal("ask with no resources should fail")
	}
	assert.Check(t, !askCreated, "ask should not have been created")
	// ask with negative resources should fail
	ask = si.Allocation{
		AllocationKey:    "ask-key-3",
		ApplicationID:    appID1,
		ResourcePerAlloc: resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": -10}).ToProto(),
	}
	askCreated, _, err = partition.UpdateAllocation(objects.NewAllocationFromSI(&ask))
	if err == nil {
		t.Fatal("ask with no resources should fail")
	}
	assert.Check(t, !askCreated, "ask should not have been created")
}

func TestUpdateAllocationWithAskAndQuotaPreemption(t *testing.T) {
	setupUGM()
	partition := createQuotaPreemptionQueuesNodes(t)
	defer partition.userGroupCache.Stop()

	leafQueueConf := []configs.QueueConfig{createLeafQueueConfig(map[string]string{"memory": "5", "vcore": "5"}, map[string]string{configs.QuotaPreemptionDelay: "1s"})}
	leafQueueConf1 := []configs.QueueConfig{createLeafQueueConfig(map[string]string{"memory": "5", "vcore": "5"}, nil)}
	leafQueueConf2 := []configs.QueueConfig{createLeafQueueConfig(map[string]string{"memory": "5", "vcore": "5"}, map[string]string{configs.QuotaPreemptionDelay: "0s"})}
	leafQueueConf3 := []configs.QueueConfig{createLeafQueueConfig(nil, map[string]string{configs.QuotaPreemptionDelay: "10s"})}
	leafQueueConf4 := []configs.QueueConfig{createLeafQueueConfig(map[string]string{"memory": "12", "vcore": "12"}, map[string]string{configs.QuotaPreemptionDelay: "1s"})}
	allocRes := &objects.AllocationResult{ResultType: objects.Allocated}
	tests := []struct {
		name             string
		partitionContext *PartitionContext
		leafQueueConfig  []configs.QueueConfig
		allocResult      *objects.AllocationResult
		releasedEvents   int
	}{
		{"preemption enabled at partition level", partition, leafQueueConf, nil, 1},
		{"preemption enabled at partition level but not at queue level, delay not defined explicitly", partition, leafQueueConf1, nil, 0},
		{"preemption enabled at partition level but not at queue level, delay defined as 0s", partition, leafQueueConf2, nil, 0},
		{"preemption enabled at partition level but max resources not defined at queue level", partition, leafQueueConf3, allocRes, 0},
		{"preemption enabled at partition level but max resources higher than usage at queue level", partition, leafQueueConf4, allocRes, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			partition = tt.partitionContext
			var testHandler *rmproxy.MockedRMProxy

			// add the app to add an ask to
			app, testHandler := newApplicationWithHandler(appID1, "default", "root.leaf")
			err := partition.AddApplication(app)
			assert.NilError(t, err, "app-1 should have been added to the partition")

			// Add simple allocations
			var i int
			maxAllocs := 4
			for i = 1; i <= maxAllocs; i++ {
				var res *resources.Resource
				res, err = resources.NewResourceFromConf(map[string]string{"vcore": "2"})
				assert.NilError(t, err, "failed to create resource")
				alloc := si.Allocation{
					AllocationKey:    "ask-key-" + strconv.Itoa(i),
					ApplicationID:    appID1,
					NodeID:           nodeID1,
					ResourcePerAlloc: res.ToProto(),
				}
				_, allocCreated, allocCreatedErr := partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
				assert.NilError(t, allocCreatedErr, "failed to add alloc to app")
				assert.Check(t, allocCreated, "alloc should have been created")
			}
			totalRes, err := resources.NewResourceFromConf(map[string]string{"vcore": "8"})
			assert.NilError(t, err, "failed to create resource")
			if !resources.Equals(app.GetAllocatedResource(), totalRes) {
				t.Fatal("app not updated by adding alloc, no error thrown")
			}

			// a simple ask
			var res *resources.Resource
			res, err = resources.NewResourceFromConf(map[string]string{"vcore": "2"})
			assert.NilError(t, err, "failed to create resource")
			ask := si.Allocation{
				AllocationKey:    "ask-key-5",
				ApplicationID:    appID1,
				ResourcePerAlloc: res.ToProto(),
			}
			askCreated, _, err := partition.UpdateAllocation(objects.NewAllocationFromSI(&ask))
			assert.NilError(t, err, "failed to add ask to app")
			assert.Check(t, askCreated, "ask should have been created")
			if !resources.Equals(app.GetPendingResource(), res) {
				t.Fatal("app not updated by adding ask, no error thrown")
			}
			root := partition.GetQueue("root")
			if root == nil {
				t.Error("root queue not found in partition")
			}
			err = partition.updateQueues(tt.leafQueueConfig, root)
			assert.NilError(t, err, "config should have been updated")

			leaf := partition.GetQueue("root.leaf")
			if leaf == nil {
				t.Error("root queue not found in partition")
			}

			// transition to allocated
			alloc := si.Allocation{
				AllocationKey:    "ask-key-6",
				ApplicationID:    appID1,
				NodeID:           nodeID1,
				ResourcePerAlloc: res.ToProto(),
			}
			askCreated, allocCreated, err := partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
			assert.NilError(t, err, "failed to transition ask to allocated")
			assert.Check(t, !askCreated, "ask should not have been created")
			assert.Check(t, allocCreated, "alloc should have been created")
			assert.Equal(t, len(leaf.GetApplication(appID1).GetAllAllocations()), 5)

			// delay so that preemption delay of 1 sec expires
			time.Sleep(1100 * time.Millisecond)

			// call quota preemption on root always
			partition.root.TryQuotaPreemption()

			// delay so that events are sent out
			time.Sleep(100 * time.Millisecond)

			if tt.allocResult == nil {
				eventsList := testHandler.GetEvents()
				eventsCount := 0
				for _, event := range eventsList {
					if allocRelease, ok := event.(*rmevent.RMReleaseAllocationEvent); ok {
						assert.Equal(t, len(allocRelease.ReleasedAllocations), 2)
						assert.Equal(t, allocRelease.ReleasedAllocations[0].GetTerminationType(), si.TerminationType_PREEMPTED_BY_SCHEDULER, "")
						assert.Assert(t, strings.Contains(allocRelease.ReleasedAllocations[0].AllocationKey, "ask-key"), "wrong allocation released on quota preemption")
						eventsCount++
					}
				}
				assert.Equal(t, eventsCount, tt.releasedEvents, "unexpected release events count")
			}
			leaf.ResetPreemptionTime()
			partition.removeApplication(appID1)
		})
	}
}

func TestRemoveAllocationAsk(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	// add the app
	app := newApplication(appID1, "default", "root.default")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	var res *resources.Resource
	res, err = resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")
	askKey := "ask-key-1"
	ask := newAllocationAsk(askKey, appID1, res)
	err = app.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to ask to application")

	// we should not panic on nil
	partition.removeAllocation(nil)
	// we don't care about the partition name as we test just the partition code
	release := &si.AllocationRelease{
		ApplicationID:   "fake-app",
		AllocationKey:   askKey,
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	}
	// unknown app should do nothing
	partition.removeAllocation(release)
	if !resources.Equals(app.GetPendingResource(), res) {
		t.Fatal("wrong app updated removing ask")
	}

	// known app, unknown ask no change
	release.ApplicationID = appID1
	release.AllocationKey = "fake"
	partition.removeAllocation(release)
	if !resources.Equals(app.GetPendingResource(), res) {
		t.Fatal("app updated removing unknown ask")
	}

	// known app, known ask, ignore timeout as it originates in the core
	release.AllocationKey = askKey
	release.TerminationType = si.TerminationType_TIMEOUT
	partition.removeAllocation(release)
	if !resources.Equals(app.GetPendingResource(), res) {
		t.Fatal("app updated removing timed out ask, should not have changed")
	}

	// correct remove of a known ask
	release.TerminationType = si.TerminationType_STOPPED_BY_RM
	partition.removeAllocation(release)
	assert.Assert(t, resources.IsZero(app.GetPendingResource()), "app should not have pending asks")
	assertLimits(t, getTestUserGroup(), nil)
}

func TestUpdatePreemption(t *testing.T) {
	var True = true
	var False = false

	partition, err := newBasePartition()
	assert.NilError(t, err, "Partition creation failed")
	defer partition.userGroupCache.Stop()
	assert.Assert(t, partition.IsPreemptionEnabled(), "preemption should be enabled by default")
	assert.Assert(t, !partition.IsQuotaPreemptionEnabled(), "quota preemption should be disabled by default")

	partition.updatePreemption(configs.PartitionConfig{})
	assert.Assert(t, partition.IsPreemptionEnabled(), "preemption should be enabled by empty config")
	assert.Assert(t, !partition.IsQuotaPreemptionEnabled(), "quota preemption should be disabled by default")

	partition.updatePreemption(configs.PartitionConfig{Preemption: configs.PartitionPreemptionConfig{}})
	assert.Assert(t, partition.IsPreemptionEnabled(), "preemption should be enabled by empty preemption section")
	assert.Assert(t, !partition.IsQuotaPreemptionEnabled(), "quota preemption should be disabled by empty preemption section")

	partition.updatePreemption(configs.PartitionConfig{Preemption: configs.PartitionPreemptionConfig{Enabled: nil, QuotaPreemptionEnabled: nil}})
	assert.Assert(t, partition.IsPreemptionEnabled(), "preemption should be enabled by explicit nil")
	assert.Assert(t, !partition.IsQuotaPreemptionEnabled(), "quota preemption should be disabled by explicit nil")

	partition.updatePreemption(configs.PartitionConfig{Preemption: configs.PartitionPreemptionConfig{Enabled: &True, QuotaPreemptionEnabled: &True}})
	assert.Assert(t, partition.IsPreemptionEnabled(), "preemption should be enabled by explicit true")
	assert.Assert(t, partition.IsQuotaPreemptionEnabled(), "quota preemption should be enabled by explicit true")

	partition.updatePreemption(configs.PartitionConfig{Preemption: configs.PartitionPreemptionConfig{Enabled: &False, QuotaPreemptionEnabled: &False}})
	assert.Assert(t, !partition.IsPreemptionEnabled(), "preemption should be disabled by explicit false")
	assert.Assert(t, !partition.IsQuotaPreemptionEnabled(), "quota preemption should be disabled by explicit false")
}

func TestUpdateNodeSortingPolicy(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "Partition creation failed unexpectedly")
	defer partition.userGroupCache.Stop()

	if partition.nodes.GetNodeSortingPolicy().PolicyType().String() != policies.FairnessPolicy.String() {
		t.Error("Node policy is not set with the default policy which is fair policy.")
	}

	var tests = []struct {
		name  string
		input string
		want  string
	}{
		{"Set binpacking policy", policies.BinPackingPolicy.String(), policies.BinPackingPolicy.String()},
		{"Set fair policy", policies.FairnessPolicy.String(), policies.FairnessPolicy.String()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			partition.updateNodeSortingPolicy(configs.PartitionConfig{
				Name: "test",
				Queues: []configs.QueueConfig{
					{
						Name:      "root",
						Parent:    true,
						SubmitACL: "*",
						Queues: []configs.QueueConfig{
							{
								Name:   "default",
								Parent: false,
								Queues: nil,
							},
						},
					},
				},
				PlacementRules: nil,
				Limits:         nil,
				NodeSortPolicy: configs.NodeSortingPolicy{Type: tt.input},
			}, false)

			ans := partition.nodes.GetNodeSortingPolicy().PolicyType().String()
			if ans != tt.want {
				t.Errorf("got %s, want %s", ans, tt.want)
			}
		})
	}
}

// A Test Case of get function in object/node_cellection
func TestGetNodeSortingPolicyWhenNewPartitionFromConfig(t *testing.T) {
	var tests = []struct {
		name  string
		input string
		want  string
	}{
		{"Default policy", "", policies.FairnessPolicy.String()},
		{"Fair policy", policies.FairnessPolicy.String(), policies.FairnessPolicy.String()},
		{"Binpacking policy", policies.BinPackingPolicy.String(), policies.BinPackingPolicy.String()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := configs.PartitionConfig{
				Name: "test",
				Queues: []configs.QueueConfig{
					{
						Name:      "root",
						Parent:    true,
						SubmitACL: "*",
						Queues: []configs.QueueConfig{
							{
								Name:   "default",
								Parent: false,
								Queues: nil,
							},
						},
					},
				},
				PlacementRules: nil,
				Limits:         nil,
				NodeSortPolicy: configs.NodeSortingPolicy{
					Type: tt.input,
				},
			}

			p, err := newPartitionContext(conf, rmID, nil, false)
			assert.NilError(t, err, "Partition creation fail should not have failed")
			defer p.userGroupCache.Stop()

			ans := p.nodes.GetNodeSortingPolicy().PolicyType().String()
			if ans != tt.want {
				t.Errorf("got %s, want %s", ans, tt.want)
			}
		})
	}
}

func TestTryAllocateMaxRunning(t *testing.T) {
	const resType = "vcore"
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	if result := partition.tryAllocate(); result != nil {
		t.Fatalf("empty cluster allocate returned allocation: %s", result)
	}

	// set max running apps
	root := partition.getQueueInternal("root")
	root.SetMaxRunningApps(2)
	parent := partition.getQueueInternal("root.parent")
	parent.SetMaxRunningApps(1)

	// add first app to the partition
	appRes, err := resources.NewResourceFromConf(map[string]string{resType: "2"})
	assert.NilError(t, err, "app resource creation failed")
	app := newApplicationTG(appID1, "default", "root.parent.sub-leaf", appRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")
	var res *resources.Resource
	res, err = resources.NewResourceFromConf(map[string]string{resType: "1"})
	assert.NilError(t, err, "failed to create resource")
	err = app.AddAllocationAsk(newAllocationAskTG(allocKey, appID1, "ph1", res, true))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")
	// first allocation should move the app to accepted
	assert.Equal(t, app.CurrentState(), objects.Accepted.String(), "application should have moved to accepted state")

	// allocate should work: app stays in accepted state (placeholder!)
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not exist")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc to be allocated")
	assert.Equal(t, app.CurrentState(), objects.Accepted.String(), "application should have moved to accepted state")

	// add second app to the partition
	app2 := newApplication(appID2, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app2)
	assert.NilError(t, err, "failed to add app-2 to partition")
	err = app2.AddAllocationAsk(newAllocationAsk(allocKey, appID2, res))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-2")

	// allocation should fail max running app is reached on parent via accepted allocating
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation should not have returned as parent limit is reached")
	}

	// allocate should work: app moves to Starting all placeholder allocated
	err = app.AddAllocationAsk(newAllocationAskTG("alloc-2", appID1, "ph1", res, true))
	assert.NilError(t, err, "failed to add ask alloc-2 to app-1")
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not exist")
	assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), "alloc-2", "expected ask alloc-2 to be allocated")
	assert.Equal(t, app.CurrentState(), objects.Running.String(), "application should have moved to running state")

	// allocation should still fail: max running apps on parent reached
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation should not have returned as parent limit is reached")
	}

	// update the parent queue max running
	parent.SetMaxRunningApps(2)
	// allocation works
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
	assert.Check(t, !result.Request.HasRelease(), "released allocation should not exist")
	assert.Equal(t, result.Request.GetApplicationID(), appID2, "expected application app-2 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")
}

func TestTryAllocateMaxRunningRemoveAccepted(t *testing.T) {
	const resType = "vcore"
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	// set max running apps on the parent only
	parent := partition.getQueueInternal("root.parent")
	parent.SetMaxRunningApps(1)

	// add first app to the partition
	appRes, err := resources.NewResourceFromConf(map[string]string{resType: "2"})
	assert.NilError(t, err, "app resource creation failed")
	app := newApplicationTG(appID1, "default", "root.parent.sub-leaf", appRes)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app-1 to partition")
	var res *resources.Resource
	res, err = resources.NewResourceFromConf(map[string]string{resType: "1"})
	assert.NilError(t, err, "failed to create resource")
	err = app.AddAllocationAsk(newAllocationAskTG(allocKey, appID1, "ph1", res, true))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

	// allocate should work: app stays in accepted state (placeholder!)
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, app.CurrentState(), objects.Accepted.String(), "application should have stayed in accepted state")

	// add second app to the partition
	app2 := newApplication(appID2, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app2)
	assert.NilError(t, err, "failed to add app-2 to partition")
	err = app2.AddAllocationAsk(newAllocationAsk(allocKey, appID2, res))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-2")

	// allocation should fail max running app is reached on parent via accepted allocating
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation should not have returned as parent limit is reached")
	}

	// remove the first app before it reached the running state: the parent limit is released
	partition.removeApplication(appID1)
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.Request.GetApplicationID(), appID2, "expected application app-2 to be allocated")
	assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")
}

// After a restart the shim can send an ask that gets scheduled before the allocations of an app that was
// already running are recovered. The recovered app does not pass canRunApp but must still count against the
// max of every queue above it.
func TestUpdateAllocationRecoveredMaxRunning(t *testing.T) {
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()
	parent := partition.getQueueInternal("root.parent")
	parent.SetMaxRunningApps(1)
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	// app-1 was waiting before the restart: its ask is scheduled first
	app1 := newApplication(appID1, "default", "root.parent.sub-leaf")
	assert.NilError(t, partition.AddApplication(app1), "failed to add app-1 to partition")
	assert.NilError(t, app1.AddAllocationAsk(newAllocationAsk(allocKey, appID1, res)), "failed to add ask to app-1")
	result := partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "app-1 should have been allocated")
	assert.Equal(t, app1.CurrentState(), objects.Running.String(), "app-1 should be running")

	// app-2 was running before the restart: its allocation is recovered while the parent is at its max
	app2 := newApplication(appID2, "default", "root.parent.sub-leaf")
	assert.NilError(t, partition.AddApplication(app2), "failed to add app-2 to partition")
	_, allocCreated, err := partition.UpdateAllocation(newAllocation(allocKey, appID2, nodeID1, res))
	assert.NilError(t, err, "failed to recover allocation of app-2")
	assert.Assert(t, allocCreated, "allocation of app-2 should have been recovered")
	assert.Equal(t, app2.CurrentState(), objects.Running.String(), "app-2 should be running")
	assert.Equal(t, parent.GetPartitionQueueDAOInfo(false).RunningApps, uint64(2), "parent should count both running apps")

	// app-3 waits until the parent is back below its max
	app3 := newApplication(appID3, "default", "root.parent.sub-leaf")
	assert.NilError(t, partition.AddApplication(app3), "failed to add app-3 to partition")
	assert.NilError(t, app3.AddAllocationAsk(newAllocationAsk(allocKey, appID3, res)), "failed to add ask to app-3")
	release := &si.AllocationRelease{
		PartitionName:   "default",
		ApplicationID:   appID1,
		AllocationKey:   allocKey,
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	}
	partition.removeAllocation(release)
	assert.Equal(t, app1.CurrentState(), objects.Completing.String(), "app-1 should be completing")
	result = partition.tryAllocate()
	assert.Assert(t, result == nil, "app-3 should not run while app-2 keeps the parent at its max")
	release.ApplicationID = appID2
	partition.removeAllocation(release)
	result = partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "app-3 should have been allocated")
	assert.Equal(t, result.Request.GetApplicationID(), appID3, "expected app-3 to be allocated")
}

func TestNewQueueEvents(t *testing.T) {
	events.Init()
	eventSystem := events.GetEventSystem().(*events.EventSystemImpl) //nolint:errcheck
	eventSystem.StartServiceWithPublisher(false)

	partition, err := newBasePartition()
	assert.NilError(t, err)
	defer partition.userGroupCache.Stop()
	_, err = partition.createQueue("root.test", security.UserGroup{
		User: "test",
	})
	assert.NilError(t, err)
	// skip USERGROUP events, they only reach this store if the UGM was created after events.Init()
	var records []*si.EventRecord
	err = common.WaitForCondition(10*time.Millisecond, time.Second, func() bool {
		for _, record := range eventSystem.Store.CollectEvents() {
			if record.Type != si.EventRecord_USERGROUP {
				records = append(records, record)
			}
		}
		return len(records) == 3
	})
	assert.NilError(t, err, "expected 3 events, got %d", len(records))
	assert.Equal(t, si.EventRecord_QUEUE, records[0].Type)
	assert.Equal(t, si.EventRecord_ADD, records[0].EventChangeType)
	assert.Equal(t, si.EventRecord_DETAILS_NONE, records[0].EventChangeDetail)
	assert.Equal(t, "root", records[0].ObjectID)
	assert.Equal(t, si.EventRecord_QUEUE, records[1].Type)
	assert.Equal(t, si.EventRecord_ADD, records[1].EventChangeType)
	assert.Equal(t, si.EventRecord_DETAILS_NONE, records[1].EventChangeDetail)
	assert.Equal(t, "root.default", records[1].ObjectID)
	assert.Equal(t, si.EventRecord_QUEUE, records[2].Type)
	assert.Equal(t, si.EventRecord_ADD, records[2].EventChangeType)
	assert.Equal(t, si.EventRecord_QUEUE_DYNAMIC, records[2].EventChangeDetail)
	assert.Equal(t, "root.test", records[2].ObjectID)
}

//nolint:funlen
func TestUserHeadroom(t *testing.T) {
	setupUGM()
	partition, err := newConfiguredPartition()
	assert.NilError(t, err, "test partition create failed with error")
	defer partition.userGroupCache.Stop()

	var res *resources.Resource
	res, err = resources.NewResourceFromConf(map[string]string{"memory": "10", "vcores": "10"})
	assert.NilError(t, err, "failed to create basic resource")
	err = partition.AddNode(newNodeMaxResource("node-1", res))
	assert.NilError(t, err, "test node1 add failed unexpected")
	err = partition.AddNode(newNodeMaxResource("node-2", res))
	assert.NilError(t, err, "test node2 add failed unexpected")

	app1 := newApplication(appID1, "default", "root.parent.sub-leaf")
	res, err = resources.NewResourceFromConf(map[string]string{"memory": "3", "vcores": "3"})
	assert.NilError(t, err, "failed to create resource")

	err = partition.AddApplication(app1)
	assert.NilError(t, err, "failed to add app-1 to partition")
	err = app1.AddAllocationAsk(newAllocationAsk(allocKey, appID1, res))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

	app2 := newApplication(appID2, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app2)
	assert.NilError(t, err, "failed to add app-2 to partition")
	err = app2.AddAllocationAsk(newAllocationAsk(allocKey, appID2, res))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-2")

	// app 1 would be allocated as there is headroom available for the user
	result := partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")

	// app 2 allocation won't happen as there is no headroom for the user
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation should not happen")
	}

	res1, err := resources.NewResourceFromConf(map[string]string{"memory": "5", "vcores": "5"})
	assert.NilError(t, err, "failed to create resource")

	app3 := newApplication(appID3, "default", "root.leaf")
	err = partition.AddApplication(app3)
	assert.NilError(t, err, "failed to add app-3 to partition")
	err = app3.AddAllocationAsk(newAllocationAsk(allocKey, appID3, res1))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-3")

	// app 3 would be allocated as there is headroom available for the user
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")

	app4 := newApplication("app-4", "default", "root.leaf")
	err = partition.AddApplication(app4)
	assert.NilError(t, err, "failed to add app-4 to partition")
	err = app4.AddAllocationAsk(newAllocationAsk(allocKey, "app-4", res1))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-4")

	// app 4 allocation won't happen as there is no headroom for the user
	result = partition.tryAllocate()
	if result != nil {
		t.Fatal("allocation should not happen")
	}
	partition.removeApplication(appID1)
	partition.removeApplication(appID2)
	partition.removeApplication(appID3)
	partition.removeApplication("app-4")

	// create a reservation and ensure reservation has been allocated because there is enough headroom for the user to run the app
	app5 := newApplication("app-5", "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app5)
	assert.NilError(t, err, "failed to add app-5 to partition")

	res, err = resources.NewResourceFromConf(map[string]string{"memory": "3", "vcores": "3"})
	assert.NilError(t, err, "failed to create resource")
	ask := newAllocationAsk("alloc-1", "app-5", res)
	err = app5.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask to app")

	node2 := partition.GetNode(nodeID2)
	if node2 == nil {
		t.Fatal("expected node-2 to be returned got nil")
	}
	partition.reserve(app5, node2, ask)

	// turn off the second node
	node1 := partition.GetNode(nodeID1)
	node1.SetSchedulable(false)

	result = partition.tryReservedAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, objects.AllocatedReserved, result.ResultType, "allocation result type should have been allocated")

	// create a reservation and ensure reservation has not been allocated because there is no headroom for the user
	ask = newAllocationAsk("alloc-2", "app-5", res)
	err = app5.AddAllocationAsk(ask)
	assert.NilError(t, err, "failed to add ask to app")
	partition.reserve(app5, node2, ask)
	result = partition.tryReservedAllocate()
	if result != nil {
		t.Fatal("allocation should not happen on other nodes as well")
	}
	partition.removeApplication("app-5")

	app6 := newApplicationWithUser("app-6", "default", "root.parent.sub-leaf", security.UserGroup{
		User:   "testuser1",
		Groups: []string{"testgroup1"},
	})
	res, err = resources.NewResourceFromConf(map[string]string{"memory": "3", "vcores": "3"})
	assert.NilError(t, err, "failed to create resource")

	err = partition.AddApplication(app6)
	assert.NilError(t, err, "failed to add app-6 to partition")
	err = app6.AddAllocationAsk(newAllocationAsk(allocKey, "app-6", res))
	assert.NilError(t, err, "failed to add ask alloc-1 to app-6")

	// app 6 would be allocated as headroom is nil because no limits configured for 'testuser1' user an
	result = partition.tryAllocate()
	if result == nil || result.Request == nil {
		t.Fatal("allocation did not return any allocation")
	}
	assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
}

func TestPlaceholderAllocationTracking(t *testing.T) {
	const phID3 = "ph-3"
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "1"})
	assert.NilError(t, err, "failed to create resource")

	// add the app with placeholder request
	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	err = partition.AddApplication(app)
	assert.NilError(t, err, "app-1 should have been added to the partition")
	// add three asks for a placeholder and allocate
	ask1 := newAllocationAskTG(phID, appID1, taskGroup, res, true)
	err = app.AddAllocationAsk(ask1)
	assert.NilError(t, err, "failed to add placeholder ask to app")
	ask2 := newAllocationAskTG(phID2, appID1, taskGroup, res, true)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "could not add ask")
	ask3 := newAllocationAskTG(phID3, appID1, taskGroup, res, true)
	err = app.AddAllocationAsk(ask3)
	assert.NilError(t, err, "could not add ask")
	assert.Equal(t, 0, partition.getPhAllocationCount())
	// add & allocate real asks
	ask4 := newAllocationAskTG(allocKey, appID1, taskGroup, res, false)
	err = app.AddAllocationAsk(ask4)
	assert.NilError(t, err, "failed to add ask to app")

	// allocate first placeholder
	result := partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "placeholder ask should have been allocated")
	ph1AllocationKey := result.Request.GetAllocationKey()
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "placeholder not counted as alloc")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder not counted as placeholder")
	result1 := partition.tryPlaceholderAllocate()
	assert.Assert(t, result1 != nil && result1.Request != nil, "ask should have been allocated")
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "should see no change in alloc count")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "should see no change in placeholder count")

	// allocate second placeholder
	result = partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "placeholder ask should have been allocated")
	ph2AllocationKey := result.Request.GetAllocationKey()
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "placeholder not counted as alloc")
	assert.Equal(t, 2, partition.getPhAllocationCount(), "placeholder not counted as placeholder")
	// allocate third placeholder
	result = partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "placeholder ask should have been allocated")
	ph3AllocationKey := result.Request.GetAllocationKey()
	assert.Equal(t, 3, partition.GetTotalAllocationCount(), "placeholder not counted as alloc")
	assert.Equal(t, 3, partition.getPhAllocationCount(), "placeholder not counted as placeholder")

	partition.removeAllocation(&si.AllocationRelease{
		AllocationKey:   ph1AllocationKey,
		ApplicationID:   appID1,
		TerminationType: si.TerminationType_PLACEHOLDER_REPLACED,
	})
	assert.Equal(t, 3, partition.GetTotalAllocationCount(), "placeholder not counted as alloc")
	assert.Equal(t, 2, partition.getPhAllocationCount(), "placeholder should be removed from count")
	partition.removeAllocation(&si.AllocationRelease{
		AllocationKey:   ph2AllocationKey,
		ApplicationID:   appID1,
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	})
	assert.Equal(t, 2, partition.GetTotalAllocationCount(), "placeholder should be removed from alloc count")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder should be removed from count")
	partition.removeAllocation(&si.AllocationRelease{
		AllocationKey:   ph3AllocationKey,
		ApplicationID:   appID1,
		TerminationType: si.TerminationType_TIMEOUT,
	})
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "placeholder should be removed from alloc count")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "placeholder should be removed from count")
}

func TestReservationTracking(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")

	// add to the partition
	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app to partition")
	ask1 := newAllocationAsk(allocKey, appID1, res)
	ask1.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask1)
	assert.NilError(t, err, "failed to add ask")
	ask2 := newAllocationAsk(allocKey2, appID1, res)
	ask2.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask")

	result := partition.tryAllocate() // ask1 occupies node1
	assert.Assert(t, result != nil && result.Request != nil, "no alloc")
	assert.Equal(t, objects.Allocated, result.ResultType)
	allocationKey := result.Request.GetAllocationKey()
	assert.Equal(t, "alloc-1", allocationKey)
	assert.Equal(t, 0, partition.getReservationCount())
	result = partition.tryAllocate() // ask2 gets reserved
	assert.Assert(t, result == nil)
	assert.Equal(t, 1, partition.getReservationCount())

	partition.removeAllocation(&si.AllocationRelease{
		AllocationKey:   allocationKey,
		ApplicationID:   appID1,
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	}) // terminate ask1
	result = partition.tryReservedAllocate() // allocate reservation
	assert.Assert(t, result != nil && result.Request != nil, "no alloc")
	assert.Equal(t, 0, partition.getReservationCount())
	assert.Equal(t, "alloc-2", result.Request.GetAllocationKey())
}

//nolint:funlen
func TestLimitMaxApplications(t *testing.T) {
	testCases := []struct {
		name   string
		limits []configs.Limit
	}{
		{
			name: "specific user",
			limits: []configs.Limit{
				{
					Limit:           "specific user limit",
					Users:           []string{"testuser"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
		{
			name: "specific group",
			limits: []configs.Limit{
				{
					Limit:           "specific group limit",
					Groups:          []string{"testgroup"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
		{
			name: "wildcard user",
			limits: []configs.Limit{
				{
					Limit:           "wildcard user limit",
					Users:           []string{"*"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
		{
			name: "wildcard group",
			limits: []configs.Limit{
				{
					Limit:           "specific group limit",
					Groups:          []string{"nonexistent-group"},
					MaxResources:    map[string]string{"memory": "500", "vcores": "500"},
					MaxApplications: 100,
				},
				{
					Limit:           "wildcard group limit",
					Groups:          []string{"*"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
		{
			name: "specific user lower than specific group limit",
			limits: []configs.Limit{
				{
					Limit:           "specific user limit",
					Users:           []string{"testuser"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
				{
					Limit:           "specific user limit",
					Groups:          []string{"testgroup"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 100,
				},
			},
		},
		{
			name: "specific group lower than specific user limit",
			limits: []configs.Limit{
				{
					Limit:           "specific user limit",
					Users:           []string{"testuser"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 100,
				},
				{
					Limit:           "specific group limit",
					Groups:          []string{"testgroup"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			setupUGM()
			conf := configs.PartitionConfig{
				Name: "default",
				Queues: []configs.QueueConfig{
					{
						Name:      "root",
						Parent:    true,
						SubmitACL: "*",
						Queues: []configs.QueueConfig{
							{
								Name:   "default",
								Parent: false,
								Limits: tc.limits,
							},
						},
					},
				},
				NodeSortPolicy: configs.NodeSortingPolicy{},
			}

			partition, err := newPartitionContext(conf, rmID, nil, false)
			assert.NilError(t, err, "partition create failed")
			defer partition.userGroupCache.Stop()

			// add node1
			nodeRes, err := resources.NewResourceFromConf(map[string]string{"memory": "10", "vcores": "10"})
			assert.NilError(t, err, "failed to create basic resource")
			err = partition.AddNode(newNodeMaxResource("node-1", nodeRes))
			assert.NilError(t, err, "test node1 add failed unexpected")

			resMap := map[string]string{"memory": "2", "vcores": "2"}
			res, err := resources.NewResourceFromConf(resMap)
			assert.NilError(t, err, "Unexpected error when creating resource from map")

			// add app1
			app1 := newApplication(appID1, "default", defQueue)
			err = partition.AddApplication(app1)
			assert.NilError(t, err, "add application to partition should not have failed")
			err = app1.AddAllocationAsk(newAllocationAsk(allocKey, appID1, res))
			assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

			result := partition.tryAllocate()
			if result == nil || result.Request == nil {
				t.Fatal("allocation did not return any allocation")
			}
			assert.Equal(t, result.ResultType, objects.Allocated, "result type is not the expected allocated")
			assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated")
			assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated")

			// add app2
			app2 := newApplication(appID2, "default", defQueue)
			err = partition.AddApplication(app2)
			assert.NilError(t, err, "add application to partition should not have failed")
			err = app2.AddAllocationAsk(newAllocationAsk(allocKey2, appID2, res))
			assert.NilError(t, err, "failed to add ask alloc-2 to app-1")
			assert.Equal(t, app2.CurrentState(), objects.Accepted.String(), "application should have moved to accepted state")

			result = partition.tryAllocate()
			assert.Equal(t, result == nil, true, "allocation should not have happened as max apps reached")
		})
	}
}

//nolint:funlen
func TestLimitMaxApplicationsForReservedAllocation(t *testing.T) {
	testCases := []struct {
		name   string
		limits []configs.Limit
	}{
		{
			name: "specific user",
			limits: []configs.Limit{
				{
					Limit:           "specific user limit",
					Users:           []string{"testuser"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
		{
			name: "specific group",
			limits: []configs.Limit{
				{
					Limit:           "specific group limit",
					Groups:          []string{"testgroup"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
		{
			name: "wildcard user",
			limits: []configs.Limit{
				{
					Limit:           "wildcard user limit",
					Users:           []string{"*"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
		{
			name: "wildcard group",
			limits: []configs.Limit{
				{
					Limit:           "specific group limit",
					Groups:          []string{"nonexistent-group"},
					MaxResources:    map[string]string{"memory": "500", "vcores": "500"},
					MaxApplications: 100,
				},
				{
					Limit:           "wildcard group limit",
					Groups:          []string{"*"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
		{
			name: "specific user lower than specific group limit",
			limits: []configs.Limit{
				{
					Limit:           "specific user limit",
					Users:           []string{"testuser"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
				{
					Limit:           "specific user limit",
					Groups:          []string{"testgroup"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 100,
				},
			},
		},
		{
			name: "specific group lower than specific user limit",
			limits: []configs.Limit{
				{
					Limit:           "specific user limit",
					Users:           []string{"testuser"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 100,
				},
				{
					Limit:           "specific group limit",
					Groups:          []string{"testgroup"},
					MaxResources:    map[string]string{"memory": "5", "vcores": "5"},
					MaxApplications: 1,
				},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			setupUGM()
			conf := configs.PartitionConfig{
				Name: "default",
				Queues: []configs.QueueConfig{
					{
						Name:      "root",
						Parent:    true,
						SubmitACL: "*",
						Queues: []configs.QueueConfig{
							{
								Name:   "default",
								Parent: false,
								Limits: tc.limits,
							},
						},
					},
				},
				NodeSortPolicy: configs.NodeSortingPolicy{},
			}

			partition, err := newPartitionContext(conf, rmID, nil, false)
			assert.NilError(t, err, "partition create failed")
			defer partition.userGroupCache.Stop()

			// add node1
			nodeRes, err := resources.NewResourceFromConf(map[string]string{"memory": "10", "vcores": "10"})
			assert.NilError(t, err, "failed to create basic resource")
			node := newNodeMaxResource("node-1", nodeRes)
			err = partition.AddNode(node)
			assert.NilError(t, err, "test node1 add failed unexpected")

			resMap := map[string]string{"memory": "2", "vcores": "2"}
			res, err := resources.NewResourceFromConf(resMap)
			assert.NilError(t, err, "Unexpected error when creating resource from map")

			// add app1
			app1 := newApplication(appID1, "default", defQueue)
			err = partition.AddApplication(app1)
			assert.NilError(t, err, "add application to partition should not have failed")
			app1AllocAsk := newAllocationAsk(allocKey, appID1, res)
			err = app1.AddAllocationAsk(app1AllocAsk)
			assert.NilError(t, err, "failed to add ask alloc-1 to app-1")

			partition.reserve(app1, node, app1AllocAsk)
			result := partition.tryReservedAllocate()
			if result == nil || result.Request == nil {
				t.Fatal("allocation did not return any allocation")
			}
			assert.Equal(t, result.ResultType, objects.AllocatedReserved, "result type is not the expected allocated reserved")
			assert.Equal(t, result.Request.GetApplicationID(), appID1, "expected application app-1 to be allocated reserved")
			assert.Equal(t, result.Request.GetAllocationKey(), allocKey, "expected ask alloc-1 to be allocated reserved")

			// add app2
			app2 := newApplication(appID2, "default", defQueue)
			err = partition.AddApplication(app2)
			assert.NilError(t, err, "add application to partition should not have failed")
			app2AllocAsk := newAllocationAsk(allocKey2, appID2, res)
			err = app2.AddAllocationAsk(app2AllocAsk)
			assert.NilError(t, err, "failed to add ask alloc-2 to app-1")
			assert.Equal(t, app2.CurrentState(), objects.Accepted.String(), "application should have moved to accepted state")

			partition.reserve(app2, node, app2AllocAsk)
			result = partition.tryReservedAllocate()
			assert.Assert(t, result == nil, "allocation should not have happened as max apps reached")
		})
	}
}

func TestCalculateOutstandingRequests(t *testing.T) {
	partition, err := newBasePartition()
	assert.NilError(t, err, "unable to create partition: %v", err)
	defer partition.userGroupCache.Stop()

	// no application&asks
	requests := partition.calculateOutstandingRequests()
	assert.Equal(t, 0, len(requests))

	// two applications with no asks
	app1 := newApplication(appID1, "test", "root.default")
	app2 := newApplication(appID2, "test", "root.default")
	err = partition.AddApplication(app1)
	assert.NilError(t, err)
	err = partition.AddApplication(app2)
	assert.NilError(t, err)
	requests = partition.calculateOutstandingRequests()
	assert.Equal(t, 0, len(requests))

	// new asks for the two apps, but the scheduler hasn't processed them
	askResource := resources.NewResourceFromMap(map[string]resources.Quantity{
		"vcores": 1,
		"memory": 1,
	})
	siAsk1 := &si.Allocation{
		AllocationKey:    "ask-uuid-1",
		ApplicationID:    appID1,
		ResourcePerAlloc: askResource.ToProto(),
	}
	siAsk2 := &si.Allocation{
		AllocationKey:    "ask-uuid-2",
		ApplicationID:    appID1,
		ResourcePerAlloc: askResource.ToProto(),
	}
	siAsk3 := &si.Allocation{
		AllocationKey:    "ask-uuid-3",
		ApplicationID:    appID2,
		ResourcePerAlloc: askResource.ToProto(),
	}
	addedAsk, _, err := partition.UpdateAllocation(objects.NewAllocationFromSI(siAsk1))
	assert.NilError(t, err)
	assert.Check(t, addedAsk)
	addedAsk, _, err = partition.UpdateAllocation(objects.NewAllocationFromSI(siAsk2))
	assert.NilError(t, err)
	assert.Check(t, addedAsk)
	addedAsk, _, err = partition.UpdateAllocation(objects.NewAllocationFromSI(siAsk3))
	assert.NilError(t, err)
	assert.Check(t, addedAsk)
	requests = partition.calculateOutstandingRequests()
	assert.Equal(t, 0, len(requests))

	// mark asks as attempted
	app1.GetAllocationAsk("ask-uuid-1").SetSchedulingAttempted(true)
	app1.GetAllocationAsk("ask-uuid-2").SetSchedulingAttempted(true)
	app2.GetAllocationAsk("ask-uuid-3").SetSchedulingAttempted(true)
	requests = partition.calculateOutstandingRequests()
	total := resources.NewResource()
	expectedTotal := resources.NewResourceFromMap(map[string]resources.Quantity{
		"memory": 3,
		"vcores": 3,
	})
	for _, req := range requests {
		total.AddTo(req.GetAllocatedResource())
	}
	assert.Equal(t, 3, len(requests))
	assert.Assert(t, resources.Equals(expectedTotal, total), "total resource expected: %v, got: %v", expectedTotal, total)
}

func TestPlaceholderAllocationAndReplacementAfterRecovery(t *testing.T) {
	// verify the following (YUNIKORN-2562):
	// 1. Have a recovered, existing PH allocation (ph-1) from a node with task group "tg-1"
	// 2. Have a new PH ask (ph-2) with task group "tg-2"
	// 3. Have a real ask with task group "tg-1"
	// 4. EXPECTED: successful allocation for the pending ask (ph-2)
	// 5. EXPECTED: successful placeholder allocation (replacement)
	// 6. EXPECTED: successful removal of ph-1 allocation
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add a new app
	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")

	// add a node with allocation
	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node1 := newNodeMaxResource(nodeID1, nodeRes)
	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	ph := newAllocationTG("placeholder", appID1, nodeID1, taskGroup, appRes, true)
	err = partition.AddNode(node1)
	assert.NilError(t, err)
	_, allocCreated, err := partition.UpdateAllocation(ph)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)

	// add a placeholder ask with a different taskgroup
	phAsk2 := newAllocationAskTG("placeholder2", appID1, "tg-2", appRes, true)
	err = app.AddAllocationAsk(phAsk2)
	assert.NilError(t, err, "failed to add placeholder ask")

	realAsk := newAllocationAskTG("real-alloc", appID1, taskGroup, appRes, false)
	err = app.AddAllocationAsk(realAsk)
	assert.NilError(t, err, "failed to add real ask")

	// get an allocation for "placeholder2"
	result := partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "no allocation occurred")
	assert.Equal(t, objects.Allocated, result.ResultType)
	assert.Equal(t, "placeholder2", result.Request.GetAllocationKey())
	assert.Equal(t, "tg-2", result.Request.GetTaskGroup())
	assert.Equal(t, "node-1", result.NodeID)

	// real allocation gets replaced
	result = partition.tryPlaceholderAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "no placeholder replacement occurred")
	assert.Equal(t, objects.Replaced, result.ResultType)
	assert.Equal(t, "real-alloc", result.Request.GetAllocationKey())
	assert.Equal(t, "tg-1", result.Request.GetTaskGroup())

	// remove the terminated placeholder allocation
	released, confirmed := partition.removeAllocation(&si.AllocationRelease{
		ApplicationID:   appID1,
		TerminationType: si.TerminationType_PLACEHOLDER_REPLACED,
		AllocationKey:   "placeholder",
	})
	assert.Assert(t, released == nil, "unexpected released allocation")
	assert.Assert(t, confirmed != nil, "expected to have a confirmed allocation")
	assert.Equal(t, "real-alloc", confirmed.GetAllocationKey())
	assert.Equal(t, "tg-1", confirmed.GetTaskGroup())
}

//nolint:funlen
func TestForeignAllocation(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node := newNodeMaxResource(nodeID1, nodeRes)
	err = partition.AddNode(node)
	assert.NilError(t, err)

	// error: adding request (non-allocation)
	req := newForeignRequest("foreign-nonalloc")
	reqCreated, allocCreated, err := partition.UpdateAllocation(req)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, !allocCreated)
	assert.Error(t, err, "trying to add a foreign request (non-allocation) foreign-nonalloc")
	assert.Equal(t, 0, len(partition.foreignAllocs))

	// error: empty node ID
	req = newForeignAllocation(foreignAlloc1, "", resources.Zero)
	reqCreated, allocCreated, err = partition.UpdateAllocation(req)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, !allocCreated)
	assert.Error(t, err, "node ID is empty for allocation foreign-alloc-1")
	assert.Equal(t, 0, len(partition.foreignAllocs))

	// error: no node found
	req = newForeignAllocation(foreignAlloc1, nodeID2, resources.Zero)
	reqCreated, allocCreated, err = partition.UpdateAllocation(req)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, !allocCreated)
	assert.Error(t, err, "failed to find node node-2 for allocation foreign-alloc-1")
	assert.Equal(t, 0, len(partition.foreignAllocs))

	// add new allocation
	allocRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	req = newForeignAllocation(foreignAlloc1, nodeID1, allocRes)
	reqCreated, allocCreated, err = partition.UpdateAllocation(req)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, allocCreated)
	assert.NilError(t, err)
	assert.Equal(t, 1, len(partition.foreignAllocs))
	assert.Equal(t, 0, len(node.GetYunikornAllocations()))
	assert.Assert(t, node.GetAllocation(foreignAlloc1) != nil)
	occupied := node.GetOccupiedResource().Clone()
	available := node.GetAvailableResource().Clone()
	allocated := node.GetAllocatedResource().Clone()
	assert.Assert(t, resources.Equals(occupied, allocRes), "occupied resources has been calculated incorrectly")
	assert.Assert(t, resources.Equals(allocated, resources.Zero), "allocated resources has changed")
	expectedAvailable := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 9})
	assert.Assert(t, resources.Equals(available, expectedAvailable), "available resources has been calculated incorrectly")

	// update resources
	updatedRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2})
	update := newForeignAllocation(foreignAlloc1, nodeID1, updatedRes)
	reqCreated, allocCreated, err = partition.UpdateAllocation(update)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, !allocCreated)
	assert.NilError(t, err)
	updatedOccupied := node.GetOccupiedResource().Clone()
	updatedAvailable := node.GetAvailableResource().Clone()
	updatedAllocated := node.GetAllocatedResource().Clone()
	assert.Assert(t, resources.Equals(updatedOccupied, updatedRes), "occupied resources has been updated incorrectly")
	assert.Assert(t, resources.Equals(updatedAllocated, resources.Zero), "allocated resources has changed")
	expectedAvailable = resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8})
	assert.Assert(t, resources.Equals(updatedAvailable, expectedAvailable), "available resources has been updated incorrectly")
	assert.Assert(t, partition.foreignAllocs[foreignAlloc1] == update, "partition foreignAllocs map was not updated")

	// update resources on an already-preempted foreign allocation preserves preempted state
	assert.NilError(t, update.MarkPreempted())
	updatePreempted := newForeignAllocation(foreignAlloc1, nodeID1, updatedRes)
	reqCreated, allocCreated, err = partition.UpdateAllocation(updatePreempted)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, !allocCreated)
	assert.NilError(t, err)
	assert.Assert(t, node.GetAllocation(foreignAlloc1).IsPreempted(), "node foreign allocation lost preempted state")
	assert.Assert(t, partition.foreignAllocs[foreignAlloc1].IsPreempted(), "partition foreign allocation lost preempted state")
	update = updatePreempted

	// simulate update error
	node.RemoveAllocation(foreignAlloc1)
	reqCreated, allocCreated, err = partition.UpdateAllocation(update) // should re-add alloc object to the node
	assert.Assert(t, !reqCreated)
	assert.Assert(t, !allocCreated)
	assert.NilError(t, err)
	assert.Assert(t, node.GetAllocation(foreignAlloc1) != nil)
	assert.Assert(t, resources.Equals(updatedOccupied, updatedRes), "occupied resources has been updated incorrectly")
	assert.Assert(t, resources.Equals(updatedAllocated, resources.Zero), "allocated resources has changed")
	expectedAvailable = resources.NewResourceFromMap(map[string]resources.Quantity{"first": 8})
	assert.Assert(t, resources.Equals(updatedAvailable, expectedAvailable), "available resources has been updated incorrectly")

	// remove allocation
	released, confirmed := partition.removeAllocation(&si.AllocationRelease{
		AllocationKey: foreignAlloc1,
	})
	assert.Assert(t, released == nil)
	assert.Assert(t, confirmed == nil)
	assert.Equal(t, 0, len(partition.foreignAllocs))
	assert.Equal(t, 0, len(node.GetYunikornAllocations()))
	assert.Assert(t, node.GetAllocation(foreignAlloc1) == nil)

	// add + simulate removal failure
	req = newForeignAllocation(foreignAlloc2, nodeID1, allocRes)
	reqCreated, allocCreated, err = partition.UpdateAllocation(req)
	assert.NilError(t, err)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, allocCreated)
	partition.nodes.RemoveNode("node-1") // node gets removed
	released, confirmed = partition.removeAllocation(&si.AllocationRelease{
		AllocationKey: foreignAlloc2,
	})
	assert.Assert(t, released == nil)
	assert.Assert(t, confirmed == nil)
	assert.Equal(t, 0, len(partition.foreignAllocs))
	assert.Equal(t, 0, len(node.GetYunikornAllocations()))
}

// partitionLockListener records if the partition lock is held when the node notifies its listeners
type partitionLockListener struct {
	pc      *PartitionContext
	updates int
	locked  bool
}

func (l *partitionLockListener) NodeUpdated(_ *objects.Node) {
	l.updates++
	if l.pc.TryRLock() {
		l.pc.RUnlock()
	} else {
		l.locked = true
	}
}

func TestRemoveForeignAllocationNotifyWithoutLock(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	node := newNodeMaxResource(nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10}))
	assert.NilError(t, partition.AddNode(node))
	_, allocCreated, err := partition.UpdateAllocation(newForeignAllocation(foreignAlloc1, nodeID1, resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})))
	assert.NilError(t, err)
	assert.Assert(t, allocCreated)

	listener := &partitionLockListener{pc: partition}
	node.AddListener(listener)
	released, confirmed := partition.removeAllocation(&si.AllocationRelease{
		AllocationKey: foreignAlloc1,
	})
	assert.Assert(t, released == nil)
	assert.Assert(t, confirmed == nil)
	assert.Assert(t, node.GetAllocation(foreignAlloc1) == nil, "foreign allocation not removed from the node")
	assert.Equal(t, 1, listener.updates, "listener update expected")
	assert.Assert(t, !listener.locked, "partition lock held while notifying the node listeners")
}

// TestForeignAllocationMarkPreemptedError tests the error handling when marking a released allocation as preempted
func TestForeignAllocationMarkPreemptedError(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node := newNodeMaxResource(nodeID1, nodeRes)
	err = partition.AddNode(node)
	assert.NilError(t, err)

	allocRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	req := newForeignAllocation(foreignAlloc1, nodeID1, allocRes)
	reqCreated, allocCreated, err := partition.UpdateAllocation(req)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, allocCreated)
	assert.NilError(t, err)
	assert.Equal(t, 1, len(partition.foreignAllocs))

	// Mark the first allocation as preempted
	assert.NilError(t, req.MarkPreempted())
	assert.Assert(t, req.IsPreempted(), "allocation should be marked as preempted")

	// Create an update allocation that will be marked as released
	// (simulating an edge case where the new allocation is already released)
	updateRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2})
	updateReq := newForeignAllocation(foreignAlloc1, nodeID1, updateRes)
	// Mark the update allocation as released before updating
	assert.NilError(t, updateReq.SetReleased(true))

	// When UpdateAllocation is called with the preempted existing allocation and
	// a released new allocation, getOrStoreForeignAlloc will try to MarkPreempted
	// on the new allocation, which will fail gracefully with an error
	reqCreated, allocCreated, err = partition.UpdateAllocation(updateReq)
	assert.Assert(t, !reqCreated)
	assert.Assert(t, !allocCreated)
	assert.NilError(t, err, "UpdateAllocation should not error even if MarkPreempted fails")

	// The foreign allocation in the partition map should still be updated to the new one
	// even though MarkPreempted failed
	assert.Assert(t, partition.foreignAllocs[foreignAlloc1] == updateReq, "partition foreignAllocs map should be updated with new allocation")
}

func TestAppSchedulingOrderFIFO(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	conf := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues: []configs.QueueConfig{
					{
						Name:       "default",
						Parent:     false,
						Properties: map[string]string{configs.ApplicationSortPolicy: policies.FifoSortPolicy.String()},
					},
				},
			},
		},
		PlacementRules: nil,
		Limits:         nil,
		NodeSortPolicy: configs.NodeSortingPolicy{},
	}
	err = partition.updatePartitionDetails(conf)
	assert.NilError(t, err, "unable to update partition config")

	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node := newNodeMaxResource(nodeID1, nodeRes)
	err = partition.AddNode(node)
	assert.NilError(t, err)

	app1 := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app1)
	assert.NilError(t, err, "could not add application")
	app2 := newApplication(appID2, "default", defQueue)
	err = partition.AddApplication(app2)
	assert.NilError(t, err, "could not add application")

	// add two asks to app2 first
	app2AskRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 2})

	app2Ask1 := newAllocationAskAll("app2-alloc-1", appID2, "", app2AskRes, 0, false, map[string]string{
		siCommon.CreationTime: "100",
	})
	err = app2.AddAllocationAsk(app2Ask1)
	assert.NilError(t, err, "could not add ask")
	app2Ask2 := newAllocationAskAll("app2-alloc-2", appID2, "", app2AskRes, 0, false, map[string]string{
		siCommon.CreationTime: "50",
	})
	err = app2.AddAllocationAsk(app2Ask2)
	assert.NilError(t, err, "could not add ask")
	app2Ask3 := newAllocationAskAll("app2-alloc-3", appID2, "", app2AskRes, 0, false, map[string]string{
		siCommon.CreationTime: "150",
	})
	err = app2.AddAllocationAsk(app2Ask3)
	assert.NilError(t, err, "could not add ask")

	askRes1 := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	app1Ask1 := newAllocationAskAll("app1-alloc-1", appID1, "", askRes1, 0, false, map[string]string{
		siCommon.CreationTime: "1000",
	})
	err = app1.AddAllocationAsk(app1Ask1)
	assert.NilError(t, err, "could not add ask")
	app1Ask2 := newAllocationAskAll("app1-alloc-2", appID1, "", askRes1, 0, false, map[string]string{
		siCommon.CreationTime: "1100",
	})
	err = app1.AddAllocationAsk(app1Ask2)
	assert.NilError(t, err, "could not add ask")

	// the two asks from app2 should be scheduled
	alloc := partition.tryAllocate()
	assert.Assert(t, alloc != nil, "no allocation was made")
	assert.Equal(t, "app2-alloc-2", alloc.Request.GetAllocationKey())
	alloc = partition.tryAllocate()
	assert.Assert(t, alloc != nil, "no allocation was made")
	assert.Equal(t, "app2-alloc-1", alloc.Request.GetAllocationKey())

	// add existing allocation to appID1 - should change scheduling order
	allocExisting := newAllocationAllTags("allocExisting", appID1, nodeID1, "",
		resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1}), 0, false, map[string]string{
			siCommon.CreationTime: "30", // older than app2Ask2 (alloc-3)
		})
	err = app1.AddAllocation(allocExisting)
	assert.NilError(t, err)

	// should schedule from app-1
	alloc = partition.tryAllocate()
	assert.Assert(t, alloc != nil, "no allocation was made")
	assert.Equal(t, "app1-alloc-1", alloc.Request.GetAllocationKey())

	alloc = partition.tryAllocate()
	assert.Assert(t, alloc != nil, "no allocation was made")
	assert.Equal(t, "app1-alloc-2", alloc.Request.GetAllocationKey())

	// latest from app-2 again
	alloc = partition.tryAllocate()
	assert.Assert(t, alloc != nil, "no allocation was made")
	assert.Equal(t, "app2-alloc-3", alloc.Request.GetAllocationKey())
}

func TestApplicationBackoff(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	conf := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues: []configs.QueueConfig{
					{
						Name:   "default",
						Parent: false,
						Properties: map[string]string{
							configs.ApplicationUnschedulableAsksBackoff: "2",
						},
					},
				},
			},
		},
	}
	err = partition.updatePartitionDetails(conf)
	assert.NilError(t, err, "unable to update partition config")

	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node1 := newNodeMaxResource(nodeID1, nodeRes)
	err = partition.AddNode(node1)
	assert.NilError(t, err)
	node2 := newNodeMaxResource(nodeID2, nodeRes)
	err = partition.AddNode(node2)
	assert.NilError(t, err)

	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "could not add application")

	askRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 15})
	app1Ask1 := newAllocationAsk("alloc-1", appID1, askRes)
	err = app.AddAllocationAsk(app1Ask1)
	assert.NilError(t, err, "could not add ask")
	app1Ask2 := newAllocationAsk("alloc-2", appID1, askRes)
	err = app.AddAllocationAsk(app1Ask2)
	assert.NilError(t, err, "could not add ask")
	app1Ask3 := newAllocationAsk("alloc-3", appID1, askRes)
	err = app.AddAllocationAsk(app1Ask3)
	assert.NilError(t, err, "could not add ask")

	beforeAlloc := time.Now()
	partition.tryAllocate()
	deadline := app.GetBackoffDeadline()
	assert.Assert(t, !deadline.IsZero())
	assert.Assert(t, deadline.After(beforeAlloc))
}

func TestUpdateResolver(t *testing.T) {
	conf := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues:    nil,
			},
		},
		UserGroupResolver: configs.UserGroupResolver{
			Type: "test",
		},
	}
	partition, err := newPartitionContext(conf, "resolver", &ClusterContext{}, false)
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()
	assert.Equal(t, partition.GetUserGroupResolverType(), "test", "expected test resolver to be set based on config")
	conf.UserGroupResolver.Type = "ldap"
	err = partition.updatePartitionDetails(conf)
	assert.NilError(t, err, "unable to update partition config")
	assert.Equal(t, partition.GetUserGroupResolverType(), "test", "resolver cannot be updated on running partition")
}

// TestRemoveAllocationSchedulingFailedOnRM verifies that a SCHEDULING_FAILED_ON_RM release rolls the
// allocation back to a pending ask: allocation count decrements, node allocation is removed, and the
// queue allocated resource is decremented. The function must return nil, nil (no echo to the shim).
func TestRemoveAllocationSchedulingFailedOnRM(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10})
	node := setupNode(t, nodeID1, partition, nodeRes)

	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application failed")

	askRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1})

	// Add a pending ask, then transition it to allocated on nodeID1.
	ask := newAllocationAsk(allocKey, appID1, askRes)
	_, _, err = partition.UpdateAllocation(ask)
	assert.NilError(t, err, "add ask failed")

	alloc := newAllocation(allocKey, appID1, nodeID1, askRes)
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err, "transition to allocated failed")
	assert.Check(t, allocCreated, "allocation should have been created")

	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "allocation count should be 1 before rollback")
	assert.Assert(t, node.GetAllocation(allocKey) != nil, "node should have the allocation before rollback")
	queueAllocBefore := partition.GetQueue(defQueue).GetAllocatedResource().Clone()
	assert.Assert(t, resources.StrictlyGreaterThanZero(queueAllocBefore), "queue should have allocated resources before rollback")

	release := &si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   appID1,
		AllocationKey:   allocKey,
		TerminationType: si.TerminationType_SCHEDULING_FAILED_ON_RM,
	}
	released, confirmed := partition.removeAllocation(release)

	assert.Assert(t, released == nil, "SCHEDULING_FAILED_ON_RM should not echo released allocations to the shim")
	assert.Assert(t, confirmed == nil, "SCHEDULING_FAILED_ON_RM should not return a confirmed allocation")
	assert.Equal(t, 0, partition.GetTotalAllocationCount(), "allocation count should be 0 after rollback")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "rollback of a normal allocation should not change the placeholder count")
	assert.Assert(t, node.GetAllocation(allocKey) == nil, "node should not have the allocation after rollback")
	assert.Assert(t, resources.IsZero(partition.GetQueue(defQueue).GetAllocatedResource()), "queue allocated resource should be zero after rollback")
	assert.Assert(t, resources.StrictlyGreaterThanZero(app.GetPendingResource()), "ask should be pending again after rollback")
}

// TestRemoveAllocationSchedulingFailedOnRMRollbackError verifies that when RollbackAllocation returns an
// error (allocation key not found in app), removeAllocation logs a warning and returns nil, nil without
// modifying the allocation count.
func TestRemoveAllocationSchedulingFailedOnRMRollbackError(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10})
	setupNode(t, nodeID1, partition, nodeRes)

	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application failed")

	askRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1})
	ask := newAllocationAsk(allocKey, appID1, askRes)
	_, _, err = partition.UpdateAllocation(ask)
	assert.NilError(t, err, "add ask failed")

	alloc := newAllocation(allocKey, appID1, nodeID1, askRes)
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err, "transition to allocated failed")
	assert.Check(t, allocCreated)

	// Use a non-existent allocation key to force RollbackAllocation to fail.
	release := &si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   appID1,
		AllocationKey:   "does-not-exist",
		TerminationType: si.TerminationType_SCHEDULING_FAILED_ON_RM,
	}
	released, confirmed := partition.removeAllocation(release)

	assert.Assert(t, released == nil, "should return nil on rollback error")
	assert.Assert(t, confirmed == nil, "should return nil on rollback error")
	// Allocation count must be unchanged since the rollback failed.
	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "allocation count should be unchanged after failed rollback")
}

// TestRemoveAllocationSchedulingFailedOnRMNodeNotFound verifies that when the node referenced by the
// allocation has already been removed, the rollback still succeeds: the allocation is removed from the
// app and queue, the allocation count is decremented, and the function returns nil, nil.
func TestRemoveAllocationSchedulingFailedOnRMNodeNotFound(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10})
	setupNode(t, nodeID1, partition, nodeRes)

	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application failed")

	askRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1})
	ask := newAllocationAsk(allocKey, appID1, askRes)
	_, _, err = partition.UpdateAllocation(ask)
	assert.NilError(t, err, "add ask failed")

	alloc := newAllocation(allocKey, appID1, nodeID1, askRes)
	_, allocCreated, err := partition.UpdateAllocation(alloc)
	assert.NilError(t, err, "transition to allocated failed")
	assert.Check(t, allocCreated)

	assert.Equal(t, 1, partition.GetTotalAllocationCount(), "allocation count should be 1 before rollback")

	// Remove the node to simulate it disappearing before the shim sends the failure release.
	partition.nodes.RemoveNode(nodeID1)

	release := &si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   appID1,
		AllocationKey:   allocKey,
		TerminationType: si.TerminationType_SCHEDULING_FAILED_ON_RM,
	}
	released, confirmed := partition.removeAllocation(release)

	assert.Assert(t, released == nil, "SCHEDULING_FAILED_ON_RM should not echo released allocations to the shim")
	assert.Assert(t, confirmed == nil, "SCHEDULING_FAILED_ON_RM should not return a confirmed allocation")
	assert.Equal(t, 0, partition.GetTotalAllocationCount(), "allocation count should be decremented even when node is missing")
	assert.Assert(t, resources.IsZero(partition.GetQueue(defQueue).GetAllocatedResource()), "queue resource should be zero after rollback")
	assert.Assert(t, resources.StrictlyGreaterThanZero(app.GetPendingResource()), "ask should be pending again after rollback")
}

// TestRemoveAllocationSchedulingFailedOnRMPlaceholder verifies that a placeholder rolled back after a bind
// failure is no longer tracked as a placeholder by the app and the partition, and is counted once when it is
// allocated again.
func TestRemoveAllocationSchedulingFailedOnRMPlaceholder(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 10})
	setupNode(t, nodeID1, partition, nodeRes)

	phRes := resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": 1})
	app := newApplicationTG(appID1, "default", defQueue, resources.Multiply(phRes, 2))
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application failed")
	err = app.AddAllocationAsk(newAllocationAskTG(phID, appID1, taskGroup, phRes, true))
	assert.NilError(t, err, "failed to add placeholder ask ph-1 to app")
	err = app.AddAllocationAsk(newAllocationAskTG(phID2, appID1, taskGroup, phRes, true))
	assert.NilError(t, err, "failed to add placeholder ask ph-2 to app")

	result := partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "placeholder should have been allocated")
	assert.Equal(t, 1, partition.getPhAllocationCount(), "placeholder allocation should be registered")

	released, confirmed := partition.removeAllocation(&si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   appID1,
		AllocationKey:   result.Request.GetAllocationKey(),
		TerminationType: si.TerminationType_SCHEDULING_FAILED_ON_RM,
	})
	assert.Assert(t, released == nil, "SCHEDULING_FAILED_ON_RM should not echo released allocations to the shim")
	assert.Assert(t, confirmed == nil, "SCHEDULING_FAILED_ON_RM should not return a confirmed allocation")
	assert.Equal(t, 0, partition.GetTotalAllocationCount(), "allocation count should be 0 after rollback")
	assert.Equal(t, 0, partition.getPhAllocationCount(), "placeholder count should be 0 after rollback")
	assert.Assert(t, resources.IsZero(app.GetPlaceholderResource()), "app placeholder resource should be zero after rollback, got %v", app.GetPlaceholderResource())
	assert.Assert(t, resources.IsZero(app.GetAllocatedResource()), "app allocated resource should be zero after rollback, got %v", app.GetAllocatedResource())

	result = partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "rolled back placeholder should have been allocated again")
	assert.Assert(t, app.IsAccepted(), "app should wait for the second placeholder, got state %s", app.CurrentState())
	result = partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "second placeholder should have been allocated")
	assert.Assert(t, app.IsRunning(), "app should be running once all placeholders are allocated, got state %s", app.CurrentState())
	assert.Equal(t, 2, partition.getPhAllocationCount(), "both placeholder allocations should be registered once")
	assert.Assert(t, resources.Equals(app.GetPlaceholderResource(), resources.Multiply(phRes, 2)), "app placeholder resource should count both placeholders once, got %v", app.GetPlaceholderResource())
	assert.Assert(t, resources.IsZero(app.GetAllocatedResource()), "app allocated resource should be zero, got %v", app.GetAllocatedResource())
}

func TestRemoveAppWithReservations(t *testing.T) {
	setupUGM()
	partition := createQueuesNodes(t)
	assert.Assert(t, partition != nil, "partition create failed")
	defer partition.userGroupCache.Stop()

	app := newApplication(appID1, "default", "root.parent.sub-leaf")
	res, err := resources.NewResourceFromConf(map[string]string{"vcore": "10"})
	assert.NilError(t, err, "failed to create resource")

	err = partition.AddApplication(app)
	assert.NilError(t, err, "failed to add app to partition")

	ask1 := newAllocationAsk(allocKey, appID1, res)
	ask1.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask1)
	assert.NilError(t, err, "failed to add ask")
	ask2 := newAllocationAsk(allocKey2, appID1, res)
	ask2.SetRequiredNode(nodeID1)
	err = app.AddAllocationAsk(ask2)
	assert.NilError(t, err, "failed to add ask")

	// ask1 occupies node1
	result := partition.tryAllocate()
	assert.Assert(t, result != nil && result.Request != nil, "no alloc")
	assert.Equal(t, objects.Allocated, result.ResultType)
	assert.Equal(t, 0, partition.getReservationCount())

	// ask2 gets reserved
	result = partition.tryAllocate()
	assert.Assert(t, result == nil)
	assert.Equal(t, 1, partition.getReservationCount())

	// remove the application - reservation count must be decremented
	partition.removeApplication(appID1)
	assert.Equal(t, 0, partition.getReservationCount())
}

func TestRemoveAllocationPlaceholderReplacedWithoutReplacement(t *testing.T) {
	setupUGM()
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	defer partition.userGroupCache.Stop()

	// add a new app
	app := newApplication(appID1, "default", defQueue)
	err = partition.AddApplication(app)
	assert.NilError(t, err, "add application to partition should not have failed")

	// add a node with placeholder allocation
	nodeRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 10})
	node1 := newNodeMaxResource(nodeID1, nodeRes)
	appRes := resources.NewResourceFromMap(map[string]resources.Quantity{"first": 1})
	ph := newAllocationTG("placeholder", appID1, nodeID1, taskGroup, appRes, true)
	err = partition.AddNode(node1)
	assert.NilError(t, err)
	_, allocCreated, err := partition.UpdateAllocation(ph)
	assert.NilError(t, err)
	assert.Check(t, allocCreated)
	assert.Equal(t, 1, partition.GetTotalAllocationCount())
	assert.Assert(t, resources.Equals(partition.GetQueue(defQueue).GetAllocatedResource(), appRes))

	// Release with PLACEHOLDER_REPLACED when no replacement was ever linked (ph.GetRelease() == nil)
	release := &si.AllocationRelease{
		PartitionName:   partition.Name,
		ApplicationID:   appID1,
		AllocationKey:   "placeholder",
		TerminationType: si.TerminationType_PLACEHOLDER_REPLACED,
	}

	released, confirmed := partition.removeAllocation(release)
	assert.Assert(t, confirmed == nil, "confirmed allocation should be nil when no replacement exists")
	assert.Equal(t, 1, len(released), "placeholder should be in released list")
	assert.Equal(t, 0, partition.GetTotalAllocationCount(), "allocation count should be 0 after placeholder removed")
	assert.Assert(t, node1.GetAllocation("placeholder") == nil, "placeholder should be removed from node")
	assert.Assert(t, resources.IsZero(partition.GetQueue(defQueue).GetAllocatedResource()), "queue resource should be zero after placeholder removed")
}

func TestPartitionStates(t *testing.T) {
	p := createPartitionContext(t)
	err := p.handlePartitionEvent(objects.Stop)
	if err != nil || !p.isStopped() {
		t.Errorf("partition is not marked stopped: %v", err)
	}
	err = p.handlePartitionEvent(objects.Start)
	if err != nil || !p.IsRunning() {
		t.Errorf("partition is not marked running: %v", err)
	}
	err = p.handlePartitionEvent(objects.Remove)
	if err != nil || !p.isDraining() {
		t.Errorf("partition is not marked draining: %v", err)
	}
	err = p.handlePartitionEvent(objects.Start)
	if err != nil || !p.IsRunning() {
		t.Errorf("partition is not marked running: %v", err)
	}
}

type resOrderConfig struct {
	props  map[string]string
	limits []configs.Limit
	max    map[string]string
}

type resOrderApp struct {
	id      string
	prio    int32
	created int64
	usage   int
}

func resOrderVcore(n int) *resources.Resource {
	return resources.NewResourceFromMap(map[string]resources.Quantity{"vcore": resources.Quantity(n)})
}

func resOrderAsk(key, appID string, vcore int, prio int32, created int64, tags map[string]string) *objects.Allocation {
	if tags == nil {
		tags = map[string]string{}
	}
	if created != 0 {
		tags[siCommon.CreationTime] = strconv.FormatInt(created, 10)
	}
	return newAllocationAskAll(key, appID, "", resOrderVcore(vcore), prio, false, tags)
}

// One leaf queue and nodes of 10 vcore, each holding a filler pod of 6, so an ask of 5 fits no node.
func newResOrderPartition(t *testing.T, nodes int, cfg resOrderConfig) *PartitionContext {
	t.Helper()
	setupUGM()
	partition, err := newPartitionContext(configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{{
			Name:      "root",
			Parent:    true,
			SubmitACL: "*",
			Queues: []configs.QueueConfig{
				{Name: "default", Properties: cfg.props, Limits: cfg.limits, Resources: configs.Resources{Max: cfg.max}},
				{Name: "filler"},
			},
		}},
	}, rmID, nil, false)
	assert.NilError(t, err)
	t.Cleanup(partition.userGroupCache.Stop)
	filler := newApplication("filler", "test", "root.filler")
	assert.NilError(t, partition.AddApplication(filler))
	for i := 1; i <= nodes; i++ {
		assert.NilError(t, partition.AddNode(newNodeMaxResource(fmt.Sprintf("node-%d", i), resOrderVcore(10))))
		assert.NilError(t, filler.AddAllocationAsk(resOrderAsk(fmt.Sprintf("filler-%d", i), "filler", 6, 1, 0, nil)))
		assert.Assert(t, partition.tryAllocate() != nil, "filler %d not placed", i)
	}
	return partition
}

func resOrderReleaseFiller(t *testing.T, partition *PartitionContext, node int) {
	t.Helper()
	released, _ := partition.removeAllocation(&si.AllocationRelease{
		PartitionName:   "test",
		ApplicationID:   "filler",
		AllocationKey:   fmt.Sprintf("filler-%d", node),
		TerminationType: si.TerminationType_STOPPED_BY_RM,
	})
	assert.Equal(t, 1, len(released), "filler %d not released", node)
}

func resOrderAddNode(t *testing.T, partition *PartitionContext, name string) {
	t.Helper()
	assert.NilError(t, partition.AddNode(newNodeMaxResource(name, resOrderVcore(5))))
}

func resOrderUnreservedNode(t *testing.T, partition *PartitionContext, nodes int) int {
	t.Helper()
	for i := 1; i <= nodes; i++ {
		if !partition.GetNode(fmt.Sprintf("node-%d", i)).IsReserved() {
			return i
		}
	}
	t.Fatal("every node is reserved")
	return 0
}

// resOrderArrive adds one application per cycle with one 5 vcore ask, and checks that the cycle reserves it.
func resOrderArrive(t *testing.T, partition *PartitionContext, apps []resOrderApp) {
	t.Helper()
	for _, a := range apps {
		app := newApplication(a.id, "test", "root.default")
		assert.NilError(t, partition.AddApplication(app))
		assert.NilError(t, app.AddAllocationAsk(resOrderAsk(a.id+"-ask", a.id, 5, a.prio, a.created, nil)))
		time.Sleep(time.Millisecond)
		assert.Assert(t, tryScheduleCycle(partition) == nil, "no node has room, the cycle must only reserve")
		assert.Equal(t, 1, len(app.GetReservations()), "ask of %s must be reserved by the cycle", a.id)
	}
	assert.Equal(t, len(apps), partition.getReservationCount())
}

// resOrderReserve fixes the reservation order: application i reserves node i, after its usage is placed.
func resOrderReserve(t *testing.T, partition *PartitionContext, apps []resOrderApp) {
	t.Helper()
	for i, a := range apps {
		app := newApplication(a.id, "test", "root.default")
		assert.NilError(t, partition.AddApplication(app))
		if a.usage > 0 {
			assert.NilError(t, app.AddAllocationAsk(resOrderAsk(a.id+"-run", a.id, a.usage, a.prio, a.created, nil)))
			assert.Assert(t, partition.tryAllocate() != nil, "usage of %s not placed", a.id)
		}
		ask := resOrderAsk(a.id+"-ask", a.id, 5, a.prio, a.created, nil)
		assert.NilError(t, app.AddAllocationAsk(ask))
		partition.reserve(app, partition.GetNode(fmt.Sprintf("node-%d", i+1)), ask)
		assert.Equal(t, 1, len(app.GetReservations()), "reservation missing for %s", a.id)
	}
	assert.Equal(t, len(apps), partition.getReservationCount())
}

func resOrderRisingPriority() []resOrderApp {
	return []resOrderApp{{id: "app-a", prio: 1}, {id: "app-z", prio: 5}, {id: "app-m", prio: 10}}
}

func TestTryReservedAllocateQueueOrder(t *testing.T) {
	tests := []struct {
		name string
		free func(t *testing.T, partition *PartitionContext, free int)
	}{
		{name: "node joins", free: func(t *testing.T, partition *PartitionContext, _ int) {
			resOrderAddNode(t, partition, "node-new-0")
		}},
		{name: "pod finishes", free: func(t *testing.T, partition *PartitionContext, free int) {
			resOrderReleaseFiller(t, partition, free)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objects.SetReservationDelay(10 * time.Nanosecond)
			defer objects.SetReservationDelay(2 * time.Second)
			partition := newResOrderPartition(t, 4, resOrderConfig{})
			resOrderArrive(t, partition, resOrderRisingPriority())
			free := resOrderUnreservedNode(t, partition, 4)
			assert.Assert(t, tryScheduleCycle(partition) == nil, "nothing fits yet")

			var winners []string
			for i := range 3 {
				if i == 0 {
					tt.free(t, partition, free)
				} else {
					resOrderAddNode(t, partition, fmt.Sprintf("node-new-%d", i))
				}
				result := tryScheduleCycle(partition)
				assert.Assert(t, result != nil, "one ask must be placed")
				assert.Equal(t, objects.AllocatedReserved, result.ResultType)
				winners = append(winners, result.Request.GetApplicationID())
			}
			assert.DeepEqual(t, []string{"app-m", "app-z", "app-a"}, winners)
		})
	}
}

func TestTryReservedAllocateQueueSortPolicies(t *testing.T) {
	now := time.Now().Unix() - 100
	tests := []struct {
		name     string
		props    map[string]string
		apps     []resOrderApp
		expected []string
	}{
		{
			name:     "priority",
			apps:     []resOrderApp{{id: "app-a", prio: 1, created: now - 20}, {id: "app-z", prio: 5, created: now - 10}, {id: "app-m", prio: 10, created: now}},
			expected: []string{"app-m", "app-z", "app-a"},
		},
		{
			name:     "fifo",
			apps:     []resOrderApp{{id: "app-a", prio: 1, created: now}, {id: "app-z", prio: 1, created: now - 10}, {id: "app-m", prio: 1, created: now - 20}},
			expected: []string{"app-m", "app-z", "app-a"},
		},
		{
			// the expected order is the ID order here, no other rule decides
			name:     "tie",
			apps:     []resOrderApp{{id: "app-z", prio: 1, created: now}, {id: "app-m", prio: 1, created: now}, {id: "app-a", prio: 1, created: now}},
			expected: []string{"app-a", "app-m", "app-z"},
		},
		{
			name:     "fair",
			props:    map[string]string{configs.ApplicationSortPolicy: "fair"},
			apps:     []resOrderApp{{id: "app-a", prio: 1, created: now - 20, usage: 3}, {id: "app-z", prio: 1, created: now - 10, usage: 2}, {id: "app-m", prio: 1, created: now, usage: 1}},
			expected: []string{"app-m", "app-z", "app-a"},
		},
		{
			name:     "priority disabled",
			props:    map[string]string{configs.ApplicationSortPriority: "disabled"},
			apps:     []resOrderApp{{id: "app-a", prio: 10, created: now}, {id: "app-z", prio: 5, created: now - 10}, {id: "app-m", prio: 1, created: now - 20}},
			expected: []string{"app-m", "app-z", "app-a"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			partition := newResOrderPartition(t, 3, resOrderConfig{props: tt.props})
			resOrderReserve(t, partition, tt.apps)
			var winners []string
			for i := range tt.apps {
				assert.Assert(t, partition.tryReservedAllocate() == nil, "nothing fits before the node joins")
				resOrderAddNode(t, partition, fmt.Sprintf("node-new-%d", i))
				result := partition.tryReservedAllocate()
				assert.Assert(t, result != nil, "reserved pass must place one ask on the new node")
				assert.Equal(t, objects.AllocatedReserved, result.ResultType)
				winners = append(winners, result.Request.GetApplicationID())
			}
			assert.DeepEqual(t, tt.expected, winners)
		})
	}
}

func TestTryReservedAllocateMaxAppsSlot(t *testing.T) {
	tests := []struct {
		name string
		cfg  resOrderConfig
		free func(t *testing.T, partition *PartitionContext)
	}{
		{
			name: "user max applications",
			cfg:  resOrderConfig{limits: []configs.Limit{{Limit: "one app", Users: []string{"testuser"}, MaxApplications: 1}}},
			free: func(t *testing.T, partition *PartitionContext) { resOrderAddNode(t, partition, "node-new-0") },
		},
		{
			name: "queue quota",
			cfg:  resOrderConfig{max: map[string]string{"vcore": "5m"}},
			free: func(t *testing.T, partition *PartitionContext) {
				for i := 1; i <= 4; i++ {
					if partition.GetNode(fmt.Sprintf("node-%d", i)).IsReserved() {
						resOrderReleaseFiller(t, partition, i)
					}
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objects.SetReservationDelay(10 * time.Nanosecond)
			defer objects.SetReservationDelay(2 * time.Second)
			partition := newResOrderPartition(t, 4, tt.cfg)
			resOrderArrive(t, partition, resOrderRisingPriority())
			for _, id := range []string{"app-a", "app-z", "app-m"} {
				assert.Equal(t, objects.Accepted.String(), partition.GetApplication(id).CurrentState())
			}

			tt.free(t, partition)
			result := tryScheduleCycle(partition)
			assert.Assert(t, result != nil, "one ask must be placed")
			assert.Equal(t, "app-m", result.Request.GetApplicationID())

			resOrderAddNode(t, partition, "node-new-1")
			assert.Assert(t, tryScheduleCycle(partition) == nil, "the slot or the quota is used")
		})
	}
}

func TestTryReservedAllocateMissingApp(t *testing.T) {
	partition := newResOrderPartition(t, 1, resOrderConfig{})
	partition.GetQueue("root.default").Reserve("ghost")
	resOrderReserve(t, partition, []resOrderApp{{id: "app-1", prio: 1}})
	resOrderAddNode(t, partition, "node-new-0")
	result := partition.tryReservedAllocate()
	assert.Assert(t, result != nil, "the reservation of the real application must be allocated")
	assert.Equal(t, "app-1", result.Request.GetApplicationID())
}

// resOrderAsks adds asks of one application, one per cycle, and checks that the cycle reserves each.
func resOrderAsks(t *testing.T, partition *PartitionContext, app *objects.Application, asks []*objects.Allocation) {
	t.Helper()
	for i, ask := range asks {
		assert.NilError(t, app.AddAllocationAsk(ask))
		time.Sleep(time.Millisecond)
		assert.Assert(t, tryScheduleCycle(partition) == nil, "no node has room, the cycle must only reserve")
		assert.Equal(t, i+1, len(app.GetReservations()), "ask %s must be reserved by the cycle", ask.GetAllocationKey())
	}
}

func TestTryReservedAllocateAskOrder(t *testing.T) {
	objects.SetReservationDelay(10 * time.Nanosecond)
	defer objects.SetReservationDelay(2 * time.Second)
	partition := newResOrderPartition(t, 4, resOrderConfig{})
	app := newApplication("app-1", "test", "root.default")
	assert.NilError(t, partition.AddApplication(app))
	resOrderAsks(t, partition, app, []*objects.Allocation{
		resOrderAsk("ask-a", "app-1", 5, 1, 0, nil),
		resOrderAsk("ask-z", "app-1", 5, 5, 0, nil),
		resOrderAsk("ask-m", "app-1", 5, 10, 0, nil),
	})
	assert.Assert(t, tryScheduleCycle(partition) == nil, "nothing fits yet")

	var winners []string
	for i := range 3 {
		resOrderAddNode(t, partition, fmt.Sprintf("node-new-%d", i))
		result := tryScheduleCycle(partition)
		assert.Assert(t, result != nil, "one ask must be placed")
		winners = append(winners, result.Request.GetAllocationKey())
	}
	assert.DeepEqual(t, []string{"ask-m", "ask-z", "ask-a"}, winners)
}

func TestTryReservedAllocateReservedNodeOrder(t *testing.T) {
	partition := newResOrderPartition(t, 3, resOrderConfig{})
	app := newApplication("app-1", "test", "root.default")
	assert.NilError(t, partition.AddApplication(app))
	keys := []string{"ask-a", "ask-z", "ask-m"}
	prios := []int32{1, 5, 10}
	for i, key := range keys {
		ask := resOrderAsk(key, "app-1", 5, prios[i], 0, nil)
		assert.NilError(t, app.AddAllocationAsk(ask))
		partition.reserve(app, partition.GetNode(fmt.Sprintf("node-%d", i+1)), ask)
	}
	assert.Equal(t, 3, len(app.GetReservations()))
	for i := 1; i <= 3; i++ {
		resOrderReleaseFiller(t, partition, i)
	}

	var winners []string
	for range keys {
		result := partition.tryReservedAllocate()
		assert.Assert(t, result != nil, "reserved pass must place one ask on its reserved node")
		winners = append(winners, result.Request.GetAllocationKey()+"@"+result.NodeID)
	}
	assert.DeepEqual(t, []string{"ask-m@node-3", "ask-z@node-2", "ask-a@node-1"}, winners)
}

func TestTryReservedAllocateRequiredNodeOrder(t *testing.T) {
	// the second node keeps the cluster headroom, so the required-node asks reserve instead of failing
	partition := newResOrderPartition(t, 2, resOrderConfig{})
	app := newApplication("app-1", "test", "root.default")
	assert.NilError(t, partition.AddApplication(app))
	required := map[string]string{siCommon.DomainYuniKorn + siCommon.KeyRequiredNode: "node-1"}
	asks := []*objects.Allocation{
		resOrderAsk("ds-a", "app-1", 5, 1, 0, required),
		resOrderAsk("ds-z", "app-1", 5, 5, 0, required),
		resOrderAsk("ds-m", "app-1", 5, 10, 0, required),
	}
	objects.SetReservationDelay(10 * time.Nanosecond)
	defer objects.SetReservationDelay(2 * time.Second)
	resOrderAsks(t, partition, app, asks)
	assert.Assert(t, tryScheduleCycle(partition) == nil, "nothing fits yet")
	assert.Assert(t, asks[0].HasTriggeredPreemption(), "the first ask must have triggered the preemption")
	assert.Assert(t, !asks[1].HasTriggeredPreemption() && !asks[2].HasTriggeredPreemption(), "only the first ask triggers")

	resOrderReleaseFiller(t, partition, 1)
	var winners []string
	for range 2 {
		result := tryScheduleCycle(partition)
		assert.Assert(t, result != nil, "one required node ask must be placed")
		assert.Equal(t, objects.AllocatedReserved, result.ResultType)
		winners = append(winners, result.Request.GetAllocationKey())
	}
	assert.DeepEqual(t, []string{"ds-m", "ds-z"}, winners)
	assert.Assert(t, tryScheduleCycle(partition) == nil, "the ask that triggered the preemption waits")
}
