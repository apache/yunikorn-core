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
	"strconv"
	"testing"
	"time"

	"gotest.tools/v3/assert"

	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/common/resources"
	"github.com/apache/yunikorn-core/pkg/mock"
	"github.com/apache/yunikorn-core/pkg/plugins"
	"github.com/apache/yunikorn-core/pkg/rmproxy/rmevent"
	"github.com/apache/yunikorn-core/pkg/scheduler/objects"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

func TestInspectOutstandingRequests(t *testing.T) {
	scheduler := NewScheduler()
	partition, err := newBasePartition()
	assert.NilError(t, err, "unable to create partition: %v", err)
	defer partition.userGroupCache.Stop()
	scheduler.clusterContext.partitions["test"] = partition
	csu := mock.NewContainerStateUpdater()
	plugins.RegisterSchedulerPlugin(csu)
	defer plugins.UnregisterSchedulerPlugins()

	// two applications with no asks
	app1 := newApplication(appID1, "test", "root.default")
	app2 := newApplication(appID2, "test", "root.default")
	err = partition.AddApplication(app1)
	assert.NilError(t, err)
	err = partition.AddApplication(app2)
	assert.NilError(t, err)

	// add asks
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
	askCreated, _, err := partition.UpdateAllocation(objects.NewAllocationFromSI(siAsk1))
	assert.NilError(t, err)
	assert.Check(t, askCreated)
	askCreated, _, err = partition.UpdateAllocation(objects.NewAllocationFromSI(siAsk2))
	assert.NilError(t, err)
	assert.Check(t, askCreated)
	askCreated, _, err = partition.UpdateAllocation(objects.NewAllocationFromSI(siAsk3))
	assert.NilError(t, err)
	assert.Check(t, askCreated)

	// mark asks as attempted
	expectedTotal := resources.NewResourceFromMap(map[string]resources.Quantity{
		"memory": 3,
		"vcores": 3,
	})
	app1.GetAllocationAsk("ask-uuid-1").SetSchedulingAttempted(true)
	app1.GetAllocationAsk("ask-uuid-2").SetSchedulingAttempted(true)
	app2.GetAllocationAsk("ask-uuid-3").SetSchedulingAttempted(true)

	// Check #1: collected 3 requests
	noRequests, totalResources := scheduler.inspectOutstandingRequests()
	assert.Equal(t, 3, noRequests)
	assert.Assert(t, resources.Equals(totalResources, expectedTotal),
		"total resource expected: %v, got: %v", expectedTotal, totalResources)
	update := csu.GetContainerUpdateRequest()
	assert.Assert(t, update != nil, "outstanding request should be reported to the RM")
	assert.Equal(t, update.State, si.UpdateContainerSchedulingStateRequest_FAILED)

	// Check #2: try again, pending asks are not collected
	noRequests, totalResources = scheduler.inspectOutstandingRequests()
	assert.Equal(t, 0, noRequests)
	assert.Assert(t, resources.IsZero(totalResources), "total resource is not zero: %v", totalResources)
}

// TestTriggerQuotaPreemption verifies the behavior of triggerQuotaPreemption in two scenarios:
// disabled (no-op) and enabled (releases fired after the preemption delay elapses).
// The only difference between the two cases is the PartitionPreemptionConfig.QuotaPreemptionEnabled
// flag; all other setup is identical.
func TestTriggerQuotaPreemption(t *testing.T) {
	testCases := []struct {
		name                   string
		quotaPreemptionEnabled bool
		expectedReleaseCount   int // 0 means none; >0 means at-least-one
	}{
		{"quota preemption disabled", false, 0},
		{"quota preemption enabled", true, 1},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			scheduler := NewScheduler()
			partition := createQuotaPreemptionQueuesNodes(t)
			defer partition.userGroupCache.Stop()

			// override the partition-level flag to match the test case
			partition.quotaPreemptionEnabled = tc.quotaPreemptionEnabled
			scheduler.clusterContext.partitions["test"] = partition

			app, testHandler := newApplicationWithHandler(appID1, "default", "root.leaf")
			err := partition.AddApplication(app)
			assert.NilError(t, err)

			// add allocations so queue usage is above its limit
			for i := 1; i <= 5; i++ {
				res, resErr := resources.NewResourceFromConf(map[string]string{"vcore": "2"})
				assert.NilError(t, resErr)
				alloc := si.Allocation{
					AllocationKey:    "ask-key-" + strconv.Itoa(i),
					ApplicationID:    appID1,
					NodeID:           nodeID1,
					ResourcePerAlloc: res.ToProto(),
				}
				_, allocCreated, allocErr := partition.UpdateAllocation(objects.NewAllocationFromSI(&alloc))
				assert.NilError(t, allocErr)
				assert.Check(t, allocCreated, "alloc should have been created")
			}

			// lower the max so the queue is now over quota; delay is always set
			root := partition.GetQueue("root")
			assert.Assert(t, root != nil, "root queue not found")
			newLeafConf := []configs.QueueConfig{
				createLeafQueueConfig(
					map[string]string{"memory": "10", "vcore": "5"},
					map[string]string{configs.QuotaPreemptionDelay: "1s"},
				),
			}
			err = partition.updateQueues(newLeafConf, root)
			assert.NilError(t, err, "failed to update queue config")

			// wait for the preemption delay to elapse (no-op for disabled case)
			time.Sleep(1100 * time.Millisecond)

			scheduler.triggerQuotaPreemption()

			// time for an unexpected release to show up
			time.Sleep(300 * time.Millisecond)
			waitForReleaseEvents(t, testHandler, tc.expectedReleaseCount)

			releaseEventCount := 0
			for _, event := range testHandler.GetEvents() {
				if _, ok := event.(*rmevent.RMReleaseAllocationEvent); ok {
					releaseEventCount++
				}
			}
			assert.Equal(t, releaseEventCount, tc.expectedReleaseCount, "expected release event does not match actual count")
		})
	}
}

// TestHandleEventRouting verifies that HandleEvent routes allocation and application
// events to pendingAllocEvents, and all other events to pendingInfraEvents.
func TestHandleEventRouting(t *testing.T) {
	scheduler := NewScheduler()

	allocCases := []any{
		&rmevent.RMUpdateAllocationEvent{Request: &si.AllocationRequest{}},
		&rmevent.RMUpdateApplicationEvent{Request: &si.ApplicationRequest{}},
	}
	for _, ev := range allocCases {
		scheduler.HandleEvent(ev)
	}
	assert.Equal(t, len(scheduler.pendingAllocEvents), 2, "expected 2 events on pendingAllocEvents")
	assert.Equal(t, len(scheduler.pendingInfraEvents), 0, "expected 0 events on pendingInfraEvents")
	assert.Equal(t, len(scheduler.pendingNodeEvents), 0, "expected 0 events on pendingNodeEvents")

	infraCases := []any{
		&rmevent.RMRegistrationEvent{Channel: make(chan *rmevent.Result, 1)},
		&rmevent.RMConfigUpdateEvent{Channel: make(chan *rmevent.Result, 1)},
		&rmevent.RMPartitionsRemoveEvent{Channel: make(chan *rmevent.Result, 1)},
	}
	for _, ev := range infraCases {
		scheduler.HandleEvent(ev)
	}
	assert.Equal(t, len(scheduler.pendingAllocEvents), 2, "alloc channel should remain unchanged")
	assert.Equal(t, len(scheduler.pendingInfraEvents), 3, "expected 3 events on pendingInfraEvents")

	nodeCase := &rmevent.RMUpdateNodeEvent{Request: &si.NodeRequest{}}
	scheduler.HandleEvent(nodeCase)
	assert.Equal(t, len(scheduler.pendingAllocEvents), 2, "alloc channel should remain unchanged")
	assert.Equal(t, len(scheduler.pendingInfraEvents), 3, "infra channel should remain unchanged")
	assert.Equal(t, len(scheduler.pendingNodeEvents), 1, "expected 1 event on pendingNodeEvents")
}

// TestHandleAllocEventGoroutine verifies that the handleAllocEvent goroutine drains
// pendingAllocEvents and calls registerActivity and stops when signaled.
func TestHandleAllocEventGoroutine(t *testing.T) {
	scheduler := NewScheduler()

	done := make(chan struct{})
	go func() {
		defer close(done)
		scheduler.handleAllocEvent()
	}()

	// send an allocation update event; an empty request processes cleanly
	scheduler.pendingAllocEvents <- &rmevent.RMUpdateAllocationEvent{
		Request: &si.AllocationRequest{},
	}

	// wait for activity signal which proves the event was dequeued and processed
	select {
	case <-scheduler.activityPending:
		// success
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for activity from handleAllocEvent")
	}

	close(scheduler.stop)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleAllocEvent goroutine did not stop")
	}
}

// TestHandleInfraEventGoroutine verifies that the handleInfraEvent goroutine drains
// pendingInfraEvents and calls registerActivity and stops when signaled.
func TestHandleInfraEventGoroutine(t *testing.T) {
	scheduler := NewScheduler()

	resultCh := make(chan *rmevent.Result, 1)
	scheduler.pendingInfraEvents <- &rmevent.RMRegistrationEvent{
		Registration: &si.RegisterResourceManagerRequest{
			RmID:        rmID,
			PolicyGroup: "default-policy-group",
			Version:     "0.0.2",
		},
		Channel: resultCh,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		scheduler.handleInfraEvent()
	}()

	// wait for activity signal which proves the event was processed
	select {
	case <-scheduler.activityPending:
		// success
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for activity from handleInfraEvent")
	}
	// the registration created the partitions and their background services
	defer scheduler.clusterContext.Stop()

	close(scheduler.stop)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleInfraEvent goroutine did not stop")
	}
}

// TestHandleNodeEventGoroutine verifies that the handleNodeEvent goroutine drains
// pendingNodeEvents and calls registerActivity.
func TestHandleNodeEventGoroutine(t *testing.T) {
	scheduler := NewScheduler()

	scheduler.pendingNodeEvents <- &rmevent.RMUpdateNodeEvent{
		Request: &si.NodeRequest{},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		scheduler.handleNodeEvent()
	}()

	// wait for activity signal which proves the event was processed
	select {
	case <-scheduler.activityPending:
		// success
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for activity from handleNodeEvent")
	}

	close(scheduler.stop)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleNodeEvent goroutine did not stop")
	}
}

// TestNodeEventsNotBlockedByAllocEvents verifies that a full pendingAllocEvents channel
// does not prevent node events from being enqueued or processed.
func TestNodeEventsNotBlockedByAllocEvents(t *testing.T) {
	scheduler := NewScheduler()
	// fill the alloc channel to capacity so it cannot accept more events
	for i := 0; i < cap(scheduler.pendingAllocEvents); i++ {
		scheduler.pendingAllocEvents <- &rmevent.RMUpdateAllocationEvent{Request: &si.AllocationRequest{}}
	}

	// a node event must still be enqueued without blocking
	nodeEv := &rmevent.RMUpdateNodeEvent{Request: &si.NodeRequest{}}
	scheduler.HandleEvent(nodeEv)
	assert.Equal(t, len(scheduler.pendingNodeEvents), 1, "node event should be queued even when alloc channel is full")
}
