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
	"testing"

	"gotest.tools/v3/assert"

	"github.com/apache/yunikorn-core/pkg/common/resources"
	"github.com/apache/yunikorn-core/pkg/metrics"
)

// completedApp returns an application that has genuinely run through the state machine into
// Completed, so the enter_Completed teardown (cleanupAsks, timers, metrics) has really happened.
// A non-empty rmID also runs LogAppSummary, which is what nils the tracked resources.
func completedApp(t *testing.T, rmID string) *Application {
	t.Helper()
	app := newApplication(appID1, "default", "root.a")
	queue, err := createRootQueue(nil)
	assert.NilError(t, err, "queue create failed")
	app.queue = queue

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 10})
	assert.NilError(t, app.AddAllocationAsk(newAllocationAsk("seed-ask", appID1, res)), "seed ask add failed")
	assert.Equal(t, app.CurrentState(), Accepted.String())

	// dropping the only ask leaves no pending and no allocations, which moves the app to Completing
	app.RemoveAllocationAsk("seed-ask")
	assert.Equal(t, app.CurrentState(), Completing.String())

	app.Lock()
	err = app.HandleApplicationEvent(CompleteApplication)
	app.Unlock()
	assert.NilError(t, err, "move to Completed failed")
	assert.Equal(t, app.CurrentState(), Completed.String())

	if rmID != "" {
		app.LogAppSummary(rmID)
	}
	return app
}

func TestAddAllocationAskRevivesCompletedApp(t *testing.T) {
	setupUGM()
	app := completedApp(t, "rm-revive")

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5})
	assert.NilError(t, app.AddAllocationAsk(newAllocationAsk("late-ask", appID1, res)), "late ask should revive the app")

	assert.Equal(t, app.CurrentState(), Running.String(), "completed app should be revived to Running")
	assert.Assert(t, app.GetAllocationAsk("late-ask") != nil, "ask should be tracked after revival")
	assert.Assert(t, resources.Equals(app.GetPendingResource(), res), "pending should hold the late ask")
	// the terminatedTimeout -> ExpireApplication timer must not survive the revival
	app.RLock()
	timer := app.stateTimer
	app.RUnlock()
	assert.Assert(t, timer == nil, "expiry timer should be cleared on revival")
}

func TestRecoverAllocationAskRevivesCompletedApp(t *testing.T) {
	setupUGM()
	app := completedApp(t, "rm-revive")

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5})
	alloc := newAllocation(appID1, nodeID1, res)
	assert.NilError(t, app.RecoverAllocationAsk(alloc), "recover should revive the app")

	assert.Equal(t, app.CurrentState(), Running.String())
	assert.Assert(t, app.GetAllocationAsk(alloc.GetAllocationKey()) != nil, "recovered ask should be tracked")
}

func TestAddAllocationRevivesCompletedApp(t *testing.T) {
	setupUGM()
	app := completedApp(t, "rm-revive")

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5})
	assert.NilError(t, app.AddAllocation(newAllocation(appID1, nodeID1, res)), "add allocation should revive the app")

	assert.Equal(t, app.CurrentState(), Running.String())
	assert.Assert(t, resources.Equals(app.GetAllocatedResource(), res), "allocated resource should be tracked")
}

// A revived app has to aggregate tracked resources again: LogAppSummary nils them on completion and
// AggregateTrackedResource does not guard a nil receiver.
func TestRevivedAppTracksCompletedResourceWithoutPanic(t *testing.T) {
	setupUGM()
	app := completedApp(t, "rm-revive")
	app.RLock()
	nilled := app.usedResource == nil
	app.RUnlock()
	assert.Assert(t, nilled, "LogAppSummary should have nilled the tracker")

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5})
	alloc := newAllocation(appID1, nodeID1, res)
	assert.NilError(t, app.AddAllocation(alloc))
	revive := app.EnsureRevivable()
	assert.Assert(t, revive)
	runnable := app.EnsureRunnable()
	assert.Assert(t, runnable)

	app.RLock()
	restored := app.usedResource != nil && app.preemptedResource != nil && app.placeholderResource != nil
	app.RUnlock()
	assert.Assert(t, restored, "tracked resources should be rebuilt on revival")

	// would panic on a nil TrackedResource without the revival restore
	assert.Assert(t, app.RemoveAllocation(alloc.GetAllocationKey(), 0) != nil, "allocation should be removed")
}

func TestRestoreQueueClearsFinishedTime(t *testing.T) {
	setupUGM()
	app := completedApp(t, "")
	app.DetachQueueForCompletion()
	assert.Assert(t, !app.FinishedTime().IsZero(), "finished time should be set after completion")

	queue, err := createRootQueue(nil)
	assert.NilError(t, err, "queue create failed")
	app.RestoreQueue(queue)
	assert.Assert(t, app.FinishedTime().IsZero(), "finished time should be cleared when the queue is restored")
	assert.Assert(t, app.GetQueue() != nil, "queue should be re-attached")
}

func TestAddPathsRejectTerminalApps(t *testing.T) {
	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5})

	for _, state := range []applicationState{Failing, Failed, Rejected, Expired} {
		t.Run(state.String(), func(t *testing.T) {
			setupUGM()
			app := newApplication(appID1, "default", "root.a")
			queue, err := createRootQueue(nil)
			assert.NilError(t, err, "queue create failed")
			app.queue = queue
			app.SetState(state.String())

			assert.ErrorContains(t, app.AddAllocationAsk(newAllocationAsk("ask", appID1, res)), "cannot accept new work")
			assert.Assert(t, app.GetAllocationAsk("ask") == nil, "ask must not be tracked on a terminal app")

			alloc := newAllocation(appID1, nodeID1, res)
			assert.ErrorContains(t, app.RecoverAllocationAsk(alloc), "cannot accept new work")
			assert.ErrorContains(t, app.AddAllocation(alloc), "cannot accept new work")
			assert.Assert(t, resources.IsZero(app.GetAllocatedResource()), "nothing should be allocated")
			assert.Equal(t, app.CurrentState(), state.String(), "state must be unchanged")
		})
	}
}

// A completed application that already lost its queue has nothing to charge new work to. All add paths must
// refuse the work before the application leaves Completed.
func TestAddPathsRejectCompletedAppWithoutQueue(t *testing.T) {
	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5})
	for _, tc := range []struct {
		name string
		add  func(app *Application) error
	}{
		{"new ask", func(app *Application) error {
			return app.AddAllocationAsk(newAllocationAsk("late-ask", appID1, res))
		}},
		{"recovered ask", func(app *Application) error {
			return app.RecoverAllocationAsk(newAllocation(appID1, nodeID1, res))
		}},
		{"allocation", func(app *Application) error {
			return app.AddAllocation(newAllocation(appID1, nodeID1, res))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupUGM()
			app := completedApp(t, "rm-detach")
			_, ok := app.DetachQueueForCompletion()
			assert.Assert(t, ok, "completed app should be detachable")

			assert.ErrorContains(t, tc.add(app), "no longer has a queue")
			assert.Equal(t, app.CurrentState(), Completed.String(), "state must be unchanged")
			assert.Equal(t, len(app.GetAllRequests()), 0, "work must not be tracked")
			assert.Assert(t, resources.IsZero(app.GetPendingResource()), "nothing should be pending")
			assert.Assert(t, resources.IsZero(app.GetAllocatedResource()), "nothing should be allocated")
			app.RLock()
			defer app.RUnlock()
			assert.Assert(t, app.stateTimer != nil, "expiry timer must keep running")
		})
	}
}

// The completed gauges come back down on revival and the revived gauge unwinds when the application
// completes again. The monotonic queue_app_total counter is deliberately left alone.
func TestReviveMetricsBalance(t *testing.T) {
	setupUGM()
	metrics.Reset()
	app := completedApp(t, "")

	completed, err := metrics.GetSchedulerMetrics().GetTotalApplicationsCompleted()
	assert.NilError(t, err)
	assert.Equal(t, completed, 1, "completed gauge should count the finished app")

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5})
	assert.NilError(t, app.AddAllocationAsk(newAllocationAsk("late-ask", appID1, res)))

	revive := app.EnsureRevivable()
	assert.Assert(t, revive)

	completed, err = metrics.GetSchedulerMetrics().GetTotalApplicationsCompleted()
	assert.NilError(t, err)
	assert.Equal(t, completed, 0, "completed gauge should be given back on revival")
	revived, err := metrics.GetSchedulerMetrics().GetTotalApplicationsRevived()
	assert.NilError(t, err)
	assert.Equal(t, revived, 1, "revived gauge should count the revival")

	runnable := app.EnsureRunnable()
	assert.Assert(t, runnable)

	revived, err = metrics.GetSchedulerMetrics().GetTotalApplicationsRevived()
	assert.NilError(t, err)
	assert.Equal(t, revived, 0, "revived gauge should unwind when the app completes again")
	running, err := metrics.GetSchedulerMetrics().GetTotalApplicationsRunning()
	assert.NilError(t, err)
	assert.Equal(t, running, 1, "running gauge should count the app again")
}

// Expiry is still terminal: leaving Completed for Expired must not hand the completed gauge back.
func TestExpireDoesNotCountAsRevival(t *testing.T) {
	setupUGM()
	metrics.Reset()
	app := completedApp(t, "")

	app.Lock()
	err := app.HandleApplicationEvent(ExpireApplication)
	app.Unlock()
	assert.NilError(t, err)
	assert.Equal(t, app.CurrentState(), Expired.String())

	completed, err := metrics.GetSchedulerMetrics().GetTotalApplicationsCompleted()
	assert.NilError(t, err)
	assert.Equal(t, completed, 1, "expiry must not return the completed gauge")
	revived, err := metrics.GetSchedulerMetrics().GetTotalApplicationsRevived()
	assert.NilError(t, err)
	assert.Equal(t, revived, 0, "expiry is not a revival")
}

// A genuinely completed application that has not been revived hands back its queue so the partition
// can file it on the completed list.
func TestDetachQueueForCompletion(t *testing.T) {
	setupUGM()
	app := completedApp(t, "rm-detach")
	assert.Assert(t, app.GetQueue() != nil, "completed app should still hold its queue")

	queue, ok := app.DetachQueueForCompletion()
	assert.Assert(t, ok, "a completed, non-revived app must be detachable")
	assert.Assert(t, queue != nil, "the detached queue should be returned")
	assert.Assert(t, app.GetQueue() == nil, "the queue link should be cleared")
	assert.Assert(t, !app.FinishedTime().IsZero(), "the finished time should be stamped")
}

// RestoreQueue raises the revived flag together with the queue, so DetachQueueForCompletion must
// refuse to tear the application down even while it still shows a terminal state.
func TestDetachQueueForCompletionSkipsRevived(t *testing.T) {
	setupUGM()
	app := completedApp(t, "rm-detach")
	app.EnsureRevivable()
	queue := app.GetQueue()
	app.RestoreQueue(queue)

	detached, ok := app.DetachQueueForCompletion()
	assert.Assert(t, !ok, "a revived app must not be detached")
	assert.Assert(t, detached == nil, "no queue should be returned for a revived app")
	assert.Assert(t, app.GetQueue() != nil, "the revived app must keep its queue")
}

// A non-terminated (still running) application must never be detached by the completion cleanup.
func TestDetachQueueForCompletionSkipsRunning(t *testing.T) {
	setupUGM()
	app := newApplication(appID1, "default", "root.a")
	queue, err := createRootQueue(nil)
	assert.NilError(t, err, "queue create failed")
	app.queue = queue

	res := resources.NewResourceFromMap(map[string]resources.Quantity{"memory": 5})
	assert.NilError(t, app.AddAllocationAsk(newAllocationAsk("ask", appID1, res)))
	assert.Assert(t, !app.IsTerminated(), "app must be in a non-terminal state")

	detached, ok := app.DetachQueueForCompletion()
	assert.Assert(t, !ok, "a non-terminated app must not be detached")
	assert.Assert(t, detached == nil, "no queue should be returned for an active app")
	assert.Assert(t, app.GetQueue() != nil, "the active app must keep its queue")
}
