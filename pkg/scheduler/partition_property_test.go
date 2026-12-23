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
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
	"time"

	"gotest.tools/v3/assert"

	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/common/resources"
	"github.com/apache/yunikorn-core/pkg/common/security"
	"github.com/apache/yunikorn-core/pkg/log"
	"github.com/apache/yunikorn-core/pkg/plugins"
	"github.com/apache/yunikorn-core/pkg/scheduler/objects"
	"github.com/apache/yunikorn-core/pkg/scheduler/ugm"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

// This is a property test for the resource accounting of a partition. It runs sequences of the
// operations a resource manager triggers (node add and remove, application add and remove, ask add,
// scheduling cycles and allocation releases for every termination type) against a real
// PartitionContext and asserts the accounting invariants after every single operation. Nothing is
// re-implemented: the invariants are internal coherence checks over the partition, its queues, its
// applications, its nodes and the user group manager. The only model kept is a running total of the
// allocations that were placed minus the ones that were released.
//
// Placeholder (gang) allocations are deliberately out of scope, they are covered separately.
//
// A sequence is a tape: a byte string read as records of four bytes [sel, a, b, c], one operation
// each. The selector picks the operation, the other bytes pick the application, node or allocation
// it works on, see applyRecord. Every byte string is a valid tape: trailing bytes and records past
// propMaxOps are ignored. TestPartitionProperty runs five tapes filled from fixed seeds. A tape fixes
// the operations that are run, but not always their outcome: when one application holds two
// reservations the core walks them in map order (YUNIKORN-3618). The failure report carries the step
// and the full operation history.
//
// FuzzPartitionAccounting lets the Go fuzzer mutate tapes. Run it from the repository root, without
// -race and -tags deadlock, which slow every run down:
//
//	go test -run '^$' -fuzz '^FuzzPartitionAccounting$' -fuzztime 10m -fuzzminimizetime 100x -parallel 4 ./pkg/scheduler/
//
// A failing tape is written to pkg/scheduler/testdata/fuzz/FuzzPartitionAccounting and from then on
// runs with every go test until it is deleted: do not commit it. Replay it with -count=20, a tape that
// does not fail every time depends on the reservation order and the printed history is the record.

const (
	propNodeCount = 3
	propMaxApps   = 8
	// propRecordSize is the size of one record of a tape, propMaxOps the most records that are run
	propRecordSize = 4
	propMaxOps     = 800
	// propNodeMem and propNodeVCore are the capacity of every node of the pool. A node is small
	// compared to the queue maximums on purpose: an ask that fits in the queue but on none of the
	// nodes is the case that reserves a node.
	propNodeMem   = 4
	propNodeVCore = 4000
	// propMaxAskSize is the largest ask generated, in the same units as the node capacity: an ask
	// of a full node only fits on an empty one and is the ask that ends up reserving a node
	propMaxAskSize = 4
	// propRequiredNodeChance is the one in N chance that a generated request must run on a specific
	// node, the request type a daemon set pod maps to
	propRequiredNodeChance = 3
)

// propSeeds are the seeds the fixed tapes are filled from
var propSeeds = []int64{1, 7, 42, 1234, 20260817}

// the operations that are generated, see applyRecord for their meaning
const (
	opAddNode = iota
	opRemoveNode
	opAddApp
	opRemoveApp
	opAddAsk
	opTryAllocate
	opTryReservedAllocate
	opRelease
	opReleaseAll
)

// weights of the operations over the 256 values of the selector byte: the scheduling cycle and the
// ask additions are weighted up to keep the partition busy, the removals are frequent enough to churn
// the state. The weights sum to 256 so no value of the selector is left over.
var propOpWeights = []struct {
	op     int
	weight int
}{
	{opAddNode, 15},
	{opRemoveNode, 15},
	{opAddApp, 20},
	{opRemoveApp, 10},
	{opAddAsk, 55},
	{opTryAllocate, 74},
	{opTryReservedAllocate, 25},
	{opRelease, 35},
	{opReleaseAll, 7},
}

// propOpFor returns the operation a selector byte stands for
func propOpFor(sel byte) int {
	rest := int(sel)
	for _, entry := range propOpWeights {
		if rest < entry.weight {
			return entry.op
		}
		rest -= entry.weight
	}
	return opTryAllocate
}

// propRec encodes one record of a tape for the given operation, scenario tapes use it so they do not
// depend on the weights
func propRec(op int, a, b, c byte) []byte {
	sel := 0
	for _, entry := range propOpWeights {
		if entry.op == op {
			break
		}
		sel += entry.weight
	}
	return []byte{byte(sel), a, b, c}
}

// propReservedTape places an allocation from a reservation, with one reservation at a time: the ask
// that does not fit on the full node 0 reserves it, and is placed when the first allocation is
// released. The second node keeps the queue headroom open, the root maximum is the cluster size.
func propReservedTape() []byte {
	var tape []byte
	for _, record := range [][]byte{
		propRec(opAddNode, 0, 0, 0),
		propRec(opAddNode, 1, 0, 0),
		propRec(opAddApp, 0, 2, 0),
		propRec(opAddAsk, 0, propMaxAskSize-1, 0),
		propRec(opTryAllocate, 0, 0, 0),
		propRec(opAddAsk, 0, 0, 0),
		propRec(opTryAllocate, 0, 0, 0),
		propRec(opRelease, 0, 0, 1),
		propRec(opTryReservedAllocate, 0, 0, 0),
	} {
		tape = append(tape, record...)
	}
	return tape
}

// the leaf queues the applications are placed in: leaf-a and leaf-b have a maximum set, leaf-c does
// not, and leaf-b and leaf-c sit below an extra parent to get a deeper hierarchy to check
var propQueues = []string{"root.leaf-a", "root.parent.leaf-b", "root.parent.leaf-c"}

// the users the applications are submitted by, each with its own group: the tracked usage of a user
// and of a group is checked against the applications that user owns
var propUsers = []security.UserGroup{
	{User: "fuzz-user-1", Groups: []string{"fuzz-group-1"}},
	{User: "fuzz-user-2", Groups: []string{"fuzz-group-2"}},
}

// the termination types a release is generated for. The RM sends PLACEHOLDER_REPLACED only for a
// placeholder with a linked replacement: for a real allocation the core must treat it as a removal.
var propTerminationTypes = []si.TerminationType{
	si.TerminationType_UNKNOWN_TERMINATION_TYPE,
	si.TerminationType_STOPPED_BY_RM,
	si.TerminationType_TIMEOUT,
	si.TerminationType_PREEMPTED_BY_SCHEDULER,
	si.TerminationType_SCHEDULING_FAILED_ON_RM,
	si.TerminationType_PLACEHOLDER_REPLACED,
}

// newPropertyPartition creates the partition the fuzzer runs against:
// root -> leaf-a
//
//	-> parent -> leaf-b
//	          -> leaf-c
//
// leaf-a and leaf-b have a maximum resource set, the root has a user and group limit set.
func newPropertyPartition() (*PartitionContext, error) {
	conf := configs.PartitionConfig{
		Name: "test",
		Queues: []configs.QueueConfig{
			{
				Name:      "root",
				Parent:    true,
				SubmitACL: "*",
				Queues: []configs.QueueConfig{
					{
						Name:   "leaf-a",
						Parent: false,
						Resources: configs.Resources{
							Max: map[string]string{
								"memory": "10",
								"vcore":  "10",
							},
						},
					},
					{
						Name:   "parent",
						Parent: true,
						Queues: []configs.QueueConfig{
							{
								Name:   "leaf-b",
								Parent: false,
								Resources: configs.Resources{
									Max: map[string]string{
										"memory": "6",
										"vcore":  "6",
									},
								},
							},
							{
								Name:   "leaf-c",
								Parent: false,
								Queues: nil,
							},
						},
					},
				},
				Limits: []configs.Limit{
					{
						Limit:  "property fuzz limit",
						Users:  []string{propUsers[0].User, propUsers[1].User},
						Groups: []string{propUsers[0].Groups[0], propUsers[1].Groups[0]},
						MaxResources: map[string]string{
							"memory": "12",
							"vcore":  "12",
						},
						MaxApplications: 10,
					},
				},
			},
		},
		PlacementRules: nil,
		Limits:         nil,
		NodeSortPolicy: configs.NodeSortingPolicy{},
	}
	return newPartitionContext(conf, rmID, nil, false)
}

// propAlloc is the model entry of a single allocation that was placed by the scheduler
type propAlloc struct {
	appID string
	res   *resources.Resource
}

type partitionFuzzer struct {
	t          *testing.T
	partition  *PartitionContext
	nodes      map[string]bool       // the nodes currently registered on the partition
	apps       map[string]bool       // the applications currently added to the partition
	slots      [propMaxApps]string   // the application ID of every application slot, empty when free
	generation [propMaxApps]int      // the number of applications added to every application slot
	askSeq     map[string]int        // the number of asks added for every application
	allocated  map[string]*propAlloc // the allocations the fuzzer knows are placed
	stats      map[string]int        // what the sequence covered, logged at the end of a run
	history    []string
	step       int
}

// newPartitionFuzzer resets everything a previous tape could have left behind and creates a new partition
func newPartitionFuzzer(t *testing.T) *partitionFuzzer {
	t.Helper()
	plugins.UnregisterSchedulerPlugins()
	setupUGM()
	partition, err := newPropertyPartition()
	assert.NilError(t, err, "test partition create failed with error")
	// an ask is only reserved once it is older than the reservation delay: a negative delay makes
	// every ask old enough
	objects.SetReservationDelay(-1)
	return &partitionFuzzer{
		t:         t,
		partition: partition,
		nodes:     make(map[string]bool),
		apps:      make(map[string]bool),
		askSeq:    make(map[string]int),
		allocated: make(map[string]*propAlloc),
		stats:     make(map[string]int),
	}
}

// teardown removes the live applications, which clears their state timers, and restores the
// package state the fuzzer changed
func (f *partitionFuzzer) teardown() {
	for _, appID := range propSortedKeys(f.apps) {
		f.partition.removeApplication(appID)
	}
	f.partition.userGroupCache.Stop()
	objects.SetReservationDelay(2 * time.Second)
}

// count tracks what the generated sequence covered: a sequence which stops allocating or never
// removes a node with live allocations on it is not testing what it is meant to test
func (f *partitionFuzzer) count(name string) {
	f.stats[name]++
}

func propNodeID(idx int) string {
	return fmt.Sprintf("fuzz-node-%d", idx)
}

func (f *partitionFuzzer) record(format string, args ...interface{}) {
	f.history = append(f.history, fmt.Sprintf("step %d: %s", f.step, fmt.Sprintf(format, args...)))
}

// firstSlot returns the first slot at or after start, wrapping around, that the predicate accepts and
// -1 when no slot does
func firstSlot(start, size int, accept func(int) bool) int {
	for i := 0; i < size; i++ {
		if slot := (start + i) % size; accept(slot) {
			return slot
		}
	}
	return -1
}

// liveNode returns the first registered node at or after the node slot, empty when none is registered
func (f *partitionFuzzer) liveNode(start int) string {
	slot := firstSlot(start%propNodeCount, propNodeCount, func(s int) bool { return f.nodes[propNodeID(s)] })
	if slot < 0 {
		return ""
	}
	return propNodeID(slot)
}

// liveApp returns the first live application at or after the application slot, empty when none is live
func (f *partitionFuzzer) liveApp(start int) string {
	slot := firstSlot(start%propMaxApps, propMaxApps, func(s int) bool { return f.slots[s] != "" })
	if slot < 0 {
		return ""
	}
	return f.slots[slot]
}

// appWithAllocation is liveApp for the applications that have a placed allocation
func (f *partitionFuzzer) appWithAllocation(start int) string {
	slot := firstSlot(start%propMaxApps, propMaxApps, func(s int) bool {
		return f.slots[s] != "" && len(f.allocationKeys(f.slots[s])) > 0
	})
	if slot < 0 {
		return ""
	}
	return f.slots[slot]
}

// allocationKeys returns the keys of the placed allocations of an application in a stable order
func (f *partitionFuzzer) allocationKeys(appID string) []string {
	keys := make([]string, 0)
	for _, key := range propSortedKeys(f.allocated) {
		if f.allocated[key].appID == appID {
			keys = append(keys, key)
		}
	}
	return keys
}

// applyRecord runs the operation of one record and returns false when its preconditions are not met
// and nothing was run
func (f *partitionFuzzer) applyRecord(record []byte) bool {
	a, b, c := int(record[1]), int(record[2]), int(record[3])
	switch propOpFor(record[0]) {
	case opAddNode:
		return f.addNode(a)
	case opRemoveNode:
		return f.removeNode(a)
	case opAddApp:
		return f.addApp(a, b, c)
	case opRemoveApp:
		return f.removeApp(a)
	case opAddAsk:
		return f.addAsk(a, b, c)
	case opTryAllocate:
		return f.tryAllocate()
	case opTryReservedAllocate:
		return f.tryReservedAllocate()
	case opRelease:
		return f.release(a, b, c)
	case opReleaseAll:
		return f.releaseAll(a, c)
	}
	return false
}

// addNode registers the node of the pool picked by the node slot if it is not registered yet. A new
// node object is used for every registration: a node that was removed is never handed back to the
// partition.
func (f *partitionFuzzer) addNode(slot int) bool {
	nodeID := propNodeID(slot % propNodeCount)
	if f.nodes[nodeID] {
		return false
	}
	capacity := resources.NewResourceFromMap(map[string]resources.Quantity{
		"memory": propNodeMem,
		"vcore":  propNodeVCore,
	})
	err := f.partition.AddNode(newNodeMaxResource(nodeID, capacity))
	assert.NilError(f.t, err, "node %s add failed unexpected", nodeID)
	f.nodes[nodeID] = true
	f.record("AddNode(%s)", nodeID)
	return true
}

// removeNode removes a registered node. The node can still hold allocations: all of them are
// released as part of the removal.
func (f *partitionFuzzer) removeNode(slot int) bool {
	nodeID := f.liveNode(slot)
	if nodeID == "" {
		return false
	}
	released, confirmed := f.partition.removeNode(nodeID)
	delete(f.nodes, nodeID)
	for _, alloc := range released {
		delete(f.allocated, alloc.GetAllocationKey())
	}
	f.count("node removed")
	if len(released) > 0 {
		f.count("node removed with allocations")
	}
	f.record("removeNode(%s) released=%d confirmed=%d", nodeID, len(released), len(confirmed))
	return true
}

// addApp adds a new application to the first free application slot. Every application gets a new
// ID: an application that was removed is never added back.
func (f *partitionFuzzer) addApp(a, b, c int) bool {
	slot := firstSlot(a%propMaxApps, propMaxApps, func(s int) bool { return f.slots[s] == "" })
	if slot < 0 {
		return false
	}
	f.generation[slot]++
	appID := fmt.Sprintf("fuzz-app-s%d-g%d", slot, f.generation[slot])
	queueName := propQueues[b%len(propQueues)]
	user := propUsers[c%len(propUsers)]
	err := f.partition.AddApplication(newApplicationWithUser(appID, f.partition.Name, queueName, user))
	assert.NilError(f.t, err, "application %s add failed unexpected", appID)
	f.apps[appID] = true
	f.slots[slot] = appID
	f.record("AddApplication(%s, queue=%s, user=%s)", appID, queueName, user.User)
	return true
}

// removeApp removes an application from the partition, all its asks, reservations and allocations
// are removed with it
func (f *partitionFuzzer) removeApp(slot int) bool {
	appID := f.liveApp(slot)
	if appID == "" {
		return false
	}
	released := f.partition.removeApplication(appID)
	delete(f.apps, appID)
	for s, id := range f.slots {
		if id == appID {
			f.slots[s] = ""
		}
	}
	for _, alloc := range released {
		delete(f.allocated, alloc.GetAllocationKey())
	}
	f.count("application removed")
	if len(released) > 0 {
		f.count("application removed with allocations")
	}
	f.record("removeApplication(%s) released=%d", appID, len(released))
	return true
}

// addAsk adds a new request for an application via the resource manager entry point: an allocation
// without a node is a request
func (f *partitionFuzzer) addAsk(a, b, c int) bool {
	appID := f.liveApp(a)
	if appID == "" {
		return false
	}
	f.askSeq[appID]++
	askKey := fmt.Sprintf("%s-ask-%d", appID, f.askSeq[appID])
	size := int64(b%propMaxAskSize + 1)
	res := resources.NewResourceFromMap(map[string]resources.Quantity{
		"memory": resources.Quantity(size),
		"vcore":  resources.Quantity(size * 1000),
	})
	ask := newAllocationAsk(askKey, appID, res)
	// a request that must run on a specific node reserves that node as soon as it does not fit on
	// it: it is the request type that drives the reservation flow without relying on the cluster
	// filling up first
	requiredNode := ""
	if c%propRequiredNodeChance == 0 {
		requiredNode = f.liveNode(c / propRequiredNodeChance)
		if requiredNode != "" {
			ask.SetRequiredNode(requiredNode)
		}
	}
	requestCreated, _, err := f.partition.UpdateAllocation(ask)
	// the core can reject a request, for instance when the application is not in a state that
	// accepts new work: that is a legal outcome and just leaves the partition unchanged
	f.record("UpdateAllocation(%s, app=%s, res=%s, requiredNode=%q) created=%t err=%v", askKey, appID, res, requiredNode, requestCreated, err)
	return true
}

// tryAllocate runs a regular scheduling cycle and tracks the allocation it placed
func (f *partitionFuzzer) tryAllocate() bool {
	result := f.partition.tryAllocate()
	f.trackResult("tryAllocate", result)
	return true
}

// tryReservedAllocate runs a scheduling cycle over the reservations and tracks the allocation it
// placed. This is the path that cancels a reservation by satisfying it.
func (f *partitionFuzzer) tryReservedAllocate() bool {
	result := f.partition.tryReservedAllocate()
	f.trackResult("tryReservedAllocate", result)
	return true
}

// trackResult adds the allocation of a scheduling cycle to the model. A cycle that only made or
// cancelled a reservation does not return a result.
func (f *partitionFuzzer) trackResult(name string, result *objects.AllocationResult) {
	if result == nil || result.Request == nil {
		f.record("%s() no allocation", name)
		return
	}
	alloc := result.Request
	f.allocated[alloc.GetAllocationKey()] = &propAlloc{
		appID: alloc.GetApplicationID(),
		res:   alloc.GetAllocatedResource().Clone(),
	}
	f.count(name + " placed an allocation")
	f.record("%s() allocated %s for app %s on node %s", name, alloc.GetAllocationKey(), alloc.GetApplicationID(), result.NodeID)
}

// release releases a placed allocation of an application with a termination type
func (f *partitionFuzzer) release(a, b, c int) bool {
	appID := f.appWithAllocation(a)
	if appID == "" {
		return false
	}
	keys := f.allocationKeys(appID)
	allocKey := keys[b%len(keys)]
	app := f.partition.GetApplication(appID)
	if app == nil {
		return false
	}
	termination := propTerminationTypes[c%len(propTerminationTypes)]
	// a rollback is rejected unless the application is in a state that can re-schedule the ask:
	// the allocation is left in place in that case
	rollback := termination == si.TerminationType_SCHEDULING_FAILED_ON_RM
	removed := !rollback || app.IsAccepted() || app.IsRunning()
	released, confirmed := f.partition.removeAllocation(&si.AllocationRelease{
		PartitionName:   f.partition.Name,
		ApplicationID:   appID,
		AllocationKey:   allocKey,
		TerminationType: termination,
	})
	if removed {
		delete(f.allocated, allocKey)
	}
	f.count("released " + termination.String())
	f.record("removeAllocation(%s, app=%s, type=%s) released=%d confirmed=%t", allocKey, appID, termination, len(released), confirmed != nil)
	return true
}

// releaseAll releases every allocation of an application in one request: the release the RM sends
// with an empty allocation key
func (f *partitionFuzzer) releaseAll(a, c int) bool {
	appID := f.appWithAllocation(a)
	if appID == "" || f.partition.GetApplication(appID) == nil {
		return false
	}
	// a rollback is handled before the empty key is looked at and releases nothing
	allowed := make([]si.TerminationType, 0, len(propTerminationTypes))
	for _, termination := range propTerminationTypes {
		if termination == si.TerminationType_SCHEDULING_FAILED_ON_RM {
			continue
		}
		allowed = append(allowed, termination)
	}
	termination := allowed[c%len(allowed)]
	released, confirmed := f.partition.removeAllocation(&si.AllocationRelease{
		PartitionName:   f.partition.Name,
		ApplicationID:   appID,
		AllocationKey:   "",
		TerminationType: termination,
	})
	for _, key := range f.allocationKeys(appID) {
		delete(f.allocated, key)
	}
	f.count("released all")
	f.record("removeAllocation(all, app=%s, type=%s) released=%d confirmed=%t", appID, termination, len(released), confirmed != nil)
	return true
}

// propRun is the outcome of one tape: what it covered, every operation that ran and the failure
// report, which is empty when no invariant was violated
type propRun struct {
	stats   map[string]int
	history []string
	failure string
}

// runPropertyTape runs a tape against a new partition, checking all invariants after every
// operation, and stops at the first violation. A record that runs nothing consumes its step.
func runPropertyTape(t *testing.T, tape []byte) propRun {
	t.Helper()
	f := newPartitionFuzzer(t)
	defer f.teardown()
	for f.step = 1; f.step <= min(len(tape)/propRecordSize, propMaxOps); f.step++ {
		offset := (f.step - 1) * propRecordSize
		if !f.applyRecord(tape[offset : offset+propRecordSize]) {
			continue
		}
		if violations := f.check(); len(violations) > 0 {
			failure := fmt.Sprintf("partition accounting invariant violated\nstep: %d\nviolations:\n  %s\nall %d operations:\n  %s",
				f.step, strings.Join(violations, "\n  "), len(f.history), strings.Join(f.history, "\n  "))
			return propRun{stats: f.stats, history: f.history, failure: failure}
		}
	}
	return propRun{stats: f.stats, history: f.history}
}

// check runs all invariants and returns the violations
func (f *partitionFuzzer) check() []string {
	violations := make([]string, 0)
	violations = append(violations, f.checkQueue(f.partition.GetQueue(configs.RootQueue))...)
	violations = append(violations, f.checkUserGroupUsage()...)
	violations = append(violations, f.checkNodes()...)
	violations = append(violations, f.checkReservations()...)
	violations = append(violations, f.checkModel()...)
	return violations
}

// checkQueue walks the queue hierarchy from the root down and verifies:
// Q1 the usage of a parent queue is the sum of the usage of its children
// Q2 the usage of a leaf queue is the sum of the usage of the applications it runs
// Q3 the usage of a queue is never negative and never over the maximum when one is set
// Q6 the pending resource of a queue is the sum of the pending resources below it
func (f *partitionFuzzer) checkQueue(queue *objects.Queue) []string {
	violations := make([]string, 0)
	path := queue.GetQueuePath()
	allocated := queue.GetAllocatedResource()
	pending := queue.GetPendingResource()

	if allocated.HasNegativeValue() {
		violations = append(violations, fmt.Sprintf("Q3 usage: queue %s has a negative usage %s", path, allocated))
	}
	if pending.HasNegativeValue() {
		violations = append(violations, fmt.Sprintf("Q3 usage: queue %s has a negative pending resource %s", path, pending))
	}
	// the maximum of a queue includes the limits of its parents, the root maximum is the size of
	// the cluster. Mirror the check the queue makes itself when it increases its usage.
	if maxRes := queue.GetMaxResource(); !maxRes.IsEmpty() {
		fits := maxRes.FitInMaxUndef(allocated)
		if path == configs.RootQueue {
			fits = maxRes.FitIn(allocated)
		}
		if !fits {
			violations = append(violations, fmt.Sprintf("Q3 usage: queue %s usage %s is over its maximum %s", path, allocated, maxRes))
		}
	}

	childAllocated := resources.NewResource()
	childPending := resources.NewResource()
	if queue.IsLeafQueue() {
		apps := queue.GetCopyOfApps()
		for _, appID := range propSortedKeys(apps) {
			app := apps[appID]
			childAllocated.AddTo(resources.Add(app.GetAllocatedResource(), app.GetPlaceholderResource()))
			childPending.AddTo(app.GetPendingResource())
		}
		if !resources.EqualsOrEmpty(allocated, childAllocated) {
			violations = append(violations, fmt.Sprintf("Q2 leaf usage: queue %s usage %s is not the sum of its %d applications %s",
				path, allocated, len(apps), childAllocated))
		}
	} else {
		children := queue.GetCopyOfChildren()
		for _, name := range propSortedKeys(children) {
			child := children[name]
			childAllocated.AddTo(child.GetAllocatedResource())
			childPending.AddTo(child.GetPendingResource())
			violations = append(violations, f.checkQueue(child)...)
		}
		if !resources.EqualsOrEmpty(allocated, childAllocated) {
			violations = append(violations, fmt.Sprintf("Q1 hierarchy: queue %s usage %s is not the sum of its %d children %s",
				path, allocated, len(children), childAllocated))
		}
	}
	if !resources.EqualsOrEmpty(pending, childPending) {
		violations = append(violations, fmt.Sprintf("Q6 pending: queue %s pending %s is not the sum below it %s",
			path, pending, childPending))
	}
	return violations
}

// checkUserGroupUsage verifies Q4: the usage the user group manager tracks for a user, and for the
// group of that user, is the sum of the usage of the applications that user owns
func (f *partitionFuzzer) checkUserGroupUsage() []string {
	violations := make([]string, 0)
	manager := ugm.GetUserManager()
	expected := make(map[string]*resources.Resource)
	for _, app := range f.partition.GetApplications() {
		user := app.GetUser().User
		expected[user] = resources.Add(expected[user], resources.Add(app.GetAllocatedResource(), app.GetPlaceholderResource()))
	}
	for _, user := range propUsers {
		want := expected[user.User]
		if got := manager.GetUserResources(user.User); !resources.EqualsOrEmpty(got, want) {
			violations = append(violations, fmt.Sprintf("Q4 user tracker: user %s tracks %s, applications hold %s", user.User, got, want))
		}
		group := user.Groups[0]
		if got := manager.GetGroupResources(group); !resources.EqualsOrEmpty(got, want) {
			violations = append(violations, fmt.Sprintf("Q4 group tracker: group %s tracks %s, applications hold %s", group, got, want))
		}
	}
	return violations
}

// checkNodes verifies Q5: the usage of a node is the sum of the allocations placed on it
func (f *partitionFuzzer) checkNodes() []string {
	violations := make([]string, 0)
	for _, nodeID := range propSortedKeys(f.nodes) {
		node := f.partition.GetNode(nodeID)
		if node == nil {
			violations = append(violations, fmt.Sprintf("Q5 node usage: node %s is not registered on the partition", nodeID))
			continue
		}
		total := resources.NewResource()
		for _, alloc := range node.GetYunikornAllocations() {
			total.AddTo(alloc.GetAllocatedResource())
		}
		for _, alloc := range node.GetForeignAllocations() {
			total.AddTo(alloc.GetAllocatedResource())
		}
		if !resources.EqualsOrEmpty(node.GetAllocatedResource(), total) {
			violations = append(violations, fmt.Sprintf("Q5 node usage: node %s usage %s is not the sum of its allocations %s",
				nodeID, node.GetAllocatedResource(), total))
		}
	}
	return violations
}

// checkReservations verifies R1: every reservation references an application, an ask and a node
// that are all still live on the partition. The check runs from both ends: a reservation held by a
// node must point at a live application and ask, and a reservation held by an application must
// point at a node that is still registered and that still holds the reservation.
func (f *partitionFuzzer) checkReservations() []string {
	violations := make([]string, 0)
	reserved := 0
	for _, nodeID := range propSortedKeys(f.nodes) {
		node := f.partition.GetNode(nodeID)
		if node == nil {
			continue
		}
		// the reservations of a node are not returned in a stable order, sort the violations of the
		// node to keep the failure report in a stable order
		nodeViolations := make([]string, 0)
		for _, reservation := range node.GetReservations() {
			reserved++
			reservedNode, app, ask := reservation.GetObjects()
			if app == nil || ask == nil || reservedNode == nil {
				nodeViolations = append(nodeViolations, fmt.Sprintf("R1 reservation: node %s has an incomplete reservation", nodeID))
				continue
			}
			key := ask.GetAllocationKey()
			if f.partition.GetApplication(app.ApplicationID) != app {
				nodeViolations = append(nodeViolations, fmt.Sprintf("R1 reservation: node %s reservation %s references application %s that is not on the partition",
					nodeID, key, app.ApplicationID))
			}
			if app.GetAllocationAsk(key) != ask {
				nodeViolations = append(nodeViolations, fmt.Sprintf("R1 reservation: node %s reservation %s references an ask that application %s does not have",
					nodeID, key, app.ApplicationID))
			}
			if reservedNode != node || f.partition.GetNode(reservedNode.NodeID) != node {
				nodeViolations = append(nodeViolations, fmt.Sprintf("R1 reservation: node %s reservation %s references node %s",
					nodeID, key, reservedNode.NodeID))
			}
			if reservedOn := app.NodeReservedForAsk(key); reservedOn != nodeID {
				nodeViolations = append(nodeViolations, fmt.Sprintf("R1 reservation: node %s reservation %s is reserved on %q by application %s",
					nodeID, key, reservedOn, app.ApplicationID))
			}
		}
		sort.Strings(nodeViolations)
		violations = append(violations, nodeViolations...)
	}
	violations = append(violations, f.checkApplicationReservations()...)
	if reserved > 0 {
		f.count("steps with a reservation")
	}
	if reserved > f.stats["peak reservations"] {
		f.stats["peak reservations"] = reserved
	}
	return violations
}

// checkApplicationReservations is the application side of R1: a reservation an application holds
// must be for an ask it still has and for a node that is still registered and still reserved
func (f *partitionFuzzer) checkApplicationReservations() []string {
	violations := make([]string, 0)
	for _, appID := range propSortedKeys(f.apps) {
		app := f.partition.GetApplication(appID)
		if app == nil {
			continue
		}
		keys := app.GetReservations()
		sort.Strings(keys)
		for _, key := range keys {
			if app.GetAllocationAsk(key) == nil {
				violations = append(violations, fmt.Sprintf("R1 reservation: application %s has a reservation for ask %s it does not have", appID, key))
			}
			nodeID := app.NodeReservedForAsk(key)
			node := f.partition.GetNode(nodeID)
			if node == nil {
				violations = append(violations, fmt.Sprintf("R1 reservation: application %s reservation %s is on node %q that is not on the partition", appID, key, nodeID))
				continue
			}
			if !propContains(node.GetReservationKeys(), key) {
				violations = append(violations, fmt.Sprintf("R1 reservation: application %s reservation %s is not held by node %s", appID, key, nodeID))
			}
		}
	}
	return violations
}

// propContains returns true if the list holds the value
func propContains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// checkModel cross-checks the partition totals against the running total of the allocations that
// were placed minus the ones that were released
func (f *partitionFuzzer) checkModel() []string {
	violations := make([]string, 0)
	total := resources.NewResource()
	for _, key := range propSortedKeys(f.allocated) {
		total.AddTo(f.allocated[key].res)
	}
	if allocated := f.partition.GetAllocatedResource(); !resources.EqualsOrEmpty(allocated, total) {
		violations = append(violations, fmt.Sprintf("M1 model: partition usage %s is not the placed minus released total %s", allocated, total))
	}
	if count := f.partition.GetTotalAllocationCount(); count != len(f.allocated) {
		violations = append(violations, fmt.Sprintf("M1 model: partition allocation count %d is not the placed minus released count %d", count, len(f.allocated)))
	}
	return violations
}

// propSortedKeys returns the keys of the given map in a stable order: map iteration order must not
// drive the generated sequence or the failure report
func propSortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// propRandomTape writes down a tape of the given number of records from a seed. The seed only
// fills the tape, a run never draws random numbers.
func propRandomTape(seed int64, records int) []byte {
	tape := make([]byte, records*propRecordSize)
	rand.New(rand.NewSource(seed)).Read(tape) //nolint:gosec
	return tape
}

func TestPartitionProperty(t *testing.T) {
	covered := make(map[string]int)
	ran := 0
	for _, seed := range propSeeds {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			ran++
			result := runPropertyTape(t, propRandomTape(seed, propMaxOps))
			if result.failure != "" {
				t.Fatalf("seed: %d\n%s", seed, result.failure)
			}
			for _, name := range propSortedKeys(result.stats) {
				t.Logf("seed %d covered: %s: %d", seed, name, result.stats[name])
				covered[name] += result.stats[name]
			}
		})
	}
	// the floors hold only when every seed ran to the end: a seed filter skips some and a failure stops one
	if ran < len(propSeeds) || t.Failed() {
		return
	}
	// a flow that no seed reached would pass without having been tested
	floors := []string{
		"node removed with allocations",
		"application removed with allocations",
		"steps with a reservation",
		"tryReservedAllocate placed an allocation",
		"released all",
	}
	for _, termination := range propTerminationTypes {
		floors = append(floors, "released "+termination.String())
	}
	for _, name := range floors {
		if covered[name] == 0 {
			t.Errorf("the generated sequences never covered %q", name)
		}
	}
}

func TestPartitionTapeDecoder(t *testing.T) {
	ranges := []struct {
		op          int
		first, last int
	}{
		{opAddNode, 0, 14},
		{opRemoveNode, 15, 29},
		{opAddApp, 30, 49},
		{opRemoveApp, 50, 59},
		{opAddAsk, 60, 114},
		{opTryAllocate, 115, 188},
		{opTryReservedAllocate, 189, 213},
		{opRelease, 214, 248},
		{opReleaseAll, 249, 255},
	}
	reached := make(map[int]bool)
	next := 0
	for _, r := range ranges {
		assert.Equal(t, r.first, next, "range of operation %d leaves a gap or overlaps", r.op)
		for sel := r.first; sel <= r.last; sel++ {
			assert.Equal(t, propOpFor(byte(sel)), r.op, "selector %d", sel) //nolint:gosec
		}
		reached[r.op] = true
		next = r.last + 1
	}
	assert.Equal(t, next, 256, "the ranges must cover the selectors 0 to 255")
	assert.Equal(t, len(reached), opReleaseAll+1, "every operation must be reachable")
}

func FuzzPartitionAccounting(f *testing.F) {
	log.UpdateLoggingConfig(map[string]string{"log.level": "WARN"})
	defer log.UpdateLoggingConfig(nil)
	for _, seed := range propSeeds {
		f.Add(propRandomTape(seed, 64))
	}
	reserved := propReservedTape()
	f.Add(reserved)
	f.Fuzz(func(t *testing.T, tape []byte) {
		result := runPropertyTape(t, tape)
		if result.failure != "" {
			t.Fatal(result.failure)
		}
		if bytes.Equal(tape, reserved) && result.stats["tryReservedAllocate placed an allocation"] == 0 {
			t.Fatalf("the reserved allocation tape never placed an allocation from a reservation\nall %d operations:\n  %s",
				len(result.history), strings.Join(result.history, "\n  "))
		}
	})
}
