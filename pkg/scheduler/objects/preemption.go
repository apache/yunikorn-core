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
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/apache/yunikorn-core/pkg/common"
	"github.com/apache/yunikorn-core/pkg/common/resources"
	"github.com/apache/yunikorn-core/pkg/log"
	"github.com/apache/yunikorn-core/pkg/plugins"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

var (
	preemptAttemptFrequency        = 15 * time.Second
	preemptCheckConcurrency        = 10
	scoreFitMax             uint64 = 1 << 32
	scoreNoPreempt          uint64 = 1 << 33
	scoreOriginator         uint64 = 1 << 34
	scoreUnfit              uint64 = 1 << 35
)

// Preemptor encapsulates the functionality required for preemption victim selection
type Preemptor struct {
	application     *Application        // application containing ask
	queue           *Queue              // queue to preempt for
	queuePath       string              // path of queue to preempt for
	headRoom        *resources.Resource // current queue headroom
	preemptionDelay time.Duration       // preemption delay
	ask             *Allocation         // ask to be preempted for
	iterator        NodeIterator        // iterator to enumerate all nodes
	nodesTried      bool                // flag indicating that scheduling has already been tried on all nodes

	// lazily-populated work structures
	allocationsByQueue map[string]*QueuePreemptionSnapshot // map of queue snapshots by queue path
	queueByAlloc       map[string]*QueuePreemptionSnapshot // map of queue snapshots by allocationKey
	allocationsByNode  map[string][]*Allocation            // map of allocation by nodeID
	nodeAvailableMap   map[string]*resources.Resource      // map of available resources by nodeID
}

// QueuePreemptionSnapshot is used to track a snapshot of a queue for preemption
type QueuePreemptionSnapshot struct {
	Parent             *QueuePreemptionSnapshot // snapshot of parent queue
	QueuePath          string                   // fully qualified path to queue
	Leaf               bool                     // true if queue is a leaf queue
	AllocatedResource  *resources.Resource      // allocated resources
	PreemptingResource *resources.Resource      // resources currently flagged for preemption
	MaxResource        *resources.Resource      // maximum resources for this queue
	GuaranteedResource *resources.Resource      // guaranteed resources for this queue
	PotentialVictims   []*Allocation            // list of allocations which could be preempted
	AskQueue           *QueuePreemptionSnapshot // snapshot of ask or preemptor queue
}

// NewPreemptor creates a new preemptor. The preemptor itself is not thread safe, and assumes the application lock is held.
func NewPreemptor(application *Application, headRoom *resources.Resource, preemptionDelay time.Duration, ask *Allocation, iterator NodeIterator, nodesTried bool) *Preemptor {
	return &Preemptor{
		application:     application,
		queue:           application.queue,
		queuePath:       application.queuePath,
		headRoom:        headRoom,
		preemptionDelay: preemptionDelay,
		ask:             ask,
		iterator:        iterator,
		nodesTried:      nodesTried,
	}
}

// CheckPreconditions performs simple sanity checks designed to determine if preemption should be attempted
// for an ask. If checks succeed, updates the ask preemption check time.
func CheckPreconditions(ask *Allocation, queue *Queue, preemptionDelay time.Duration) bool {
	now := time.Now()

	// skip if ask is not allowed to preempt other tasks
	if !ask.IsAllowPreemptOther() {
		return false
	}

	// skip if ask has previously triggered preemption
	if ask.HasTriggeredPreemption() {
		return false
	}

	// skip if ask requires a specific node (this should be handled by required node preemption algorithm)
	if ask.GetRequiredNode() != "" {
		return false
	}

	// skip if preemption delay has not yet passed
	if now.Before(ask.GetCreateTime().Add(preemptionDelay)) {
		return false
	}

	// skip if attempt frequency hasn't been reached again
	if now.Before(ask.GetPreemptCheckTime().Add(preemptAttemptFrequency)) {
		return false
	}

	// skip if no queue on the path has a guarantee: the guarantee check cannot pass and the victim walk locks other apps
	if !queue.hasGuaranteed() {
		return false
	}

	// mark this ask as having been checked recently to avoid doing extra work in the next scheduling cycle
	ask.UpdatePreemptCheckTime()

	return true
}

// initQueueSnapshots ensures that snapshots have been taken of the queue
func (p *Preemptor) initQueueSnapshots() {
	if p.allocationsByQueue != nil {
		return
	}

	p.allocationsByQueue = p.queue.FindEligiblePreemptionVictims(p.queuePath, p.ask)
}

// initWorkingState builds helper data structures required to compute a solution
// returns the number of reservations released while preparing the data structures
func (p *Preemptor) initWorkingState() int {
	// return if we have already run
	if p.nodeAvailableMap != nil {
		return 0
	}

	// ensure queue snapshots are populated
	p.initQueueSnapshots()

	allocationsByNode := make(map[string][]*Allocation)
	queueByAlloc := make(map[string]*QueuePreemptionSnapshot)
	nodeAvailableMap := make(map[string]*resources.Resource)

	// build a map from NodeID to allocation and from allocationKey to queue capacities
	for _, victims := range p.allocationsByQueue {
		for _, allocation := range victims.PotentialVictims {
			nodeID := allocation.GetNodeID()
			allocations, ok := allocationsByNode[nodeID]
			if !ok {
				allocations = make([]*Allocation, 0)
			}
			allocationsByNode[nodeID] = append(allocations, allocation)
			queueByAlloc[allocation.GetAllocationKey()] = victims
		}
	}
	// total reservation cancelled to make sure we update the global counters
	totalReservationCancel := 0
	// walk node iterator and track available resources per node
	p.iterator.ForEachNode(func(node *Node) bool {
		isReserved := false
		if node.IsReserved() && !node.isReservedForAllocation(p.ask.GetAllocationKey()) {
			askPriority := p.ask.priority
			released, remaining := p.application.cancelMatchingReservations(node.GetReservations(), func(res *reservation) bool {
				if res.alloc.requiredNode != "" || res.alloc.HasTriggeredPreemption() {
					return false
				}
				return res.alloc.GetPriority() < askPriority && time.Since(res.createTime) > reservationWaitTimeout
			})
			totalReservationCancel += released
			log.Log(log.SchedPreemption).Debug("Reservations left on node after cleanup",
				zap.String("triggeringAppID", p.application.ApplicationID),
				zap.String("triggeringAllocationKey", p.ask.allocationKey),
				zap.String("node", node.NodeID),
				zap.Int("released", released),
				zap.Int("remaining", remaining))
			isReserved = remaining > 0
		}
		if !node.IsSchedulable() || isReserved || !node.FitInNode(p.ask.GetAllocatedResource()) {
			// node is not available, remove any potential victims from consideration
			delete(allocationsByNode, node.NodeID)
		} else {
			// track allocated and available resources
			nodeAvailableMap[node.NodeID] = node.GetAvailableResource()
			for _, alloc := range node.GetForeignAllocations() {
				if alloc.GetPriority() >= p.ask.GetPriority() {
					continue
				}
				if !alloc.IsPreemptable() || alloc.GetRequiredNode() != "" || alloc.IsPreempted() || alloc.IsReleased() {
					continue
				}
				if !p.ask.GetAllocatedResource().MatchAny(alloc.GetAllocatedResource()) {
					continue
				}
				allocationsByNode[node.NodeID] = append(allocationsByNode[node.NodeID], alloc)
			}
		}
		return true
	})

	// sort the allocations on each node in the order we'd like to try them
	sortVictimsForPreemption(allocationsByNode)

	p.allocationsByNode = allocationsByNode
	p.queueByAlloc = queueByAlloc
	p.nodeAvailableMap = nodeAvailableMap
	return totalReservationCancel
}

// checkPreemptionQueueGuarantees verifies that it's possible to free enough resources to fit the given ask
func (p *Preemptor) checkPreemptionQueueGuarantees() bool {
	p.initQueueSnapshots()

	queues := p.duplicateQueueSnapshots()
	currentQueue, ok := queues[p.queuePath]
	if !ok {
		log.Log(log.SchedPreemption).Warn("BUG: Didn't find current queue in snapshot list",
			zap.String("queuePath", p.queuePath))
		return false
	}
	oldRemaining := currentQueue.GetRemainingGuaranteedResource()
	if oldRemaining != nil && oldRemaining.FitInActual(p.ask.GetAllocatedResource()) {
		return true
	}
	currentQueue.AddAllocation(p.ask.GetAllocatedResource())

	// remove each allocation in turn, validating that at some point we free enough resources to allow this ask to fit
	for _, snapshot := range queues {
		for _, alloc := range snapshot.PotentialVictims {
			snapshot.RemoveAllocation(alloc.GetAllocatedResource())
			remaining := currentQueue.GetRemainingGuaranteedResource()

			// Is all ask's res types in ask queue still under guaranteed?
			if remaining != nil && isAskQueueUnderGuaranteed(p.ask.GetAllocatedResource(), remaining) {
				return true
			}
		}
	}
	return false
}

// calculateVictimsByNode takes a list of potential victims for a node and builds a list ready for the RM to process.
// Result is a list of allocations and the starting index to check for the initial preemption list.
// If the resultType is nil, the node should not be considered for preemption.
//
//nolint:funlen
func (p *Preemptor) calculateVictimsByNode(nodeAvailable *resources.Resource, potentialVictims []*Allocation) (int, []*Allocation) {
	nodeCurrentAvailable := nodeAvailable.Clone()

	// Initial check: Will allocation fit on node without preemption? This is possible if preemption was triggered due
	// to queue limits and not node resource limits.
	if nodeCurrentAvailable.FitIn(p.ask.GetAllocatedResource()) {
		// return empty list so this node is considered for preemption
		return -1, make([]*Allocation, 0)
	}

	allocationsByQueueSnap := p.duplicateQueueSnapshots()

	// First pass: Check each task to see whether we are able to reduce our shortfall by preempting each
	// task in turn, and filter out tasks which will cause their queue to drop below guaranteed capacity.
	// If a task could be preempted without violating queue constraints, add it to either the 'head' list or the
	// 'tail' list depending on whether the shortfall is reduced. If added to the 'head' list, adjust the node available
	// capacity.
	head := make([]*Allocation, 0)
	tail := make([]*Allocation, 0)
	for _, victim := range potentialVictims {
		if victim.IsForeign() {
			shortfall := resources.SubEliminateNegative(p.ask.GetAllocatedResource(), nodeCurrentAvailable)
			newAvailable := resources.Add(nodeCurrentAvailable, victim.GetAllocatedResource())
			newShortfall := resources.SubEliminateNegative(p.ask.GetAllocatedResource(), newAvailable)
			if resources.EqualsOrEmpty(shortfall, newShortfall) {
				tail = append(tail, victim)
			} else {
				nodeCurrentAvailable.AddTo(victim.GetAllocatedResource())
				head = append(head, victim)
			}
		} else if qv, ok := p.queueByAlloc[victim.GetAllocationKey()]; ok {
			// check to see if removing this task will keep queue above guaranteed amount; if not, skip to the next one
			if queueSnapshot, ok2 := allocationsByQueueSnap[qv.QueuePath]; ok2 {
				remaining := queueSnapshot.GetRemainingGuaranteedResource()
				queueSnapshot.RemoveAllocation(victim.GetAllocatedResource())
				preemptableResource := queueSnapshot.GetPreemptableResource()

				// Did removing this allocation still keep the victim queue over-allocated?
				// At times, over-allocation happens because of resource types in usage but not defined as guaranteed.
				// So, as an additional check, res types used by ask should be either -ve or zero in victim queue remaining guaranteed resource to confirm
				// some relevant useful victim is there.
				if resources.StrictlyGreaterThanOrEquals(preemptableResource, resources.Zero) &&
					(remaining == nil || isVictimQueueOverGuaranteed(p.ask.GetAllocatedResource(), remaining)) {
					// check to see if the shortfall on the node has changed
					shortfall := resources.SubEliminateNegative(p.ask.GetAllocatedResource(), nodeCurrentAvailable)
					newAvailable := resources.Add(nodeCurrentAvailable, victim.GetAllocatedResource())
					newShortfall := resources.SubEliminateNegative(p.ask.GetAllocatedResource(), newAvailable)
					if resources.EqualsOrEmpty(shortfall, newShortfall) {
						// shortfall did not change, so task should only be considered as a last resort
						queueSnapshot.AddAllocation(victim.GetAllocatedResource())
						tail = append(tail, victim)
					} else {
						// shortfall was decreased, so we should keep this task on the main list and adjust usage
						nodeCurrentAvailable.AddTo(victim.GetAllocatedResource())
						head = append(head, victim)
					}
				} else {
					// removing this allocation would have reduced queue below guaranteed limits, put it back
					queueSnapshot.AddAllocation(victim.GetAllocatedResource())
				}
			}
		}
	}
	// merge lists
	head = append(head, tail...)
	if len(head) == 0 {
		return -1, nil
	}

	// clone again
	nodeCurrentAvailable = nodeAvailable.Clone()
	allocationsByQueueSnap = p.duplicateQueueSnapshots()

	// get the current queue snapshot
	_, ok2 := allocationsByQueueSnap[p.queuePath]
	if !ok2 {
		log.Log(log.SchedPreemption).Warn("BUG: Queue not found by name", zap.String("queuePath", p.queuePath))
		return -1, nil
	}

	// Second pass: The task ordering can no longer change. For each task, check that queue constraints would not be
	// violated if the task were to be preempted. If so, discard the task. If the task can be preempted, adjust
	// both the node available capacity and the queue headroom. Save the Index within the results of the first task
	// which would reduce the shortfall to zero.
	results := make([]*Allocation, 0)
	index := -1
	for _, victim := range head {
		if victim.IsForeign() {
			nodeCurrentAvailable.AddTo(victim.GetAllocatedResource())
			if nodeCurrentAvailable.FitIn(p.ask.GetAllocatedResource()) && index < 0 {
				index = len(results)
			}
			results = append(results, victim)
		} else if qv, ok := p.queueByAlloc[victim.GetAllocationKey()]; ok {
			// check to see if removing this task will keep queue above guaranteed amount; if not, skip to the next one
			if queueSnapshot, ok2 := allocationsByQueueSnap[qv.QueuePath]; ok2 {
				remaining := queueSnapshot.GetRemainingGuaranteedResource()
				queueSnapshot.RemoveAllocation(victim.GetAllocatedResource())
				preemptableResource := queueSnapshot.GetPreemptableResource()

				// Did removing this allocation still keep the victim queue over-allocated?
				// At times, over-allocation happens because of resource types in usage but not defined as guaranteed.
				// So, as an additional check, res types used by ask should be either -ve or zero in victim queue remaining guaranteed resource to confirm
				// some relevant useful victim is there.
				// Similar checks could be added even on the ask or preemptor queue to prevent being over utilized.
				if resources.StrictlyGreaterThanOrEquals(preemptableResource, resources.Zero) &&
					(remaining == nil || isVictimQueueOverGuaranteed(p.ask.GetAllocatedResource(), remaining)) {
					// removing task does not violate queue constraints, adjust queue and node
					nodeCurrentAvailable.AddTo(victim.GetAllocatedResource())
					// check if ask now fits and we haven't had this happen before
					if nodeCurrentAvailable.FitIn(p.ask.GetAllocatedResource()) && index < 0 {
						index = len(results)
					}
					// add victim to results
					results = append(results, victim)
				} else {
					// add back resources
					queueSnapshot.AddAllocation(victim.GetAllocatedResource())
				}
			}
		}
	}

	// check to see if enough resources were freed
	if index < 0 {
		return -1, nil
	}

	return index, results
}

func (p *Preemptor) duplicateQueueSnapshots() map[string]*QueuePreemptionSnapshot {
	cache := make(map[string]*QueuePreemptionSnapshot, 0)
	for _, snapshot := range p.allocationsByQueue {
		snapshot.Duplicate(cache)
	}
	return cache
}

// checkPreemptionPredicates calls the shim via the SI to evaluate nodes for preemption
func (p *Preemptor) checkPreemptionPredicates(predicateChecks []*si.PreemptionPredicatesArgs, victimsByNode map[string][]*Allocation) (*predicateCheckResult, map[string]int) {
	// don't process empty list
	if len(predicateChecks) == 0 {
		return nil, nil
	}

	// sort predicate checks by number of expected preempted tasks
	sort.SliceStable(predicateChecks, func(i int, j int) bool {
		// sort by NodeID if StartIndex are same
		if predicateChecks[i].StartIndex == predicateChecks[j].StartIndex {
			return predicateChecks[i].NodeID < predicateChecks[j].NodeID
		}
		return predicateChecks[i].StartIndex < predicateChecks[j].StartIndex
	})

	// check for RM callback
	plugin := plugins.GetResourceManagerCallbackPlugin()
	if plugin == nil {
		// if a plugin isn't registered, assume checks will succeed and synthesize a resultType
		check := predicateChecks[0]
		log.Log(log.SchedPreemption).Debug("No RM callback plugin registered, using first selected node for preemption",
			zap.String("NodeID", check.NodeID),
			zap.String("AllocationKey", check.AllocationKey))

		result := &predicateCheckResult{
			allocationKey: check.AllocationKey,
			nodeID:        check.NodeID,
			success:       true,
			index:         int(check.StartIndex),
		}
		result.populateVictims(victimsByNode)
		return result, nil
	}

	// process each batch of checks by sending to the RM
	batches := batchPreemptionChecks(predicateChecks, preemptCheckConcurrency)
	var bestResult *predicateCheckResult = nil
	predicateErrors := make(map[string]int)
	for _, batch := range batches {
		var wg sync.WaitGroup
		// keep the results in the sorted order of the checks, so that nodes with an equal score are resolved by that
		// order and not by the order in which the shim answers
		results := make([]*predicateCheckResult, len(batch))
		for i, args := range batch {
			// add goroutine for checking preemption
			wg.Go(func() {
				results[i] = runPredicateChecks(plugin, args)
			})
		}
		wg.Wait()
		for _, result := range results {
			// if resultType is successful, keep track of it
			if result.success {
				if bestResult == nil {
					bestResult = result
				} else if result.betterThan(bestResult, victimsByNode) {
					bestResult = result
				}
			} else {
				for e := range result.predicateErrors {
					predicateErrors[e]++
				}
			}
		}
		// if the best resultType we have from this batch meets all our criteria, don't run another batch
		if bestResult.isSatisfactory(victimsByNode) {
			break
		}
	}
	bestResult.populateVictims(victimsByNode)
	return bestResult, predicateErrors
}

// calculateAdditionalVictims finds additional preemption victims necessary to ensure
func (p *Preemptor) calculateAdditionalVictims(nodeVictims []*Allocation) ([]*Allocation, bool) {
	// clone the queue snapshots
	allocationsByQueueSnap := p.duplicateQueueSnapshots()

	// get the current queue snapshot
	askQueue, ok := allocationsByQueueSnap[p.queuePath]
	if !ok {
		log.Log(log.SchedPreemption).Warn("BUG: Queue not found by name", zap.String("queuePath", p.queuePath))
		return nil, false
	}

	// remove all victims previously chosen for the node
	seen := make(map[string]*Allocation, 0)
	for _, victim := range nodeVictims {
		if qv, ok := p.queueByAlloc[victim.GetAllocationKey()]; ok {
			if queueSnapshot, ok2 := allocationsByQueueSnap[qv.QueuePath]; ok2 {
				queueSnapshot.RemoveAllocation(victim.GetAllocatedResource())
				seen[victim.GetAllocationKey()] = victim
			}
		}
	}

	// build and sort list of potential victims
	potentialVictims := make([]*Allocation, 0)
	for _, alloc := range p.allocationsByQueue {
		for _, victim := range alloc.PotentialVictims {
			if _, ok := seen[victim.GetAllocationKey()]; ok {
				// skip already processed victim
				continue
			}
			potentialVictims = append(potentialVictims, victim)
		}
	}
	SortAllocationsBasedOnAsk(potentialVictims, askQueue.GetMaxResource(), p.ask.GetAllocatedResource())

	// evaluate each potential victim in turn, stopping once sufficient resources have been freed
	victims := make([]*Allocation, 0)
	for _, victim := range potentialVictims {
		// check to see if removing this task will keep queue above guaranteed amount; if not, skip to the next one
		if qv, ok := p.queueByAlloc[victim.GetAllocationKey()]; ok {
			if queueSnapshot, ok2 := allocationsByQueueSnap[qv.QueuePath]; ok2 {
				remaining := queueSnapshot.GetRemainingGuaranteedResource()
				queueSnapshot.RemoveAllocation(victim.GetAllocatedResource())

				// Did removing this allocation still keep the victim queue over-allocated?
				// At times, over-allocation happens because of resource types in usage but not defined as guaranteed.
				// So, as an additional check, res types used by ask should be either -ve or zero in victim queue remaining guaranteed resource to confirm
				// some relevant useful victim is there.
				preemptableResource := queueSnapshot.GetPreemptableResource()
				if resources.StrictlyGreaterThanOrEquals(preemptableResource, resources.Zero) &&
					(remaining == nil || isVictimQueueOverGuaranteed(p.ask.GetAllocatedResource(), remaining)) {
					victims = append(victims, victim)
				} else {
					// removing this allocation would have reduced queue below guaranteed limits, put it back
					queueSnapshot.AddAllocation(victim.GetAllocatedResource())
				}
			}
		}
	}

	// At last, did the ask queue usage under or equals guaranteed quota after finding the additional victims?
	if len(victims) > 0 {
		finalRemainingRes := askQueue.GetRemainingGuaranteedResource()
		if finalRemainingRes != nil && isAskQueueUnderGuaranteed(p.ask.GetAllocatedResource(), finalRemainingRes) {
			return victims, true
		} else {
			return victims, false
		}
	}
	return nil, true
}

// tryNodes attempts to find potential nodes for scheduling. For each node, potential victims are passed to
// the shim for evaluation, and the best solution found will be returned.
func (p *Preemptor) tryNodes() (string, []*Allocation, bool) {
	// calculate victim list for each node
	predicateChecks := make([]*si.PreemptionPredicatesArgs, 0)
	victimsByNode := make(map[string][]*Allocation)

	// run predicates for this pod before in hand and fetch feasible nodes
	feasibleNodes, predicatesResult := p.ask.preAllocateConditions(true)
	if !predicatesResult {
		return "", nil, false
	}

	for nodeID, nodeAvailable := range p.nodeAvailableMap {
		// Is this node suitable to run the pod?
		if len(feasibleNodes) > 0 {
			if _, ok := feasibleNodes[nodeID]; !ok {
				log.Log(log.SchedApplication).Debug("skipping node as it is not feasible to run the pod",
					zap.String("allocationKey", p.ask.GetAllocationKey()),
					zap.String("node", nodeID))
				continue
			}
		}
		allocations, ok := p.allocationsByNode[nodeID]
		if !ok {
			// no allocations present, but node may still be available for scheduling
			allocations = make([]*Allocation, 0)
		}
		// identify which victims and in which order should be tried
		if idx, victims := p.calculateVictimsByNode(nodeAvailable, allocations); victims != nil {
			victimsByNode[nodeID] = victims
			keys := make([]string, 0)
			for _, victim := range victims {
				keys = append(keys, victim.GetAllocationKey())
			}
			// only check this node if there are victims or we have not already tried scheduling
			if len(victims) > 0 || !p.nodesTried {
				predicateChecks = append(predicateChecks, &si.PreemptionPredicatesArgs{
					AllocationKey:         p.ask.GetAllocationKey(),
					NodeID:                nodeID,
					PreemptAllocationKeys: keys,
					StartIndex:            int32(idx), //nolint: gosec
				})
			}
		}
	}
	// call predicates to evaluate each node
	result, predicateErrors := p.checkPreemptionPredicates(predicateChecks, victimsByNode)
	if result != nil && result.success {
		return result.nodeID, result.victims, true
	}
	if len(predicateErrors) > 0 {
		p.ask.SendPredicatesFailedEvent(predicateErrors)
	}
	return "", nil, false
}

func (p *Preemptor) TryPreemption() (*AllocationResult, bool) {
	// validate that sufficient capacity can be freed
	if !p.checkPreemptionQueueGuarantees() {
		p.ask.LogAllocationFailure(common.PreemptionDoesNotGuarantee, true)
		return nil, false
	}

	// ensure required data structures are populated
	// building the data structures can cancel reservations on the nodes we walk. Those reservations are
	// gone whether or not the preemption below succeeds, so the release must be accounted for here
	// instead of on the return paths: all but one of them bail out without an allocation result.
	released := p.initWorkingState()
	p.application.executeReservationReleasedCallback(released)

	// try to find a node to schedule on and victims to preempt
	nodeID, nodeVictims, ok := p.tryNodes()
	if !ok {
		// no preemption possible
		return nil, false
	}

	// look for additional victims in case we have not yet made enough capacity in the queue
	extraVictims, ok := p.calculateAdditionalVictims(nodeVictims)
	if !ok {
		// not enough resources were preempted
		return nil, false
	}
	if len(nodeVictims)+len(extraVictims) == 0 {
		return nil, false
	}

	// Did victims collected so far fulfill the ask need? In case of any shortfall between the ask resource requirement
	// and total victims resources, preemption won't help even though victims has been collected.

	// Holds total victims resources and node-specific victims resources
	totalVictimsResource := resources.NewResource()
	nodeVictimsResource := resources.NewResource()

	fitIn := p.nodeAvailableMap[nodeID].FitIn(p.ask.GetAllocatedResource())

	// Victims selected for the chosen node by tryNodes() are required for node capacity
	// and predicate constraints (e.g. PodAntiAffinity) evaluated by the ResourceManager plugin.
	// They must not be truncated based on raw ask resource demand.
	var finalVictims []*Allocation
	for _, victim := range nodeVictims {
		finalVictims = append(finalVictims, victim)
		allocRes := victim.GetAllocatedResource()
		if !victim.IsForeign() {
			totalVictimsResource.AddTo(allocRes)
		}
		nodeVictimsResource.AddTo(allocRes)
	}

	// Since there could be more extra victims than the actual need, ensure only required victims are filtered finally
	// to do: There is room for improvements especially when there are more victims. victims could be chosen based
	// on different criteria. for example, victims could be picked up either from specific node (bin packing) or
	// from multiple nodes (fair) given the choices.
	for _, victim := range extraVictims {
		// Victims from any node is acceptable as long as chosen node has enough space to accommodate the ask
		// Otherwise, preempting victims from 'n' different nodes doesn't help to achieve the goal.
		if victim.GetNodeID() != nodeID {
			if !fitIn {
				continue
			}
		}
		// check if victim contributes to any resource dimension that is still needed
		allocRes := victim.GetAllocatedResource()
		for k, needVal := range p.ask.GetAllocatedResource().Resources {
			if allocRes.Resources[k] <= 0 {
				continue
			}
			if (fitIn && totalVictimsResource.Resources[k] < needVal) ||
				p.hasResourceShortfall(nodeID, k, needVal, nodeVictimsResource, totalVictimsResource) {
				finalVictims = append(finalVictims, victim)
				totalVictimsResource.AddTo(allocRes)
				if victim.GetNodeID() == nodeID {
					nodeVictimsResource.AddTo(allocRes)
				}
				break
			}
		}
	}

	if p.hasPreemptionShortfall(nodeID, nodeVictimsResource, totalVictimsResource) {
		p.ask.LogAllocationFailure(common.PreemptionShortfall, true)
		return nil, false
	}

	// Has any victim released?
	// (Placeholder ?) Allocation chosen as victim earlier in the beginning of preemption cycle but released in the meantime also should be prevented from
	// proceeding further to avoid choosing the same allocation which is already at the verge of replacement process for this current preemption cycle.
	var preemptedVictims []*Allocation
	for _, victim := range finalVictims {
		err := victim.MarkPreempted()
		if err != nil {
			log.Log(log.SchedPreemption).Info("Victim is already released, so marking earlier allocations as un preempted and not moving forward further on this preemption",
				zap.String("askApplicationID", p.ask.applicationID),
				zap.String("askAllocationKey", p.ask.allocationKey),
				zap.String("victimApplicationID", victim.GetApplicationID()),
				zap.String("victimAllocationKey", victim.GetAllocationKey()),
				zap.Error(err))
			// revert preempted victims (if any) to old state
			for _, v := range preemptedVictims {
				v.MarkUnPreempted()
			}
			// victim already released, so preemption doesn't help
			p.ask.LogAllocationFailure(common.PreemptionVictimsReleased, true)
			return nil, false
		}
		preemptedVictims = append(preemptedVictims, victim)
	}

	// preempt the victims
	for _, victim := range finalVictims {
		if !victim.IsForeign() {
			if victimQueue := p.queue.GetQueueByAppID(victim.GetApplicationID()); victimQueue != nil {
				victimQueue.IncPreemptingResource(victim.GetAllocatedResource())
				log.Log(log.SchedPreemption).Info("Preempting task",
					zap.String("askApplicationID", p.ask.applicationID),
					zap.String("askAllocationKey", p.ask.allocationKey),
					zap.String("victimQueue", p.queue.Name),
					zap.String("victimApplicationID", victim.GetApplicationID()),
					zap.String("victimAllocationKey", victim.GetAllocationKey()),
					zap.Stringer("victimAllocatedResource", victim.GetAllocatedResource()),
					zap.String("victimNodeID", victim.GetNodeID()),
					zap.String("victimQueue", victimQueue.Name),
				)
				victim.SendPreemptedBySchedulerEvent(p.ask.allocationKey, p.ask.applicationID, p.application.queuePath)
			} else {
				log.Log(log.SchedPreemption).Warn("BUG: Queue not found for preemption victim",
					zap.String("queue", p.queue.Name),
					zap.String("victimApplicationID", victim.GetApplicationID()),
					zap.String("victimAllocationKey", victim.GetAllocationKey()))
			}
		}
	}

	// mark ask as having triggered preemption so that we don't preempt again
	p.ask.MarkTriggeredPreemption()

	// notify RM that victims should be released
	p.application.notifyRMAllocationReleased(finalVictims, si.TerminationType_PREEMPTED_BY_SCHEDULER,
		"preempting allocations to free up resources to run ask: "+p.ask.GetAllocationKey())

	// reserve the selected node for the new allocation if it will fit
	log.Log(log.SchedPreemption).Info("Reserving node for ask after preemption",
		zap.String("allocationKey", p.ask.GetAllocationKey()),
		zap.String("nodeID", nodeID),
		zap.Int("collected victim count", len(nodeVictims)+len(extraVictims)),
		zap.Int("preempted victim count", len(finalVictims)))
	return newReservedAllocationResult(nodeID, p.ask), true
}

func (p *Preemptor) hasPreemptionShortfall(nodeID string, nodeVictimsResource *resources.Resource, totalVictimsResource *resources.Resource) bool {
	if nodeVictimsResource.IsEmpty() && totalVictimsResource.IsEmpty() {
		return true
	}
	for k, needVal := range p.ask.GetAllocatedResource().Resources {
		if p.hasResourceShortfall(nodeID, k, needVal, nodeVictimsResource, totalVictimsResource) {
			return true
		}
	}
	return false
}

func (p *Preemptor) hasResourceShortfall(nodeID string, resType string, needVal resources.Quantity, nodeVictimsResource *resources.Resource, totalVictimsResource *resources.Resource) bool {
	// Node physical capacity check:
	// Target node available capacity plus victims on this node must satisfy ask demand
	nodeAvail := p.nodeAvailableMap[nodeID].Resources[resType]
	if nodeAvail+nodeVictimsResource.Resources[resType] < needVal {
		return true
	}

	// Queue quota headroom check:
	// Queue headroom plus total victims preempted across the cluster must satisfy ask demand
	if p.headRoom != nil {
		if queueAvail, ok := p.headRoom.Resources[resType]; ok {
			if queueAvail+totalVictimsResource.Resources[resType] < needVal {
				return true
			}
		}
	}
	return false
}

// Duplicate creates a copy of this snapshot into the given map by queue path
func (qps *QueuePreemptionSnapshot) Duplicate(copy map[string]*QueuePreemptionSnapshot) *QueuePreemptionSnapshot {
	if qps == nil {
		return nil
	}
	if existing, ok := copy[qps.QueuePath]; ok {
		return existing
	}

	var parent *QueuePreemptionSnapshot = nil
	if qps.Parent != nil {
		qps.Parent.Duplicate(copy)
		parent = qps.Parent.Duplicate(copy)
	}
	snapshot := &QueuePreemptionSnapshot{
		Parent:             parent,
		QueuePath:          qps.QueuePath,
		Leaf:               qps.Leaf,
		AllocatedResource:  qps.AllocatedResource.Clone(),
		PreemptingResource: qps.PreemptingResource.Clone(),
		MaxResource:        qps.MaxResource.Clone(),
		GuaranteedResource: qps.GuaranteedResource.Clone(),
		PotentialVictims:   qps.PotentialVictims,
		AskQueue:           qps.AskQueue,
	}
	copy[qps.QueuePath] = snapshot
	return snapshot
}

func (qps *QueuePreemptionSnapshot) GetPreemptableResource() *resources.Resource {
	// No usage, so nothing to preempt
	if qps == nil || qps.AllocatedResource.IsEmpty() {
		return nil
	}

	parentPreemptableResource := qps.Parent.GetPreemptableResource()
	actual := resources.SubOnlyExisting(qps.AllocatedResource, qps.PreemptingResource)

	// Calculate preemptable resource. +ve means Over utilized, -ve means Under utilized, 0 means correct utilization
	guaranteed := qps.GuaranteedResource
	actual = resources.SubOnlyExisting(actual, guaranteed)
	preemptableResource := actual

	// Keep only the resource type which needs to be preempted
	for k, v := range actual.Resources {
		// Under-utilized or completely used resource types
		if v <= 0 {
			delete(preemptableResource.Resources, k)
		} else { // Over utilized resource types
			preemptableResource.Resources[k] = v
		}
	}
	// When nothing to preempt or usage equals guaranteed in current queue, return as is.
	// Otherwise, doing min calculation with parent level (for a different res types) would lead to a wrong perception
	// of choosing this current queue to select the victims when that is not the fact.
	// As you move down the hierarchy, results calculated at lower level has higher precedence.
	if preemptableResource.IsEmpty() || qps.Parent.isAncestorOfStarvingAsk() {
		return preemptableResource
	}

	// Calculate min of current (leaf) and parent queue preemptable resource using current (leaf) queue as base because overall intention
	// is to preempt something from the current queue (leaf).
	// There is no use for the resource types not present in current (leaf) queue but available in parent queue
	// (might be because of other current queue siblings) and also leads to wrong perception.
	// So minimum would be derived only for resource types in current (leaf) queue preemptable resource.
	return resources.ComponentWiseMinOnlyExisting(preemptableResource, parentPreemptableResource)
}

func (qps *QueuePreemptionSnapshot) isAncestorOf(other *QueuePreemptionSnapshot) bool {
	if qps == nil || other == nil {
		return false
	}
	for cur := other.Parent; cur != nil; cur = cur.Parent {
		if cur.QueuePath == qps.QueuePath {
			return true
		}
	}
	return false
}

func (qps *QueuePreemptionSnapshot) hasRemainingGuaranteed() bool {
	if qps == nil || qps.GuaranteedResource.IsEmpty() {
		return false
	}
	used := resources.SubOnlyExisting(qps.AllocatedResource, qps.PreemptingResource)
	return !resources.SubOnlyExisting(qps.GuaranteedResource, used).IsEmpty()
}

func (qps *QueuePreemptionSnapshot) isAncestorOfStarvingAsk() bool {
	return qps != nil && qps.isAncestorOf(qps.AskQueue) && qps.AskQueue.hasRemainingGuaranteed()
}

func (qps *QueuePreemptionSnapshot) GetRemainingGuaranteedResource() *resources.Resource {
	if qps == nil {
		return nil
	}
	parent := qps.Parent.GetRemainingGuaranteedResource()
	remainingGuaranteed := qps.GuaranteedResource

	// No Guaranteed set, so nothing remaining
	// In case of guaranteed not set for queues at specific level, inherits the same from parent queue.
	// If the parent too (or ancestors all the way upto root) doesn't have guaranteed set, then nil is returned.
	// Otherwise, parent's guaranteed (or ancestors) would be used.
	if parent.IsEmpty() && remainingGuaranteed.IsEmpty() {
		return nil
	}
	used := resources.SubOnlyExisting(qps.AllocatedResource, qps.PreemptingResource)
	remainingGuaranteed = resources.SubOnlyExisting(remainingGuaranteed, used)
	if !remainingGuaranteed.IsEmpty() && qps.AskQueue != nil {
		// In case ask queue has guaranteed set, its own values carries higher precedence over the parent or ancestor
		if qps.AskQueue.QueuePath == qps.QueuePath {
			return resources.MergeIfNotPresent(remainingGuaranteed, parent)
		}
		// Queue (potential victim queue path) being processed currently sharing common ancestors or parent with ask queue should not propagate its
		// actual remaining guaranteed to rest of queue's in the queue hierarchy downwards to let them use their own remaining guaranteed only if guaranteed
		// has been set. Otherwise, propagating the remaining guaranteed downwards would give wrong perception and those queues might not be chosen
		// as victims for sibling ( who is under guaranteed and starving for resources) in the same level.
		// Overall, this increases the chance of choosing victims for preemptor from siblings without causing preemption storm or loop.
		if qps.isAncestorOfStarvingAsk() {
			return nil
		}
	}
	return resources.ComponentWiseMin(remainingGuaranteed, parent)
}

// GetGuaranteedResource computes the current guaranteed resources considering parent guaranteed
func (qps *QueuePreemptionSnapshot) GetGuaranteedResource() *resources.Resource {
	if qps == nil {
		return resources.NewResource()
	}
	return resources.ComponentWiseMin(qps.Parent.GetGuaranteedResource(), qps.GuaranteedResource)
}

// GetMaxResource computes the current max resources considering parent max
func (qps *QueuePreemptionSnapshot) GetMaxResource() *resources.Resource {
	if qps == nil {
		return resources.NewResource()
	}
	return resources.ComponentWiseMin(qps.Parent.GetMaxResource(), qps.MaxResource)
}

// AddAllocation adds an allocation to this snapshot's resource usage
func (qps *QueuePreemptionSnapshot) AddAllocation(alloc *resources.Resource) {
	if qps == nil {
		return
	}
	qps.Parent.AddAllocation(alloc)
	qps.AllocatedResource.AddTo(alloc)
}

// RemoveAllocation removes an allocation from this snapshot's resource usage
func (qps *QueuePreemptionSnapshot) RemoveAllocation(alloc *resources.Resource) {
	if qps == nil {
		return
	}
	qps.Parent.RemoveAllocation(alloc)
	qps.AllocatedResource.SubFrom(alloc)
}

// sortVictimsForPreemption sorts allocations on each node, preferring those that are not originating tasks for an
// application, those that have opted-in to preemption, lower priority, newest first, and finally the allocation key
func sortVictimsForPreemption(allocationsByNode map[string][]*Allocation) {
	for _, allocations := range allocationsByNode {
		sort.SliceStable(allocations, func(i, j int) bool {
			leftAsk := allocations[i]
			rightAsk := allocations[j]

			// sort asks which are not app originators first
			if leftAsk.IsOriginator() && !rightAsk.IsOriginator() {
				return false
			}
			if rightAsk.IsOriginator() && !leftAsk.IsOriginator() {
				return true
			}

			// next those that allow themselves to be preempted
			if leftAsk.IsAllowPreemptSelf() && !rightAsk.IsAllowPreemptSelf() {
				return true
			}
			if rightAsk.IsAllowPreemptSelf() && !leftAsk.IsAllowPreemptSelf() {
				return false
			}

			// next sort by priority ascending
			if leftAsk.GetPriority() != rightAsk.GetPriority() {
				return leftAsk.GetPriority() < rightAsk.GetPriority()
			}

			// next sort by creation time descending
			if !leftAsk.GetCreateTime().Equal(rightAsk.GetCreateTime()) {
				return leftAsk.GetCreateTime().After(rightAsk.GetCreateTime())
			}

			// creation times from the shim are whole seconds, break the tie so the order does not depend on map iteration
			return leftAsk.GetAllocationKey() < rightAsk.GetAllocationKey()
		})
	}
}

// batchPreemptionChecks splits predicate checks into groups by batch size
func batchPreemptionChecks(checks []*si.PreemptionPredicatesArgs, batchSize int) [][]*si.PreemptionPredicatesArgs {
	var result [][]*si.PreemptionPredicatesArgs
	for i := 0; i < len(checks); i += batchSize {
		end := min(i+batchSize, len(checks))
		result = append(result, checks[i:end])
	}
	return result
}

// isAskQueueUnderGuaranteed Is Ask Queue (not in general sense) under guaranteed purely based on the ask's resource requirement?
// Traverse each ask's res type, confirm its existence in ask queue and check whether it has -ve or not.
// -ve value means over guaranteed, return false to confirm the same
// For all other cases (even if non-matching res type has -ve value), return true
func isAskQueueUnderGuaranteed(askResource *resources.Resource, askQueue *resources.Resource) bool {
	for resType := range askResource.Resources {
		if val, ok := askQueue.Resources[resType]; ok {
			if val < 0 {
				return false
			}
		}
	}
	return true
}

// isVictimQueueOverGuaranteed Is Victim Queue (not in general sense) over guaranteed purely based on the ask's resource requirement?
// Traverse each ask's res type, confirm its existence in victim queue and check whether it has -ve or not.
// -ve value means over guaranteed, return true to confirm the same
// For all other cases (even if non-matching res type has -ve value), return false
func isVictimQueueOverGuaranteed(askResource *resources.Resource, victimQueue *resources.Resource) bool {
	for resType := range askResource.Resources {
		if val, ok := victimQueue.Resources[resType]; ok {
			if val < 0 {
				return true
			}
		}
	}
	return false
}
