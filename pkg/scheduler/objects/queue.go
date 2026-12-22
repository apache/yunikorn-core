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
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/looplab/fsm"
	"go.uber.org/zap"

	"github.com/apache/yunikorn-core/pkg/common"
	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/common/resources"
	"github.com/apache/yunikorn-core/pkg/common/security"
	"github.com/apache/yunikorn-core/pkg/events"
	"github.com/apache/yunikorn-core/pkg/locking"
	"github.com/apache/yunikorn-core/pkg/log"
	"github.com/apache/yunikorn-core/pkg/metrics"
	schedEvt "github.com/apache/yunikorn-core/pkg/scheduler/objects/events"
	"github.com/apache/yunikorn-core/pkg/scheduler/objects/template"
	"github.com/apache/yunikorn-core/pkg/scheduler/policies"
	"github.com/apache/yunikorn-core/pkg/scheduler/ugm"
	"github.com/apache/yunikorn-core/pkg/webservice/dao"
)

var (
	maxPreemptionsPerQueue = 10 // maximum number of asks to attempt to preempt for in a single queue
)

// Queue structure inside Scheduler
// +lockclass:Queue
// +checklocksguardedby:RWMutex
type Queue struct {
	// +checklocksunguarded
	QueuePath string // Fully qualified path for the queue
	// +checklocksunguarded
	Name string // Queue name as in the config etc.

	sortType        policies.SortPolicy     // How applications (leaf) or queues (parents) are sorted
	children        map[string]*Queue       // Only for direct children, parent queue only
	childPriorities map[string]int32        // cached priorities for child queues
	applications    map[string]*Application // only for leaf queue
	appPriorities   map[string]int32        // cached priorities for application
	reservedApps    map[string]int          // applications reserved within this queue, with reservation count
	// link back to the parent in the scheduler, set on creation and never changed,
	// so it is read without the lock
	// +checklocksunguarded
	parent               *Queue
	pending              *resources.Resource       // pending resource for the apps in the queue
	allocatedResource    *resources.Resource       // allocated resource for the apps in the queue
	preemptingResource   *resources.Resource       // preempting resource for the apps in the queue
	prioritySortEnabled  bool                      // whether priority is used for request sorting
	priorityPolicy       policies.PriorityPolicy   // priority policy
	priorityOffset       int32                     // priority offset for this queue relative to others
	preemptionPolicy     policies.PreemptionPolicy // preemption policy
	preemptionDelay      time.Duration             // time delay before preemption is considered
	quotaPreemptionDelay time.Duration             // time delay before quota preemption is considered
	currentPriority      int32                     // the current scheduling priority of this queue

	// The queue properties should be treated as immutable the value is a merge of the
	// parent properties with the config for this queue only manipulated during creation
	// of the queue or via a queue configuration update.
	properties         map[string]string
	adminACL           security.ACL        // admin ACL
	submitACL          security.ACL        // submit ACL
	maxResource        *resources.Resource // When not set, max = nil
	guaranteedResource *resources.Resource // When not set, Guaranteed == 0
	isLeaf             bool                // this is a leaf queue or not (i.e. parent)
	isManaged          bool                // queue is part of the config, not auto created
	// the state of the queue for scheduling, set on creation and never replaced, the
	// state machine has its own locking
	// +checklocksunguarded
	stateMachine           *fsm.FSM
	stateTime              time.Time // last time the state was updated (needed for cleanup)
	maxRunningApps         uint64
	runningApps            uint64
	allocatingAcceptedApps map[string]bool
	template               *template.Template
	// set before the queue is added to its parent and never changed, no lock needed
	// +checklocksunguarded
	queueEvents *schedEvt.QueueEvents
	// appID mapping to queues, set on creation and never changed, no lock needed
	// +checklocksunguarded
	appQueueMapping          *AppQueueMapping
	quotaPreemptionStartTime time.Time
	isQuotaPreemptionRunning bool
	unschedAskBackoff        uint64
	askBackoffDelay          time.Duration
	reservationMaxTime       time.Duration // maximum time an ask can keep a node reserved
	lastAllocationTime       time.Time     // creation or last allocation time, orders tied sibling queues

	locking.RWMutex
}

// newBlankQueue creates a new empty queue objects with all values initialised.
// The queue it returns cannot be reached by anything else yet, which is what lets its callers
// finish building it without the queue lock. The claim is checked here: publishing the queue
// anywhere on the way to the return is reported.
// +checklocksreturnsfresh
func newBlankQueue() *Queue {
	return &Queue{
		children:                 make(map[string]*Queue),
		childPriorities:          make(map[string]int32),
		applications:             make(map[string]*Application),
		appPriorities:            make(map[string]int32),
		reservedApps:             make(map[string]int),
		allocatingAcceptedApps:   make(map[string]bool),
		properties:               make(map[string]string),
		stateMachine:             NewObjectState(),
		allocatedResource:        resources.NewResource(),
		preemptingResource:       resources.NewResource(),
		pending:                  resources.NewResource(),
		currentPriority:          configs.MinPriority,
		prioritySortEnabled:      true,
		preemptionDelay:          configs.DefaultPreemptionDelay,
		preemptionPolicy:         policies.DefaultPreemptionPolicy,
		quotaPreemptionDelay:     0,
		quotaPreemptionStartTime: time.Time{},
		askBackoffDelay:          configs.DefaultAskBackOffDelay,
		reservationMaxTime:       configs.DefaultReservationMaxTime,
		lastAllocationTime:       time.Now(),
	}
}

// NewConfiguredQueue creates a new queue from scratch based on the configuration
// lock free as it cannot be referenced yet.
// If the silence flag is set to true, the function will neither log the queue creation nor send a queue event.
func NewConfiguredQueue(conf configs.QueueConfig, parent *Queue, silence bool, appQueueMapping *AppQueueMapping) (*Queue, error) {
	sq := newBlankQueue()
	sq.Name = strings.ToLower(conf.Name)
	sq.QueuePath = strings.ToLower(conf.Name)
	sq.appQueueMapping = appQueueMapping
	if parent != nil {
		sq.QueuePath = parent.QueuePath + configs.DOT + sq.Name
	}
	sq.parent = parent
	// the queue is still being built and cannot be reached by anything else, so the fields
	// below are set and the helpers called without holding the queue lock; newBlankQueue
	// declares that and the analysis checks it holds all the way to addChildQueue
	sq.isManaged = true
	sq.maxRunningApps = conf.MaxApplications
	sq.updateMaxRunningAppsMetrics()

	// update the properties
	if _, err := sq.applyConf(conf, silence); err != nil {
		return nil, errors.Join(errors.New("configured queue creation failed: "), err)
	}

	// set the events before the queue is added to the parent as that publishes the queue
	if !silence {
		sq.queueEvents = schedEvt.NewQueueEvents(events.GetEventSystem())
	}

	// add to the parent, we might have an overall lock already
	// still need to make sure we lock the parent so we do not interfere with scheduling
	if parent != nil {
		// inherit filtered parent properties; sq.properties already holds this queue's config from applyConf
		sq.mergeProperties(parent.getProperties())
		sq.UpdateQueueProperties(nil)
		err := parent.addChildQueue(sq)
		if err != nil {
			return nil, errors.Join(errors.New("configured queue creation failed: "), err)
		}
	} else {
		sq.UpdateQueueProperties(nil)
	}

	if !silence {
		log.Log(log.SchedQueue).Info("configured queue added to scheduler",
			zap.String("queueName", sq.QueuePath))
		// YUNIKORN-3419: isManaged read after the queue is published to its parent
		sq.queueEvents.SendNewQueueEvent(sq.QueuePath, sq.isManaged) // +checklocksignore
	}
	return sq, nil
}

// NewRecoveryQueue creates a recovery queue if it does not exist. The recovery queue
// is a dynamic queue, but has an invalid name so that it cannot be directly referenced.
func NewRecoveryQueue(parent *Queue, appQueueMapping *AppQueueMapping) (*Queue, error) {
	if parent == nil {
		return nil, errors.New("recovery queue cannot be created with nil parent")
	}
	if parent.GetQueuePath() != configs.RootQueue {
		return nil, fmt.Errorf("recovery queue cannot be created with non-root parent: %s", parent.GetQueuePath())
	}
	queue, err := newDynamicQueueInternal(common.RecoveryQueue, true, parent, appQueueMapping)
	if err == nil {
		queue.Lock()
		defer queue.Unlock()
		queue.submitACL = security.ACL{}
		queue.sortType = policies.FifoSortPolicy
		// the recovery queue has no quota: remove what the child template of root set
		queue.properties = make(map[string]string)
		queue.maxResource = nil
		queue.guaranteedResource = nil
		queue.maxRunningApps = 0
		queue.updateGuaranteedResourceMetrics()
		queue.updateMaxResourceMetrics()
		queue.updateMaxRunningAppsMetrics()
	}
	return queue, err
}

// NewDynamicQueue creates a new queue to be added to the system based on the placement rules
// A dynamically added queue can never be the root queue so parent must be set
// lock free as it cannot be referenced yet
func NewDynamicQueue(name string, leaf bool, parent *Queue, appQueueMapping *AppQueueMapping) (*Queue, error) {
	// fail without a parent
	if parent == nil {
		return nil, fmt.Errorf("dynamic queue can not be added without parent: %s", name)
	}
	// name might not be checked do it here
	if err := configs.IsQueueNameValid(name); err != nil {
		return nil, err
	}
	if name == common.RecoveryQueue {
		return nil, fmt.Errorf("dynamic queue cannot be root.@recovery@")
	}
	return newDynamicQueueInternal(name, leaf, parent, appQueueMapping)
}

func newDynamicQueueInternal(name string, leaf bool, parent *Queue, appQueueMapping *AppQueueMapping) (*Queue, error) {
	sq := newBlankQueue()
	sq.Name = strings.ToLower(name)
	sq.QueuePath = parent.QueuePath + configs.DOT + sq.Name
	sq.parent = parent
	// as above: the queue is not reachable yet so no lock is taken
	sq.isManaged = false
	sq.isLeaf = leaf
	sq.appQueueMapping = appQueueMapping
	// set the events before the queue is added to the parent as that publishes the queue
	sq.queueEvents = schedEvt.NewQueueEvents(events.GetEventSystem())

	// add to the parent, we might have a partition lock already
	// still need to make sure we lock the parent so we do not interfere with scheduling
	err := parent.addChildQueue(sq)
	if err != nil {
		return nil, errors.Join(errors.New("dynamic queue creation failed: "), err)
	}

	sq.UpdateQueueProperties(nil)
	log.Log(log.SchedQueue).Info("dynamic queue added to scheduler",
		zap.String("queueName", sq.QueuePath))
	// YUNIKORN-3419: same as above
	sq.queueEvents.SendNewQueueEvent(sq.QueuePath, sq.isManaged) // +checklocksignore

	return sq, nil
}

// applyTemplate uses input template to initialize properties, maxResource, and guaranteedResource
// +checklocks:sq.RWMutex
func (sq *Queue) applyTemplate(childTemplate *template.Template) {
	sq.maxRunningApps = childTemplate.GetMaxApplications()
	sq.properties = childTemplate.GetProperties()
	// the resources in template are already checked
	sq.guaranteedResource = childTemplate.GetGuaranteedResource()
	sq.maxResource = childTemplate.GetMaxResource()
	// update metrics for guaranteed and max resource
	sq.updateGuaranteedResourceMetrics()
	sq.updateMaxResourceMetrics()
	sq.updateMaxRunningAppsMetrics()
}

// getProperties returns a copy of the properties for this queue
// Will never return a nil, can return an empty map.
func (sq *Queue) getProperties() map[string]string {
	props := make(map[string]string)
	if sq == nil {
		return props
	}
	sq.RLock()
	defer sq.RUnlock()
	maps.Copy(props, sq.properties)
	return props
}

// GetProperties returns a copy of the properties for this queue.
// Will never return nil; can return an empty map.
func (sq *Queue) GetProperties() map[string]string {
	return sq.getProperties()
}

// MergeParentProperties merges the parent queue properties with this queue's config properties.
// Config properties already set on the queue (from ApplyConf) override parent properties.
// This should be called after ApplyConf during config reload to re-apply inherited properties
// from the parent. Lock protected.
func (sq *Queue) MergeParentProperties() {
	// get parent properties outside of the lock to avoid potential deadlocks with parent queue lock
	parentProps := sq.parent.getProperties()
	sq.Lock()
	defer sq.Unlock()
	sq.mergeProperties(parentProps)
}

// mergeProperties merges filtered parent properties with this queue's config properties.
// Config properties already set on the queue (from applyConf) override parent properties.
// The parent map is a clean copy from getProperties() and becomes the resulting map.
// +checklocks:sq.RWMutex
func (sq *Queue) mergeProperties(parent map[string]string) {
	config := sq.properties
	for key, value := range parent {
		parent[key] = filterParentProperty(key, value)
	}
	maps.Copy(parent, config)
	sq.properties = parent
}

func convertDelay(value string, def time.Duration) (time.Duration, error) {
	result, err := time.ParseDuration(value)
	if err != nil {
		return def, err
	}
	if int64(result) <= int64(0) {
		return def, fmt.Errorf("delay must be positive value: %s", value)
	}
	return result, nil
}

func priorityOffset(value string) (int32, error) {
	intValue, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return 0, err
	}
	return int32(intValue), nil
}

func applicationSortPriorityEnabled(value string) (bool, error) {
	switch strings.ToLower(value) {
	case configs.ApplicationSortPriorityEnabled:
		return true, nil
	case configs.ApplicationSortPriorityDisabled:
		return false, nil
	default:
		return true, fmt.Errorf("unknown %s value: %s", configs.ApplicationSortPriority, value)
	}
}

// filterParentProperty modifies values from parent queues where necessary
func filterParentProperty(key string, value string) string {
	switch key {
	case configs.PriorityPolicy:
		// default is always used unless explicitly specified
		return policies.DefaultPriorityPolicy.String()
	case configs.PriorityOffset:
		// priority offsets are not inherited as they are additive
		return "0"
	case configs.PreemptionPolicy:
		// only 'disabled' should be allowed to propagate
		if pol, err := policies.PreemptionPolicyFromString(value); err != nil || pol != policies.DisabledPreemptionPolicy {
			return policies.DefaultPreemptionPolicy.String()
		}
	}
	return value
}

func unschedulableAskBackoff(value string) (uint64, error) {
	intValue, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, err
	}
	return intValue, nil
}

// ApplyConf is the locked version of applyConf.
// Mirroring addChildQueue, a parent queue without a child template in its config uses the template of its parent.
func (sq *Queue) ApplyConf(conf configs.QueueConfig) (*resources.Resource, error) {
	var parentTemplate *template.Template
	if sq.parent != nil {
		// get the parent template outside of the lock to avoid potential deadlocks with parent queue lock
		parentTemplate = sq.parent.getTemplate()
	}
	sq.Lock()
	defer sq.Unlock()
	oldMax, err := sq.applyConf(conf, false)
	if err == nil && !sq.isLeaf && sq.template == nil {
		sq.template = parentTemplate
	}
	return oldMax, err
}

// applyConf applies all the properties to the queue from the config.
// lock free call, must be called holding the queue lock or during create only.
// If the silence flag is set to true, the function will not log when setting users and groups.
// This function MUST be called holding the lock for the queue.
// +checklocks:sq.RWMutex
func (sq *Queue) applyConf(conf configs.QueueConfig, silence bool) (*resources.Resource, error) {
	// Set the ACLs
	var err error
	sq.submitACL, err = security.NewACL(conf.SubmitACL, silence)
	if err != nil {
		log.Log(log.SchedQueue).Error("parsing submit ACL failed this should not happen",
			zap.Error(err))
		return nil, err
	}
	sq.adminACL, err = security.NewACL(conf.AdminACL, silence)
	if err != nil {
		log.Log(log.SchedQueue).Error("parsing admin ACL failed this should not happen",
			zap.Error(err))
		return nil, err
	}
	// Change from unmanaged to managed
	if !sq.isManaged {
		log.Log(log.SchedQueue).Info("changed dynamic queue to managed",
			zap.String("queue", sq.QueuePath))
		sq.isManaged = true
	}

	// if the queue is marked for removal reverse that state
	if !sq.IsRunning() {
		err = sq.handleQueueEvent(Start)
		if err != nil {
			log.Log(log.SchedQueue).Info("managed queue state change failed",
				zap.String("queue", sq.QueuePath))
		}
	}
	prevLeaf := sq.isLeaf
	sq.isLeaf = !conf.IsParent()

	if prevLeaf != sq.isLeaf && sq.queueEvents != nil {
		sq.queueEvents.SendTypeChangedEvent(sq.QueuePath, sq.isLeaf)
	}

	if !sq.isLeaf {
		if err = sq.setTemplate(conf.ChildTemplate); err != nil {
			return nil, err
		}
	}

	oldMaxResource := sq.maxResource
	// Load the max & guaranteed resources and maxApps for all but the root queue
	if sq.Name != configs.RootQueue {
		if err = sq.setResourcesFromConf(conf.Resources); err != nil {
			return nil, err
		}
		sq.maxRunningApps = conf.MaxApplications
		sq.updateMaxRunningAppsMetrics()
	}
	sq.properties = conf.Properties
	return oldMaxResource, nil
}

// setPreemptionTime set the time the quota preemption should be triggered when a quota is changed.
// Updates the time if the delay is set / changes and the preemption is not running yet.
// This function MUST be called holding the lock for the queue.
// +checklocks:sq.RWMutex
func (sq *Queue) setPreemptionTime(oldMaxResource *resources.Resource, oldDelay time.Duration) {
	// if quota preemption is running nothing we do not have an influence
	if sq.isQuotaPreemptionRunning {
		return
	}
	// if the delay for the queue is not set do not trigger preemption
	if sq.quotaPreemptionDelay == 0 {
		sq.quotaPreemptionStartTime = time.Time{}
		return
	}
	// if no current limit we should not preempt even if it was set earlier, clear the start time
	if resources.IsZero(sq.maxResource) {
		sq.quotaPreemptionStartTime = time.Time{}
		log.Log(log.SchedQueue).Info("max resource is not set, removed quota preemption start time",
			zap.String("queue", sq.QueuePath))
		return
	}

	// usage is below max, so not required to set anything. clear the start time if it was set earlier.
	if sq.maxResource.StrictlyGreaterThanOrEqualsOnlyExisting(sq.allocatedResource) {
		sq.quotaPreemptionStartTime = time.Time{}
		log.Log(log.SchedQueue).Info("usage is below max resource, removed quota preemption start time",
			zap.String("queue", sq.QueuePath))
		return
	}

	// adjust the startup based on the diff between the delays if no change
	if resources.Equals(oldMaxResource, sq.maxResource) {
		if sq.quotaPreemptionStartTime.IsZero() {
			// if a delay is set later than the quota change we would like to trigger preemption even if no change for
			// max resources is detected. preemption trigger will clean up if usage is below max already.
			if oldDelay == 0 && sq.quotaPreemptionDelay > 0 {
				sq.quotaPreemptionStartTime = time.Now().Add(sq.quotaPreemptionDelay)
				log.Log(log.SchedQueue).Info("set quota preemption start time based on delay change",
					zap.String("queue", sq.QueuePath),
					zap.Time("quotaPreemptionStartTime", sq.quotaPreemptionStartTime))
			}
		} else {
			if oldDelay != sq.quotaPreemptionDelay {
				// apply the delta: this can be positive or negative does not matter. The resulting time could be in the
				// past: also not an issue.
				sq.quotaPreemptionStartTime = sq.quotaPreemptionStartTime.Add(sq.quotaPreemptionDelay - oldDelay)
				log.Log(log.SchedQueue).Info("updated quota preemption start time based on delay change",
					zap.String("queue", sq.QueuePath),
					zap.Time("quotaPreemptionStartTime", sq.quotaPreemptionStartTime),
					zap.Duration("delta", sq.quotaPreemptionDelay-oldDelay))
			}
		}
		return
	}
	// quota has been lowered, need to set the start time.
	if resources.StrictlyGreaterThan(oldMaxResource, sq.maxResource) {
		if !sq.quotaPreemptionStartTime.IsZero() {
			// multiple consecutive lowering of quotas detected: check for delay change
			if oldDelay != sq.quotaPreemptionDelay {
				sq.quotaPreemptionStartTime = sq.quotaPreemptionStartTime.Add(sq.quotaPreemptionDelay - oldDelay)
				log.Log(log.SchedQueue).Info("consecutive lowering of quota with delay change",
					zap.String("queue", sq.QueuePath),
					zap.Time("quotaPreemptionStartTime", sq.quotaPreemptionStartTime),
					zap.Duration("delta", sq.quotaPreemptionDelay-oldDelay))
				return
			}
			log.Log(log.SchedQueue).Info("consecutive lowering of quota: preemption time already set from earlier quota change",
				zap.String("queue", sq.QueuePath),
				zap.Time("quotaPreemptionStartTime", sq.quotaPreemptionStartTime))
			return
		}
		sq.quotaPreemptionStartTime = time.Now().Add(sq.quotaPreemptionDelay)
		log.Log(log.SchedQueue).Info("Setting quota preemption time",
			zap.String("queue", sq.QueuePath),
			zap.Stringer("old maxResource", oldMaxResource),
			zap.Stringer("maxResources", sq.maxResource),
			zap.Duration("delay", sq.quotaPreemptionDelay),
			zap.Time("quotaPreemptionStartTime", sq.quotaPreemptionStartTime))
		return
	}

	// Quota has been increased but earlier set quota changes not yet enforced.
	// Irrespective of whether quota increased from already lowered value or the original value (which is not yet enforced either ways),
	// decision would be taken later based on the usage then during the scheduling cycle
	// Adjust the delay only here if it has been changed
	if resources.StrictlyGreaterThan(sq.maxResource, oldMaxResource) {
		if !sq.quotaPreemptionStartTime.IsZero() {
			if oldDelay != sq.quotaPreemptionDelay {
				sq.quotaPreemptionStartTime = sq.quotaPreemptionStartTime.Add(sq.quotaPreemptionDelay - oldDelay)
				log.Log(log.SchedQueue).Info("consecutive change of quota with delay change",
					zap.String("queue", sq.QueuePath),
					zap.Time("quotaPreemptionStartTime", sq.quotaPreemptionStartTime),
					zap.Duration("delta", sq.quotaPreemptionDelay-oldDelay))
				return
			}
			log.Log(log.SchedQueue).Info("consecutive change of quota: preemption time already set from earlier quota change",
				zap.String("queue", sq.QueuePath),
				zap.Time("quotaPreemptionStartTime", sq.quotaPreemptionStartTime))
		}
	}
}

// ResetPreemptionTime reset the quota preemption variables
// Only for testing
func (sq *Queue) ResetPreemptionTime() {
	sq.Lock()
	defer sq.Unlock()
	sq.quotaPreemptionStartTime = time.Time{}
	sq.quotaPreemptionDelay = 0
	sq.isQuotaPreemptionRunning = false
}

// tryAcquirePreemption atomically checks all preconditions for quota preemption and marks the queue as running.
// This prevents concurrent goroutines from both passing the check before either sets the flag (TOCTOU).
// Returns true only if all conditions are met and the flag was successfully acquired.
// The caller MUST call setQuotaPreemptionState(false) when done.
func (sq *Queue) tryAcquirePreemption() bool {
	sq.Lock()
	defer sq.Unlock()
	// dynamic queues do not support quota preemption
	// already in progress: do not run again
	if !sq.isManaged || sq.isQuotaPreemptionRunning {
		return false
	}
	// usage is below max: no need to trigger. Happens if the queue drops below the new max when pods stop.
	if sq.maxResource.StrictlyGreaterThanOrEqualsOnlyExisting(sq.allocatedResource) {
		sq.quotaPreemptionStartTime = time.Time{}
		return false
	}
	// trigger if the time is right
	if sq.quotaPreemptionStartTime.IsZero() || time.Now().Before(sq.quotaPreemptionStartTime) {
		return false
	}
	sq.isQuotaPreemptionRunning = true
	return true
}

// setQuotaPreemptionState set or clear the running state for quota preemption. When done the start time is also cleared
// out preventing a re-run based on the same change
func (sq *Queue) setQuotaPreemptionState(run bool) {
	sq.Lock()
	defer sq.Unlock()
	if !run {
		sq.quotaPreemptionStartTime = time.Time{}
	}
	sq.isQuotaPreemptionRunning = run
}

// getQuotaPreemptionRunning returns the running state for quota preemption.
func (sq *Queue) getQuotaPreemptionRunning() bool {
	sq.RLock()
	defer sq.RUnlock()
	return sq.isQuotaPreemptionRunning
}

// setResourcesFromConf sets the maxResource and guaranteedResource of the queue from the config.
// +checklocks:sq.RWMutex
func (sq *Queue) setResourcesFromConf(resource configs.Resources) error {
	maxResource, err := resources.NewResourceFromConf(resource.Max)
	if err != nil {
		log.Log(log.SchedQueue).Error("parsing failed on max resources this should not happen",
			zap.String("queue", sq.QueuePath),
			zap.Error(err))
		return err
	}

	var guaranteedResource *resources.Resource
	guaranteedResource, err = resources.NewResourceFromConf(resource.Guaranteed)
	if err != nil {
		log.Log(log.SchedQueue).Error("parsing failed on guaranteed resources this should not happen",
			zap.String("queue", sq.QueuePath),
			zap.Error(err))
		return err
	}
	sq.setResources(guaranteedResource, maxResource)
	return nil
}

// +checklocks:sq.RWMutex
func (sq *Queue) setResources(guaranteedResource, maxResource *resources.Resource) {
	switch {
	case resources.StrictlyGreaterThanZero(maxResource):
		log.Log(log.SchedQueue).Debug("setting max resources",
			zap.String("queue", sq.QueuePath),
			zap.Stringer("current", sq.maxResource),
			zap.Stringer("new", maxResource))
		if !resources.Equals(sq.maxResource, maxResource) && sq.queueEvents != nil {
			sq.queueEvents.SendMaxResourceChangedEvent(sq.QueuePath, maxResource)
		}
		sq.maxResource = maxResource
		sq.updateMaxResourceMetrics()
	case sq.maxResource != nil:
		log.Log(log.SchedQueue).Debug("setting max resources",
			zap.String("queue", sq.QueuePath),
			zap.Stringer("current", sq.maxResource),
			zap.Stringer("new", maxResource))
		if sq.queueEvents != nil {
			sq.queueEvents.SendMaxResourceChangedEvent(sq.QueuePath, maxResource)
		}
		sq.maxResource = nil
		sq.updateMaxResourceMetrics()
	default:
		log.Log(log.SchedQueue).Debug("max resources setting ignored: cannot set zero max resources",
			zap.String("queue", sq.QueuePath))
	}

	switch {
	case resources.StrictlyGreaterThanZero(guaranteedResource):
		log.Log(log.SchedQueue).Debug("setting guaranteed resources",
			zap.String("queue", sq.QueuePath),
			zap.Stringer("current", sq.guaranteedResource),
			zap.Stringer("new", guaranteedResource))
		if !resources.Equals(sq.guaranteedResource, guaranteedResource) && sq.queueEvents != nil {
			sq.queueEvents.SendGuaranteedResourceChangedEvent(sq.QueuePath, guaranteedResource)
		}
		sq.guaranteedResource = guaranteedResource
		sq.updateGuaranteedResourceMetrics()
	case sq.guaranteedResource != nil:
		log.Log(log.SchedQueue).Debug("setting guaranteed resources",
			zap.String("queue", sq.QueuePath),
			zap.Stringer("current", sq.guaranteedResource),
			zap.Stringer("new", guaranteedResource))
		if sq.queueEvents != nil {
			sq.queueEvents.SendGuaranteedResourceChangedEvent(sq.QueuePath, guaranteedResource)
		}
		sq.guaranteedResource = nil
		sq.updateGuaranteedResourceMetrics()
	default:
		log.Log(log.SchedQueue).Debug("guaranteed resources setting ignored: cannot set zero guaranteed resources",
			zap.String("queue", sq.QueuePath))
	}
}

func (sq *Queue) SetResources(guaranteedResource, maxResource *resources.Resource) {
	sq.Lock()
	defer sq.Unlock()
	sq.setResources(guaranteedResource, maxResource)
}

// SetMaxRunningApps allows setting the maximum running apps on a queue
func (sq *Queue) SetMaxRunningApps(maxApps uint64) {
	if sq == nil {
		return
	}
	sq.Lock()
	defer sq.Unlock()
	sq.maxRunningApps = maxApps
	sq.updateMaxRunningAppsMetrics()
}

// setTemplate sets the template on the queue based on the config.
// lock free call, must be called holding the queue lock or during create only
// +checklocks:sq.RWMutex
func (sq *Queue) setTemplate(conf configs.ChildTemplate) error {
	t, err := template.FromConf(&conf)
	if err != nil {
		return err
	}
	sq.template = t
	return nil
}

// getTemplate returns the child template of the queue. Lock protected.
func (sq *Queue) getTemplate() *template.Template {
	sq.RLock()
	defer sq.RUnlock()
	return sq.template
}

// UpdateDynamicChildTemplates sets the child template of this queue on the dynamic parent queues below it.
// Dynamic parent queues are not updated by a config reload and always use the template of their parent.
// Existing dynamic leaf queues keep the values the template gave them when they were created. Lock protected.
func (sq *Queue) UpdateDynamicChildTemplates() {
	sq.setDynamicChildTemplates(sq.getTemplate())
}

// setDynamicChildTemplates sets the child template on the dynamic parent queues below this queue.
// Lock protected, recursive.
func (sq *Queue) setDynamicChildTemplates(t *template.Template) {
	for _, child := range sq.GetCopyOfChildren() {
		child.Lock()
		dynamicParent := !child.isManaged && !child.isLeaf
		if dynamicParent {
			child.template = t
		}
		child.Unlock()
		if dynamicParent {
			child.setDynamicChildTemplates(t)
		}
	}
}

// resetProperties resets values derived from queue properties to their defaults.
// This function MUST be called holding the lock for the queue.
// +checklocks:sq.RWMutex
func (sq *Queue) resetProperties() {
	sq.sortType = policies.FifoSortPolicy
	if !sq.isLeaf {
		sq.sortType = policies.FairSortPolicy
	}
	sq.prioritySortEnabled = true
	sq.priorityOffset = 0
	sq.priorityPolicy = policies.DefaultPriorityPolicy
	sq.preemptionPolicy = policies.DefaultPreemptionPolicy
	sq.preemptionDelay = configs.DefaultPreemptionDelay
	sq.unschedAskBackoff = 0
	sq.askBackoffDelay = configs.DefaultAskBackOffDelay
	sq.quotaPreemptionDelay = configs.DefaultQuotaPreemptionDelay
	sq.reservationMaxTime = configs.DefaultReservationMaxTime
}

// UpdateQueueProperties updates the queue properties defined as text
func (sq *Queue) UpdateQueueProperties(oldMaxResource *resources.Resource) {
	sq.Lock()
	defer sq.Unlock()
	if common.IsRecoveryQueue(sq.QueuePath) {
		// recovery queue properties should never be updated
		sq.sortType = policies.FifoSortPolicy
		return
	}
	oldDelay := sq.quotaPreemptionDelay
	sq.resetProperties()
	// walk over all properties and process
	var err error
	for key, value := range sq.properties {
		switch key {
		case configs.ApplicationSortPolicy:
			if sq.isLeaf {
				sq.sortType, err = policies.SortPolicyFromString(value)
				if err != nil {
					log.Log(log.SchedQueue).Debug("application sort property configuration error",
						zap.Error(err))
				}
				// if it is not defined default to fifo
				if sq.sortType == policies.Undefined {
					sq.sortType = policies.FifoSortPolicy
				}
			}
		case configs.ApplicationSortPriority:
			sq.prioritySortEnabled, err = applicationSortPriorityEnabled(value)
			if err != nil {
				log.Log(log.SchedQueue).Debug("queue application sort priority configuration error",
					zap.Error(err))
			}
		case configs.PriorityOffset:
			sq.priorityOffset, err = priorityOffset(value)
			if err != nil {
				log.Log(log.SchedQueue).Debug("queue priority offset configuration error",
					zap.Error(err))
			}
		case configs.PriorityPolicy:
			sq.priorityPolicy, err = policies.PriorityPolicyFromString(value)
			if err != nil {
				log.Log(log.SchedQueue).Debug("queue priority policy configuration error",
					zap.Error(err))
			}
		case configs.PreemptionPolicy:
			sq.preemptionPolicy, err = policies.PreemptionPolicyFromString(value)
			if err != nil {
				log.Log(log.SchedQueue).Debug("queue preemption policy configuration error",
					zap.Error(err))
			}
		case configs.PreemptionDelay:
			if sq.isLeaf {
				sq.preemptionDelay, err = convertDelay(value, configs.DefaultPreemptionDelay)
				if err != nil {
					log.Log(log.SchedQueue).Debug("preemption delay property configuration error",
						zap.Error(err))
				}
			}
		case configs.ApplicationUnschedulableAsksBackoff:
			sq.unschedAskBackoff, err = unschedulableAskBackoff(value)
			if err != nil {
				log.Log(log.SchedQueue).Debug("unschedulable ask backoff configuration error",
					zap.Error(err))
			}
		case configs.ApplicationUnschedulableAsksBackoffDelay:
			sq.askBackoffDelay, err = convertDelay(value, configs.DefaultAskBackOffDelay)
			if err != nil {
				log.Log(log.SchedQueue).Debug("unschedulable ask backoff delay configuration error",
					zap.Error(err))
			}
		case configs.QuotaPreemptionDelay:
			sq.quotaPreemptionDelay, err = convertDelay(value, configs.DefaultQuotaPreemptionDelay)
			if err != nil {
				log.Log(log.SchedQueue).Debug("quota preemption delay configuration error",
					zap.Error(err))
			}
		case configs.ReservationMaxTime:
			sq.reservationMaxTime, err = convertDelay(value, configs.DefaultReservationMaxTime)
			if err != nil {
				log.Log(log.SchedQueue).Debug("reservation max time configuration error",
					zap.Error(err))
			}
		default:
			// skip unknown properties just log them
			log.Log(log.SchedQueue).Debug("queue property skipped",
				zap.String("key", key),
				zap.String("value", value))
		}
	}
	sq.setPreemptionTime(oldMaxResource, oldDelay)
}

// GetQueuePath returns the fully qualified path of this queue.
func (sq *Queue) GetQueuePath() string {
	sq.RLock()
	defer sq.RUnlock()
	return sq.QueuePath
}

// IsStopped returns true if the queue in Stopped state.
// No Existing applications will be scheduled
// No new applications will be accepted.
func (sq *Queue) IsStopped() bool {
	return sq.stateMachine.Is(Stopped.String())
}

// IsDraining returns true if the queue in Draining state.
// Existing applications will still be scheduled
// No new applications will be accepted.
func (sq *Queue) IsDraining() bool {
	return sq.stateMachine.Is(Draining.String())
}

// IsRunning returns true if the queue in Active state.
func (sq *Queue) IsRunning() bool {
	return sq.stateMachine.Is(Active.String())
}

// CurrentState returns the current state of the queue in string form.
func (sq *Queue) CurrentState() string {
	return sq.stateMachine.Current()
}

// handleQueueEvent processes the state event for the queue.
// The state machine has its own locking, the queue lock guards the state time update.
// +checklocks:sq.RWMutex
func (sq *Queue) handleQueueEvent(event ObjectEvent) error {
	err := sq.stateMachine.Event(context.Background(), event.String(), sq.QueuePath)
	// err is nil the state transition was done
	if err == nil {
		sq.stateTime = time.Now()
		return nil
	}
	// handle the same state transition not nil error (limit of fsm).
	if err.Error() == noTransition {
		return nil
	}
	return err
}

// GetAllocatedResource returns a clone of the allocated resources for this queue.
func (sq *Queue) GetAllocatedResource() *resources.Resource {
	sq.RLock()
	defer sq.RUnlock()
	return sq.allocatedResource.Clone()
}

// GetPreemptingResource returns a clone of the preempting resources for this queue.
func (sq *Queue) GetPreemptingResource() *resources.Resource {
	sq.RLock()
	defer sq.RUnlock()
	return sq.preemptingResource.Clone()
}

// GetGuaranteedResource returns a clone of the guaranteed resource for the queue.
func (sq *Queue) GetGuaranteedResource() *resources.Resource {
	sq.RLock()
	defer sq.RUnlock()
	return sq.guaranteedResource.Clone()
}

// hasGuaranteed returns true if this queue or any parent has a guarantee set.
func (sq *Queue) hasGuaranteed() bool {
	for q := sq; q != nil; q = q.parent {
		if !q.GetGuaranteedResource().IsEmpty() {
			return true
		}
	}
	return false
}

// GetMaxApps returns the maximum number of applications that can run in this queue.
func (sq *Queue) GetMaxApps() uint64 {
	sq.RLock()
	defer sq.RUnlock()
	return sq.maxRunningApps
}

// GetActualGuaranteedResource returns the actual (including parent) guaranteed resources for the queue.
func (sq *Queue) GetActualGuaranteedResource() *resources.Resource {
	if sq == nil {
		return resources.NewResource()
	}
	parentGuaranteed := sq.parent.GetActualGuaranteedResource()
	sq.RLock()
	defer sq.RUnlock()
	return resources.ComponentWiseMin(sq.guaranteedResource, parentGuaranteed)
}

// GetPreemptableResource returns the actual (including parent) preemptable resources for the queue.
// Preemptable resource is nothing but the resources used above the guaranteed quota.
func (sq *Queue) GetPreemptableResource() *resources.Resource {
	if sq == nil {
		return resources.NewResource()
	}
	parentPreemptable := sq.parent.GetPreemptableResource()
	sq.RLock()
	defer sq.RUnlock()

	var preemptable *resources.Resource
	used := resources.SubOnlyExisting(sq.allocatedResource, sq.preemptingResource)
	if sq.guaranteedResource == nil {
		preemptable = used
	} else {
		preemptable = resources.SubOnlyExisting(sq.guaranteedResource, used)
	}
	return resources.ComponentWiseMin(preemptable, parentPreemptable)
}

func (sq *Queue) GetPreemptionDelay() time.Duration {
	sq.RLock()
	defer sq.RUnlock()
	return sq.preemptionDelay
}

// CheckSubmitAccess checks if the user has access to the queue to submit an application.
// The check is performed recursively: i.e. access to the parent allows access to this queue.
// This will check both submitACL and adminACL.
func (sq *Queue) CheckSubmitAccess(user security.UserGroup) bool {
	if common.IsRecoveryQueue(sq.QueuePath) {
		// recovery queue can never pass ACL checks
		return false
	}
	sq.RLock()
	allow := sq.submitACL.CheckAccess(user) || sq.adminACL.CheckAccess(user)
	sq.RUnlock()
	if !allow && sq.parent != nil {
		allow = sq.parent.CheckSubmitAccess(user)
	}
	return allow
}

// CheckAdminAccess checks if the user has access to the queue to perform administrative actions.
// The check is performed recursively: i.e. access to the parent allows access to this queue.
func (sq *Queue) CheckAdminAccess(user security.UserGroup) bool {
	sq.RLock()
	allow := sq.adminACL.CheckAccess(user)
	sq.RUnlock()
	if !allow && sq.parent != nil {
		allow = sq.parent.CheckAdminAccess(user)
	}
	return allow
}

// GetPartitionQueueDAOInfo returns the queue hierarchy as an object for a REST call.
// Include is false, which means that returns the specified queue object, but does not return the children of the specified queue.
func (sq *Queue) GetPartitionQueueDAOInfo(include bool) dao.PartitionQueueDAOInfo {
	queueInfo := dao.PartitionQueueDAOInfo{}
	children := sq.GetCopyOfChildren()
	if include {
		queueInfo.Children = make([]dao.PartitionQueueDAOInfo, 0, len(children))
		for _, child := range children {
			queueInfo.Children = append(queueInfo.Children, child.GetPartitionQueueDAOInfo(true))
		}
	}
	// we have held the read lock so following method should not take lock again.
	queueInfo.HeadRoom = sq.getHeadRoom().DAOMap()
	sq.RLock()
	defer sq.RUnlock()

	for _, child := range children {
		queueInfo.ChildNames = append(queueInfo.ChildNames, child.QueuePath)
	}
	queueInfo.QueueName = sq.QueuePath
	queueInfo.Status = sq.stateMachine.Current()
	queueInfo.PendingResource = sq.pending.DAOMap()
	queueInfo.MaxResource = sq.maxResource.DAOMap()
	queueInfo.GuaranteedResource = sq.guaranteedResource.DAOMap()
	queueInfo.AllocatedResource = sq.allocatedResource.DAOMap()
	queueInfo.PreemptingResource = sq.preemptingResource.DAOMap()
	queueInfo.IsLeaf = sq.isLeaf
	queueInfo.IsManaged = sq.isManaged
	queueInfo.CurrentPriority = sq.getCurrentPriority()
	queueInfo.TemplateInfo = sq.template.GetTemplateInfo()
	queueInfo.AbsUsedCapacity = resources.CalculateAbsUsedCapacity(sq.maxResource, sq.allocatedResource).DAOMap()
	queueInfo.SortingPolicy = sq.sortType.String()
	queueInfo.PrioritySorting = sq.prioritySortEnabled
	queueInfo.PreemptionEnabled = sq.preemptionPolicy != policies.DisabledPreemptionPolicy
	queueInfo.IsPreemptionFence = sq.preemptionPolicy == policies.FencePreemptionPolicy
	queueInfo.PreemptionDelay = sq.preemptionDelay.String()
	queueInfo.QuotaPreemptionDelay = sq.quotaPreemptionDelay.String()
	queueInfo.IsPriorityFence = sq.priorityPolicy == policies.FencePriorityPolicy
	queueInfo.PriorityOffset = sq.priorityOffset
	if !sq.quotaPreemptionStartTime.IsZero() {
		queueInfo.QuotaPreemptionStartTime = sq.quotaPreemptionStartTime.UnixNano()
	}
	queueInfo.IsQuotaPreemptionRunning = sq.isQuotaPreemptionRunning
	queueInfo.UnschedAskBackoff = sq.unschedAskBackoff
	queueInfo.AskBackoffDelay = sq.askBackoffDelay.String()
	queueInfo.Properties = make(map[string]string)
	maps.Copy(queueInfo.Properties, sq.properties)
	if sq.parent == nil {
		queueInfo.Parent = ""
	} else {
		queueInfo.Parent = sq.QueuePath[:strings.LastIndex(sq.QueuePath, configs.DOT)]
	}
	queueInfo.MaxRunningApps = sq.maxRunningApps
	queueInfo.RunningApps = sq.runningApps
	queueInfo.AllocatingAcceptedApps = make([]string, 0)
	for appID, result := range sq.allocatingAcceptedApps {
		if result {
			queueInfo.AllocatingAcceptedApps = append(queueInfo.AllocatingAcceptedApps, appID)
		}
	}
	return queueInfo
}

// GetPendingResource returns the pending resources for this queue.
func (sq *Queue) GetPendingResource() *resources.Resource {
	sq.RLock()
	defer sq.RUnlock()
	return sq.pending.Clone()
}

// hasPending reports whether this queue has pending resources, without copying them.
func (sq *Queue) hasPending() bool {
	sq.RLock()
	defer sq.RUnlock()
	return resources.StrictlyGreaterThanZero(sq.pending)
}

// getLastAllocationTime returns when this queue last got an allocation, or its creation time if never.
func (sq *Queue) getLastAllocationTime() time.Time {
	sq.RLock()
	defer sq.RUnlock()
	return sq.lastAllocationTime
}

// incPendingResource increments pending resource of this queue and its parents.
func (sq *Queue) incPendingResource(delta *resources.Resource) {
	// update the parent
	if sq.parent != nil {
		sq.parent.incPendingResource(delta)
	}
	// update this queue
	sq.Lock()
	defer sq.Unlock()
	sq.pending = resources.Add(sq.pending, delta)
	sq.updatePendingResourceMetrics()
}

// decPendingResource decrements pending resource of this queue and its parents.
func (sq *Queue) decPendingResource(delta *resources.Resource) {
	if sq == nil {
		return
	}
	// update the parent
	if sq.parent != nil {
		sq.parent.decPendingResource(delta)
	}
	// update this queue
	sq.Lock()
	defer sq.Unlock()
	var err error
	sq.pending, err = resources.SubErrorNegative(sq.pending, delta)
	if err != nil {
		log.Log(log.SchedQueue).Warn("Pending resources went negative",
			zap.String("queueName", sq.QueuePath),
			zap.Error(err))
	} else {
		sq.updatePendingResourceMetrics()
		// We should update the metrics before pruning the resource.
		// For example:
		// If we prune the resource first and the resource become nil after pruning,
		// the metrics will not be updated with nil resource, this is not expected.
		sq.pending.Prune()
	}
}

// AddApplication adds the application to the queue. All checks are assumed to have passed before we get here.
// No update of pending resource is needed as it should not have any requests yet.
// Replaces the existing application without further checks.
func (sq *Queue) AddApplication(app *Application) {
	sq.Lock()
	defer sq.Unlock()
	appID := app.ApplicationID
	sq.applications[appID] = app
	sq.queueEvents.SendNewApplicationEvent(sq.QueuePath, appID)
}

// RemoveApplication removes the app from the list of tracked applications. Make sure that the app
// is assigned to this queue and not removed yet.
// If not found this call is a noop
func (sq *Queue) RemoveApplication(app *Application) {
	// clean up any outstanding pending resources
	appID := app.ApplicationID
	if !sq.appExists(appID) {
		log.Log(log.SchedQueue).Debug("Application not found while removing from queue",
			zap.String("queueName", sq.QueuePath),
			zap.String("applicationID", appID))
		return
	}
	sq.queueEvents.SendRemoveApplicationEvent(sq.QueuePath, appID)
	if appPending := app.GetPendingResource(); !resources.IsZero(appPending) {
		sq.decPendingResource(appPending)
	}
	// clean up the allocated resource
	if appAllocated := app.GetAllocatedResource(); !resources.IsZero(appAllocated) {
		if err := sq.DecAllocatedResource(appAllocated); err != nil {
			log.Log(log.SchedQueue).Warn("failed to release allocated resources from queue",
				zap.String("appID", appID),
				zap.Error(err))
		}
	}
	// clean up the allocated placeholder resource
	if phAllocated := app.GetPlaceholderResource(); !resources.IsZero(phAllocated) {
		if err := sq.DecAllocatedResource(phAllocated); err != nil {
			log.Log(log.SchedQueue).Warn("failed to release placeholder resources from queue",
				zap.String("appID", appID),
				zap.Error(err))
		}
	}
	// clean up preempting resources
	preempting := resources.NewResource()
	for _, alloc := range app.GetAllAllocations() {
		if alloc.IsPreempted() {
			preempting.AddTo(alloc.GetAllocatedResource())
		}
	}
	if !resources.IsZero(preempting) {
		sq.DecPreemptingResource(preempting)
	}

	sq.Lock()
	delete(sq.applications, appID)
	delete(sq.appPriorities, appID)
	priority := sq.recalculatePriority()
	sq.Unlock()
	sq.removeAllocatingAccepted(appID)
	app.appEvents.SendRemoveApplicationEvent(appID)

	sq.parent.UpdateQueuePriority(sq.Name, priority)

	log.Log(log.SchedQueue).Info("Application completed and removed from queue",
		zap.String("queueName", sq.QueuePath),
		zap.String("applicationID", appID))
}

func (sq *Queue) appExists(appID string) bool {
	sq.RLock()
	defer sq.RUnlock()

	_, ok := sq.applications[appID]
	return ok
}

// GetCopyOfApps gets a shallow copy of all non-completed apps holding the lock
func (sq *Queue) GetCopyOfApps() map[string]*Application {
	sq.RLock()
	defer sq.RUnlock()
	appsCopy := make(map[string]*Application, len(sq.applications))
	maps.Copy(appsCopy, sq.applications)
	return appsCopy
}

// GetCopyOfChildren return a shallow copy of the child queue map.
// This is used by the partition manager to find all queues to clean however we can not
// guarantee that there is no new child added while we clean up since there is no overall
// lock on the scheduler. We'll need to test just before to make sure the parent is empty
func (sq *Queue) GetCopyOfChildren() map[string]*Queue {
	sq.RLock()
	defer sq.RUnlock()
	childCopy := make(map[string]*Queue)
	maps.Copy(childCopy, sq.children)
	return childCopy
}

// IsEmpty returns true if a queue is empty based on the following definition:
// A parent queue is empty when it has no children left
// A leaf queue is empty when there are no applications left
func (sq *Queue) IsEmpty() bool {
	sq.RLock()
	defer sq.RUnlock()
	if sq.isLeaf {
		return len(sq.applications) == 0
	}
	return len(sq.children) == 0
}

// removeChildQueue removes a child queue from this queue.
// No checks are performed: if the child has been removed already it is a noop.
// This may only be called by the queue removal itself on the registered parent.
// Queue removal is always a bottom up action: leaves first then the parent.
func (sq *Queue) removeChildQueue(name string) {
	sq.Lock()
	delete(sq.children, name)
	delete(sq.childPriorities, name)
	priority := sq.recalculatePriority()
	sq.Unlock()

	sq.parent.UpdateQueuePriority(sq.Name, priority)
}

// addChildQueue add a child queue to this queue.
// note: both child.isLeaf and child.isManaged must be already configured
// The child must still be unreachable when it gets here, which is what lets its fields be read
// and written below without the child lock. That is a contract on the caller now rather than a
// comment: it is checked at every call site. Inserting the child into this queue's guarded map
// publishes it as far as the callers are concerned, so nothing here may be repeated by them.
// +checklocksfresh:child
func (sq *Queue) addChildQueue(child *Queue) error {
	sq.Lock()
	defer sq.Unlock()
	if sq.isLeaf {
		return fmt.Errorf("cannot add a child queue to a leaf queue: %s", sq.QueuePath)
	}
	if sq.IsDraining() || sq.IsStopped() {
		return fmt.Errorf("cannot add a child queue when queue is marked for deletion: %s", sq.QueuePath)
	}

	// no need to lock child as it is a new queue which cannot be accessed yet
	sq.children[child.Name] = child
	sq.childPriorities[child.Name] = child.getCurrentPriority()

	if child.isLeaf {
		// managed (configured) leaf queue can't use template
		if child.isManaged {
			return nil
		}
		// try to use template if it is not nil
		if sq.template != nil {
			log.Log(log.SchedQueue).Debug("applying child template to new leaf queue",
				zap.String("child queue", child.QueuePath),
				zap.String("parent queue", sq.QueuePath),
				zap.Any("template", sq.template))
			child.applyTemplate(sq.template)
		}
		return nil
	}
	// don't override the template of non-leaf queue
	if child.template == nil {
		child.template = sq.template
		log.Log(log.SchedQueue).Debug("new parent queue inheriting template from parent queue",
			zap.String("child queue", child.QueuePath),
			zap.String("parent queue", sq.QueuePath))
	}
	return nil
}

// MarkQueueForRemoval marks the managed queue for removal from the system.
// This can be executed multiple times and is only effective the first time.
// This is a noop on an unmanaged queue.
func (sq *Queue) MarkQueueForRemoval() {
	if !sq.IsManaged() {
		return
	}
	children := sq.GetCopyOfChildren()
	// Mark the managed queue for deletion: it is removed from the config let it drain.
	// Also mark all the managed children for deletion.
	log.Log(log.SchedQueue).Info("marking managed queue for deletion",
		zap.String("queue", sq.QueuePath))
	sq.doRemoveQueue()
	// YUNIKORN-3419: guarded queue field read without the lock (parent-first path / after release / loop variable)
	if len(sq.children) > 0 { // +checklocksignore
		for _, child := range children {
			child.MarkQueueForRemoval()
		}
	}
}

func (sq *Queue) doRemoveQueue() {
	sq.Lock()
	defer sq.Unlock()
	if err := sq.handleQueueEvent(Remove); err != nil {
		log.Log(log.SchedQueue).Warn("failed to mark managed queue for deletion",
			zap.String("queue", sq.QueuePath),
			zap.Error(err))
	}
}

// GetChildQueue returns a queue if the name exists in the child map as a key.
func (sq *Queue) GetChildQueue(name string) *Queue {
	sq.RLock()
	defer sq.RUnlock()

	return sq.children[name]
}

// RemoveQueue remove the queue from the structure.
// Since nothing is allocated there shouldn't be anything referencing this queue anymore.
// The real removal is the removal of the queue from the parent's child list.
// Use a read lock on this queue to prevent other changes but allow status checks etc.
func (sq *Queue) RemoveQueue() bool {
	sq.RLock()
	defer sq.RUnlock()
	// cannot remove a managed queue that is running
	if sq.isManaged && sq.IsRunning() {
		return false
	}
	// cannot remove a queue that has children or applications assigned
	if len(sq.children) > 0 || len(sq.applications) > 0 {
		return false
	}
	log.Log(log.SchedQueue).Info("removing queue", zap.String("queue", sq.QueuePath))
	sq.removeMetrics()
	// root has no parent: it is removed when the partition is removed
	if sq.parent != nil {
		sq.parent.removeChildQueue(sq.Name)
	}
	sq.queueEvents.SendRemoveQueueEvent(sq.QueuePath, sq.isManaged)
	return true
}

// IsLeafQueue returns true is the queue a leaf. Returns false for a parent queue.
func (sq *Queue) IsLeafQueue() bool {
	sq.RLock()
	defer sq.RUnlock()
	return sq.isLeaf
}

// IsManaged returns true for a managed queue. Returns false for a dynamic queue.
func (sq *Queue) IsManaged() bool {
	sq.RLock()
	defer sq.RUnlock()
	return sq.isManaged
}

// test only
func (sq *Queue) isRoot() bool {
	return sq.parent == nil
}

// TryIncAllocatedResource increments the allocated resources for this queue (recursively).
// Guard against going over max resources if set
func (sq *Queue) TryIncAllocatedResource(alloc *resources.Resource) error {
	// check this queue: failure stops checks if the allocation is not part of a node addition
	// YUNIKORN-3419: guarded queue field read without the lock (parent-first path / after release / loop variable)
	if !sq.allocatedResFits(alloc) {
		return fmt.Errorf("allocation (%v) puts queue '%s' over maximum allocation (%v), current usage (%v)",
			alloc, sq.QueuePath, sq.maxResource, sq.allocatedResource) // +checklocksignore
	}
	// check the parent: need to pass before updating
	if sq.parent != nil {
		if err := sq.parent.TryIncAllocatedResource(alloc); err != nil {
			// only log the warning if we get to the leaf: otherwise we could spam the log with the same message
			// each time we return from a recursive call. Worst case (hierarchy depth-1) times.
			if sq.isLeaf { // +checklocksignore
				log.Log(log.SchedQueue).Warn("parent queue exceeds maximum resource",
					zap.String("leafQueue", sq.QueuePath),
					zap.Stringer("allocationRequest", alloc),
					zap.Stringer("queueUsage", sq.allocatedResource), // +checklocksignore
					zap.Stringer("maxResource", sq.maxResource),      // +checklocksignore
					zap.Error(err))
			}
			return err
		}
	}
	sq.Lock()
	defer sq.Unlock()
	// all OK update this queue
	sq.allocatedResource = resources.Add(sq.allocatedResource, alloc)
	sq.updateAllocatedResourceMetrics()
	// the root is never sorted and a negative delta is a placeholder replacement, not an allocation
	if sq.parent != nil && !alloc.HasNegativeValue() {
		sq.lastAllocationTime = time.Now()
	}
	return nil
}

// IncAllocatedResource increments the allocated resources for this queue (recursively). No queue limits are checked.
// In case any quota preemption already scheduled or any quota preemption delay is configured, set the same delay again
// so that any usage overflow over the max quota caused by alloc would be brought down when the delay expires.
func (sq *Queue) IncAllocatedResource(alloc *resources.Resource, isQuotaPreemptionEnabled bool) {
	// fall through if nil
	if sq == nil {
		return
	}

	// update parent
	sq.parent.IncAllocatedResource(alloc, isQuotaPreemptionEnabled)

	// update this queue
	sq.Lock()
	defer sq.Unlock()
	sq.allocatedResource = resources.Add(sq.allocatedResource, alloc)
	sq.updateAllocatedResourceMetrics()

	// Should apply quota preemption based on the config?
	if !isQuotaPreemptionEnabled ||
		!sq.quotaPreemptionStartTime.IsZero() ||
		!sq.isManaged ||
		sq.quotaPreemptionDelay == 0 ||
		resources.IsZero(sq.maxResource) ||
		sq.maxResource.StrictlyGreaterThanOrEqualsOnlyExisting(sq.allocatedResource) {
		return
	}
	// Override the earlier set quota preemption time with the configured delay.
	// Delay clock ticking from now.
	sq.quotaPreemptionStartTime = time.Now().Add(sq.quotaPreemptionDelay)
	log.Log(log.SchedQueue).Info("Overridden quota preemption time",
		zap.String("queue", sq.QueuePath),
		zap.Duration("delay", sq.quotaPreemptionDelay),
		zap.Time("quotaPreemptionStartTime", sq.quotaPreemptionStartTime))
}

// allocatedResFits adds the passed in resource to the allocatedResource of the queue and checks if it still fits in the
// queues' maximum. If the resource fits it returns true otherwise false.
// small helper method to access sq.maxResource+sq.allocatedResource and avoid Clone() call
func (sq *Queue) allocatedResFits(alloc *resources.Resource) bool {
	sq.RLock()
	defer sq.RUnlock()
	// on the root we want to reject a new allocation if it asks for resources not registered
	// so do not use the "undefined" flag, also handles pruned max for root
	if sq.isRoot() {
		return sq.maxResource.FitIn(resources.AddOnlyExisting(alloc, sq.allocatedResource))
	}
	// any other queue undefined is always good
	return sq.maxResource.FitInMaxUndef(resources.AddOnlyExisting(alloc, sq.allocatedResource))
}

// DecAllocatedResource decrement the allocated resources for this queue (recursively)
// Guard against going below zero resources.
func (sq *Queue) DecAllocatedResource(alloc *resources.Resource) error {
	if sq == nil {
		return fmt.Errorf("queue is nil")
	}

	// check this queue: failure stops checks
	// YUNIKORN-3419: same as above
	if alloc != nil && !sq.resourceFitsAllocated(alloc) {
		return fmt.Errorf("released allocation (%v) is larger than '%s' queue allocation (%v)",
			alloc, sq.QueuePath, sq.allocatedResource) // +checklocksignore
	}
	// check the parent: need to pass before updating
	if sq.parent != nil {
		if err := sq.parent.DecAllocatedResource(alloc); err != nil {
			// only log the warning if we get to the leaf: otherwise we spam the log with the same message
			// each time we return from a recursive call. Worst case (hierarchy depth-1) times.
			if sq.isLeaf { // +checklocksignore
				log.Log(log.SchedQueue).Warn("released allocation is larger than parent queue allocated resource",
					zap.String("leafQueue", sq.QueuePath),
					zap.Stringer("allocationRequest", alloc),
					zap.Stringer("queueUsage", sq.allocatedResource), // +checklocksignore
					zap.Stringer("maxResource", sq.maxResource),      // +checklocksignore
					zap.Error(err))
			}
			return err
		}
	}
	sq.Lock()
	defer sq.Unlock()
	// all OK update the queue
	sq.allocatedResource = resources.Sub(sq.allocatedResource, alloc)
	// We should update the metrics before pruning the resource.
	// For example:
	// If we prune the resource first and the resource become nil after pruning,
	// the metrics will not be updated with nil resource, this is not expected.
	sq.updateAllocatedResourceMetrics()
	sq.allocatedResource.Prune()
	return nil
}

// small helper method to access sq.allocatedResource and avoid Clone() call
func (sq *Queue) resourceFitsAllocated(res *resources.Resource) bool {
	sq.RLock()
	defer sq.RUnlock()
	return sq.allocatedResource.FitIn(res)
}

// IncPreemptingResource increments the preempting resources for this queue (recursively).
func (sq *Queue) IncPreemptingResource(alloc *resources.Resource) {
	if sq == nil {
		return
	}
	// update parent
	sq.parent.IncPreemptingResource(alloc)

	// update this queue
	sq.Lock()
	defer sq.Unlock()
	sq.preemptingResource = resources.Add(sq.preemptingResource, alloc)
	sq.updatePreemptingResourceMetrics()
}

// DecPreemptingResource decrements the preempting resources for this queue (recursively).
func (sq *Queue) DecPreemptingResource(alloc *resources.Resource) {
	if sq == nil {
		return
	}
	// update parent
	sq.parent.DecPreemptingResource(alloc)

	// update this queue
	sq.Lock()
	defer sq.Unlock()
	sq.preemptingResource = resources.Sub(sq.preemptingResource, alloc)
	sq.updatePreemptingResourceMetrics()
	// We should update the metrics before pruning the resource.
	// For example:
	// If we prune the resource first and the resource become nil after pruning,
	// the metrics will not be updated with nil resource, this is not expected.
	sq.preemptingResource.Prune()
}

func (sq *Queue) IsPrioritySortEnabled() bool {
	sq.RLock()
	defer sq.RUnlock()
	return sq.prioritySortEnabled
}

// sortApplications returns a sorted shallow copy of the applications in the queue.
// Applications are sorted using the sorting type of the queue.
// Only applications with a pending resource request are considered.
// Lock free call all locks are taken when needed in called functions
// If withPlaceholdersOnly is true, then only applications with at least one placeholder allocation are considered.
func (sq *Queue) sortApplications(withPlaceholdersOnly bool) []*Application {
	if !sq.IsLeafQueue() {
		return nil
	}

	apps := sq.GetCopyOfApps()
	if withPlaceholdersOnly {
		for key, app := range apps {
			if !app.HasPlaceholderAllocation() {
				delete(apps, key)
			}
		}
	}
	if len(apps) == 0 {
		return nil
	}

	// sort applications based on the sorting policy
	return sortApplications(apps, sq.getSortType(), sq.IsPrioritySortEnabled(), sq.GetGuaranteedResource())
}

// sortQueues returns a sorted shallow copy of the queues for this parent queue.
// Only queues with a pending resource request are considered. The queues are sorted using the
// sorting type for the parent queue.
// Lock free call all locks are taken when needed in called functions
func (sq *Queue) sortQueues() []*Queue {
	if sq.IsLeafQueue() {
		return nil
	}
	// the fair max of each child builds on the fair max of this queue, read it once so all children are compared
	// using the same values
	parentFairMax := sq.getFairMaxResource()
	// Create a list of the queues with pending resources
	children := sq.GetCopyOfChildren()
	sortedQueues := make([]queueSortKey, 0, len(children))
	for _, child := range children {
		// a stopped queue cannot be scheduled
		if child.IsStopped() {
			continue
		}
		// queue must have pending resources to be considered for scheduling
		if child.hasPending() {
			sortedQueues = append(sortedQueues, child.sortKey(parentFairMax))
		}
	}
	// give the stable sort a fixed input, longest waiting first
	slices.SortFunc(sortedQueues, func(l, r queueSortKey) int { return l.lastAllocation.Compare(r.lastAllocation) })
	// Sort the queues
	return sortQueue(sortedQueues, sq.getSortType(), sq.IsPrioritySortEnabled())
}

// getHeadRoom returns the headroom for the queue. This can never be more than the headroom for the parent.
// In case there are no nodes in a newly started cluster and no queues have a limit configured this call
// will return nil.
// NOTE: if a resource quantity is missing and a limit is defined the missing quantity will be seen as no limit.
func (sq *Queue) getHeadRoom() *resources.Resource {
	var parentHeadRoom *resources.Resource
	if sq.parent != nil {
		parentHeadRoom = sq.parent.getHeadRoom()
	}
	return sq.internalHeadRoom(parentHeadRoom)
}

// getMaxHeadRoom returns the maximum headRoom of a queue. The cluster size, which defines the root limit,
// is not relevant for this call. Contrary to the getHeadRoom call. This will return nil unless a limit is set.
// Used during scheduling in an auto-scaling cluster.
// NOTE: if a resource quantity is missing and a limit is defined the missing quantity will be seen as no limit.
func (sq *Queue) getMaxHeadRoom() *resources.Resource {
	var parentHeadRoom *resources.Resource
	if sq.parent != nil {
		parentHeadRoom = sq.parent.getMaxHeadRoom()
	} else {
		return nil
	}
	return sq.internalHeadRoom(parentHeadRoom)
}

// internalHeadRoom does the real headroom calculation.
func (sq *Queue) internalHeadRoom(parentHeadRoom *resources.Resource) *resources.Resource {
	sq.RLock()
	defer sq.RUnlock()
	headRoom := sq.maxResource

	// if we have no max set headroom is always the same as the parent
	if headRoom == nil {
		return parentHeadRoom
	}

	// calculate what we have left over after removing all allocation
	// ignore unlimited resource types (ie the ones not defined in max)
	headRoom = resources.SubOnlyExisting(headRoom, sq.allocatedResource)

	// check the minimum of the two: parentHeadRoom is nil for root
	if parentHeadRoom == nil {
		return headRoom
	}
	// take the minimum value of *all* resource types defined
	return resources.ComponentWiseMin(headRoom, parentHeadRoom)
}

// GetMaxResource returns the max resource for the queue. The max resource should never be larger than the
// max resource of the parent. The root queue always has its limit set to the total cluster size (dynamic
// based on node registration)
// In case there are no nodes in a newly started cluster and no queues have a limit configured this call
// will return nil.
// NOTE: if a resource quantity is missing and a limit is defined the missing quantity will be seen as a limit of 0.
// When defining a limit you therefore should define all resource quantities.
func (sq *Queue) GetMaxResource() *resources.Resource {
	// get the limit for the parent first and check against the queue's own
	var limit *resources.Resource
	if sq.parent != nil {
		limit = sq.parent.GetMaxResource()
	}
	return sq.internalGetMax(limit)
}

func (sq *Queue) cloneMaxResource() *resources.Resource {
	sq.RLock()
	defer sq.RUnlock()
	return sq.maxResource.Clone()
}

// getFairMaxResource computes the fair max resources for a given queue.
// Starting with the root, descend down to the target queue allowing children to override Resource values .
// If the root includes an explicit 0 value for a Resource, do not include it in the accumulator and treat it as missing.
// If no children provide a maximum capacity override, the resulting value will be the value found on the Root.
// It is useful for fair-scheduling to allow a ratio to be produced representing the rough utilization % of a given queue.
func (sq *Queue) getFairMaxResource() *resources.Resource {
	var limit *resources.Resource
	if sq.parent == nil {
		return sq.GetMaxResource().Clone()
	}

	limit = sq.parent.getFairMaxResource()
	return sq.internalGetFairMaxResource(limit)
}

// internalGetFairMaxResource does the real fair max calculation. The limit must not be changed, sortQueues passes
// the same fair max of the parent for all children.
func (sq *Queue) internalGetFairMaxResource(limit *resources.Resource) *resources.Resource {
	sq.RLock()
	defer sq.RUnlock()

	out := limit.Clone()
	if sq.maxResource.IsEmpty() || out.IsEmpty() {
		return out
	}

	// perform merge. child wins every resources collision
	maps.Copy(out.Resources, sq.maxResource.Resources)

	return out
}

// GetMaxQueueSet returns the max resource for the queue. The max resource should never be larger than the
// max resource of the parent. The cluster size, which defines the root limit, is not relevant for this call.
// Contrary to the GetMaxResource call. This will return nil unless a limit is set.
// Used during scheduling in an auto-scaling cluster.
// NOTE: if a resource quantity is missing and a limit is defined the missing quantity will be seen as a limit of 0.
// When defining a limit you therefore should define all resource quantities.
func (sq *Queue) GetMaxQueueSet() *resources.Resource {
	// get the limit for the parent first and check against the queue's own
	if sq.parent == nil {
		return nil
	}
	return sq.internalGetMax(sq.parent.GetMaxQueueSet())
}

// internalGetMax does the real max calculation.
func (sq *Queue) internalGetMax(parentLimit *resources.Resource) *resources.Resource {
	sq.RLock()
	defer sq.RUnlock()
	// no parent queue limit set, not even for root
	if parentLimit == nil {
		return sq.maxResource.Clone()
	}
	// parent limit set, no queue limit return parent
	if sq.maxResource == nil {
		return parentLimit
	}
	// calculate the smallest value for each type
	return resources.ComponentWiseMin(parentLimit, sq.maxResource)
}

// SetMaxResource sets the max resource for the root queue. Called as part of adding or removing a node.
// Should only happen on the root, all other queues get it from the config via properties.
func (sq *Queue) SetMaxResource(max *resources.Resource) {
	sq.Lock()
	defer sq.Unlock()

	if sq.parent != nil {
		log.Log(log.SchedQueue).Warn("Max resources set on a queue that is not the root",
			zap.String("queueName", sq.QueuePath))
		return
	}
	log.Log(log.SchedQueue).Info("updating root queue max resources",
		zap.Stringer("current max", sq.maxResource),
		zap.Stringer("new max", max))

	switch {
	case resources.StrictlyGreaterThanZero(max):
		log.Log(log.SchedQueue).Debug("setting max resources",
			zap.String("queue", sq.QueuePath),
			zap.Stringer("current", sq.maxResource),
			zap.Stringer("new", max))
		if !resources.Equals(sq.maxResource, max) && sq.queueEvents != nil {
			sq.queueEvents.SendMaxResourceChangedEvent(sq.QueuePath, max)
		}
		sq.maxResource = max.Clone()
		sq.updateMaxResourceMetrics()
	case sq.maxResource != nil:
		log.Log(log.SchedQueue).Debug("setting max resources",
			zap.String("queue", sq.QueuePath),
			zap.Stringer("current", sq.maxResource),
			zap.Stringer("new", max))
		if sq.queueEvents != nil {
			sq.queueEvents.SendMaxResourceChangedEvent(sq.QueuePath, max)
		}
		sq.maxResource = nil
		sq.updateMaxResourceMetrics()
	default:
		log.Log(log.SchedQueue).Debug("max resources setting ignored: cannot set zero max resources",
			zap.String("queue", sq.QueuePath))
	}
}

// canRunApp returns if the queue could run a new app for this queue (recursively).
// It takes into account allocatingAcceptedApps
func (sq *Queue) canRunApp(appID string) bool {
	if sq == nil {
		return true
	}
	if sq.parent != nil {
		parentCanRun := sq.parent.canRunApp(appID)
		if !parentCanRun {
			return false
		}
	}
	sq.Lock()
	defer sq.Unlock()
	// if we do not have a max set or this app is already tracked proceed
	if sq.maxRunningApps == 0 || sq.allocatingAcceptedApps[appID] {
		return true
	}
	running := sq.runningApps + uint64(len(sq.allocatingAcceptedApps)+1) //nolint: gosec
	return running <= sq.maxRunningApps
}

// TryAllocate tries to allocate a pending requests. This only gets called if there is a pending request
// on this queue or its children. This is a depth first algorithm: descend into the depth of the queue
// tree first. Child queues are sorted based on the configured queue sortPolicy. Queues without pending
// resources are skipped.
// Applications are sorted based on the application sortPolicy. Applications without pending resources are skipped.
// Lock free call this all locks are taken when needed in called functions
func (sq *Queue) TryAllocate(iterator func() NodeIterator, fullIterator func() NodeIterator, getnode func(string) *Node, allowPreemption bool) *AllocationResult {
	if sq.IsLeafQueue() {
		// get the headroom
		headRoom := sq.getHeadRoom()
		preemptionDelay := sq.GetPreemptionDelay()
		preemptAttemptsRemaining := maxPreemptionsPerQueue

		// process the apps (filters out app without pending requests)
		for _, app := range sq.sortApplications(false) {
			runnableInQueue := sq.canRunApp(app.ApplicationID)
			runnableByUserLimit := ugm.GetUserManager().CanRunApp(sq.QueuePath, app.ApplicationID, app.user)
			app.updateRunnableStatus(runnableInQueue, runnableByUserLimit)
			if app.IsAccepted() && (!runnableInQueue || !runnableByUserLimit) {
				continue
			}
			deadline := app.GetBackoffDeadline()
			if !deadline.IsZero() && time.Now().Before(deadline) {
				continue
			}
			result := app.tryAllocate(headRoom, allowPreemption, preemptionDelay, &preemptAttemptsRemaining, iterator, fullIterator, getnode)
			if result != nil {
				log.Log(log.SchedQueue).Info("allocation found on queue",
					zap.String("queueName", sq.QueuePath),
					zap.String("appID", app.ApplicationID),
					zap.Stringer("resultType", result.ResultType),
					zap.Stringer("allocation", result.Request))
				// if the app is still in Accepted state we're allocating placeholders.
				// we want to count these apps as running
				if app.IsAccepted() {
					sq.setAllocatingAccepted(app.ApplicationID)
				}
				return result
			}
		}
	} else {
		// process the child queues (filters out queues without pending requests)
		for _, child := range sq.sortQueues() {
			result := child.TryAllocate(iterator, fullIterator, getnode, allowPreemption)
			if result != nil {
				return result
			}
		}
	}
	return nil
}

func (sq *Queue) TryQuotaPreemption() {
	if sq.tryAcquirePreemption() {
		go func() {
			defer sq.setQuotaPreemptionState(false)
			log.Log(log.SchedQueue).Info("Preconditions has passed trigger preemption to enforce new max resources",
				zap.String("queueName", sq.GetQueuePath()),
				zap.Stringer("maxResource", sq.cloneMaxResource()))
			preemptor := NewQuotaPreemptor(sq)
			preemptor.tryPreemption()
		}() // fire preemption in a separate go routine to avoid blocking the quotapreemption loop
		return // no need to run quota preemption for sub-tree children when we quota preemption is running for parent queue
	}
	if sq.getQuotaPreemptionRunning() {
		return
	}
	if !sq.IsLeafQueue() {
		for _, child := range sq.GetCopyOfChildren() {
			child.TryQuotaPreemption()
		}
	}
}

// TryPlaceholderAllocate tries to replace a placeholders with a real allocation.
// This only gets called if there is a pending request on this queue or its children.
// This is a depth first algorithm: descend into the depth of the queue tree first. Child queues are sorted based on
// the configured queue sortPolicy. Queues without pending resources are skipped.
// Applications are sorted based on the application sortPolicy. Applications without pending resources are skipped.
// Lock free call this all locks are taken when needed in called functions
func (sq *Queue) TryPlaceholderAllocate(iterator func() NodeIterator, getnode func(string) *Node) *AllocationResult {
	if sq.IsLeafQueue() {
		// process the apps (filters out app without pending requests)
		for _, app := range sq.sortApplications(true) {
			result := app.tryPlaceholderAllocate(iterator, getnode)
			if result != nil {
				log.Log(log.SchedQueue).Info("allocation found on queue",
					zap.String("queueName", sq.QueuePath),
					zap.String("appID", app.ApplicationID),
					zap.Stringer("resultType", result.ResultType),
					zap.Stringer("allocation", result.Request))
				return result
			}
		}
	} else {
		// process the child queues (filters out queues without pending requests)
		for _, child := range sq.sortQueues() {
			result := child.TryPlaceholderAllocate(iterator, getnode)
			if result != nil {
				return result
			}
		}
	}
	return nil
}

// GetOutstandingRequests builds a slice of pending allocation asks that fits into the queue's headroom.
// This method can only be called for the root of the queue hierarchy. Otherwise it returns nil.
func (sq *Queue) GetOutstandingRequests() []*Allocation {
	total := make([]*Allocation, 0)
	if sq.parent != nil {
		return nil
	}

	for _, child := range sq.sortQueues() {
		_ = child.getOutStandingRequestsInternal(resources.NewResource(), &total)
	}
	return total
}

func (sq *Queue) getOutStandingRequestsInternal(parentHeadroom *resources.Resource, total *[]*Allocation) *resources.Resource {
	headRoom := sq.internalHeadRoom(parentHeadroom)
	outstandingTotal := resources.NewResource() // accumulated resource usage of all collected asks on this level

	if sq.IsLeafQueue() {
		// while calculating outstanding requests, we calculate all the requests that can fit into the queue's headroom,
		// all these requests are qualified to trigger the up scaling.
		for _, app := range sq.sortApplications(false) {
			// calculate the users' headroom
			// YUNIKORN-3419: application fields read without the application lock while walking the sorted application list
			userHeadroom := ugm.GetUserManager().Headroom(app.queuePath, app.ApplicationID, app.user) // +checklocksignore
			appTotal := app.getOutstandingRequests(headRoom, userHeadroom, total)
			outstandingTotal.AddTo(appTotal)
			headRoom = resources.SubOnlyExisting(headRoom, appTotal)
		}
	} else {
		for _, child := range sq.sortQueues() {
			queueTotal := child.getOutStandingRequestsInternal(headRoom, total)
			outstandingTotal.AddTo(queueTotal)
			headRoom = resources.SubOnlyExisting(headRoom, queueTotal)
		}
	}

	return outstandingTotal
}

// TryReservedAllocate tries to allocate a reservation.
// This only gets called if there is a pending request on this queue or its children.
// This is a depth first algorithm: descend into the depth of the queue tree first. Child queues are sorted based on
// the configured queue sortPolicy. Queues without pending resources are skipped.
// Applications are currently NOT sorted and are iterated over in a random order.
// Lock free call this all locks are taken when needed in called functions
func (sq *Queue) TryReservedAllocate(iterator func() NodeIterator) *AllocationResult {
	if sq.IsLeafQueue() {
		// skip if it has no reservations
		reservedCopy := sq.GetReservedApps()
		if len(reservedCopy) != 0 {
			// get the headroom
			headRoom := sq.getHeadRoom()
			// process the apps
			for appID, numRes := range reservedCopy {
				if numRes > 1 {
					log.Log(log.SchedQueue).Debug("multiple reservations found for application trying to allocate one",
						zap.String("appID", appID),
						zap.Int("reservations", numRes))
				}
				app := sq.GetApplication(appID)
				if app == nil {
					log.Log(log.SchedQueue).Debug("reservation(s) found but application did not exist in queue",
						zap.String("queueName", sq.QueuePath),
						zap.String("appID", appID))
					return nil
				}
				if app.IsAccepted() && (!sq.canRunApp(appID) || !ugm.GetUserManager().CanRunApp(sq.QueuePath, appID, app.user)) {
					continue
				}
				result := app.tryReservedAllocate(headRoom, iterator)
				if result != nil {
					log.Log(log.SchedQueue).Info("reservation found for allocation found on queue",
						zap.String("queueName", sq.QueuePath),
						zap.String("appID", appID),
						zap.Stringer("resultType", result.ResultType),
						zap.Stringer("allocation", result.Request),
						zap.String("appStatus", app.CurrentState()))
					// if the app is still in Accepted state we're allocating placeholders.
					// we want to count these apps as running
					if app.IsAccepted() {
						sq.setAllocatingAccepted(app.ApplicationID)
					}
					return result
				}
			}
		}
	} else {
		// process the child queues (filters out queues that have no pending requests)
		for _, child := range sq.sortQueues() {
			result := child.TryReservedAllocate(iterator)
			if result != nil {
				return result
			}
		}
	}
	return nil
}

// GetReservedApps returns a shallow copy of the reserved app list
// locked to prevent race conditions from event updates
func (sq *Queue) GetReservedApps() map[string]int {
	sq.RLock()
	defer sq.RUnlock()

	copied := make(map[string]int)
	maps.Copy(copied, sq.reservedApps)
	// increase the number of reservations for this app
	return copied
}

// Reserve increments the number of reservations for the application adding it to the map if needed.
// No checks this is only called when a reservation is processed using the app stored in the queue.
func (sq *Queue) Reserve(appID string) {
	sq.Lock()
	defer sq.Unlock()
	// increase the number of reservations for this app
	sq.reservedApps[appID]++
}

// UnReserve decrements the number of reservations for the application removing it to the map if all
// reservations are removed.
// No checks this is only called when a reservation is processed using the app stored in the queue.
func (sq *Queue) UnReserve(appID string, releases int) {
	sq.Lock()
	defer sq.Unlock()
	// make sure we cannot go below 0
	if num, ok := sq.reservedApps[appID]; ok {
		// decrease the number of reservations for this app and cleanup
		if num <= releases {
			delete(sq.reservedApps, appID)
		} else {
			sq.reservedApps[appID] -= releases
		}
	}
}

// getApplication return the Application based on the ID.
func (sq *Queue) GetApplication(appID string) *Application {
	sq.RLock()
	defer sq.RUnlock()
	return sq.applications[appID]
}

// GetQueueByAppID returns the queue that the application with the given appID belongs to
func (sq *Queue) GetQueueByAppID(appID string) *Queue {
	return sq.appQueueMapping.GetQueueByAppId(appID)
}

// getSortType return the queue sort type.
func (sq *Queue) getSortType() policies.SortPolicy {
	sq.RLock()
	defer sq.RUnlock()
	return sq.sortType
}

// SupportTaskGroup returns true if the queue supports task groups.
// FIFO policy is required to support this.
// NOTE: this call does not make sense for a parent queue, and always returns false
func (sq *Queue) SupportTaskGroup() bool {
	sq.RLock()
	defer sq.RUnlock()
	if !sq.isLeaf {
		return false
	}
	return sq.sortType == policies.FifoSortPolicy
}

// updateGuaranteedResourceMetrics updates guaranteed resource metrics.
// +checklocksread:sq.RWMutex
func (sq *Queue) updateGuaranteedResourceMetrics() {
	queueMetrics := metrics.GetQueueMetrics(sq.QueuePath)
	resourcesToUpdate := map[string]resources.Quantity{}
	if sq.guaranteedResource != nil {
		resourcesToUpdate = sq.guaranteedResource.Resources
	}
	queueMetrics.UpdateQueueResourceMetrics(metrics.QueueGuaranteed, resourcesToUpdate)
}

// updateMaxResourceMetrics updates max resource metrics.
// +checklocksread:sq.RWMutex
func (sq *Queue) updateMaxResourceMetrics() {
	queueMetrics := metrics.GetQueueMetrics(sq.QueuePath)
	resourcesToUpdate := map[string]resources.Quantity{}
	if sq.maxResource != nil {
		resourcesToUpdate = sq.maxResource.Resources
	}
	queueMetrics.UpdateQueueResourceMetrics(metrics.QueueMax, resourcesToUpdate)
}

// updateAllocatedResourceMetrics updates allocated resource metrics for all queue types.
// +checklocksread:sq.RWMutex
func (sq *Queue) updateAllocatedResourceMetrics() {
	for k, v := range sq.allocatedResource.Resources {
		metrics.GetQueueMetrics(sq.QueuePath).SetQueueAllocatedResourceMetrics(k, float64(v))
	}
}

// updatePendingResourceMetrics updates pending resource metrics for all queue types.
// +checklocksread:sq.RWMutex
func (sq *Queue) updatePendingResourceMetrics() {
	for k, v := range sq.pending.Resources {
		metrics.GetQueueMetrics(sq.QueuePath).SetQueuePendingResourceMetrics(k, float64(v))
	}
}

// updatePreemptingResourceMetrics updates preempting resource metrics for all queue types.
// +checklocksread:sq.RWMutex
func (sq *Queue) updatePreemptingResourceMetrics() {
	for k, v := range sq.preemptingResource.Resources {
		metrics.GetQueueMetrics(sq.QueuePath).SetQueuePreemptingResourceMetrics(k, float64(v))
	}
}

// +checklocksread:sq.RWMutex
func (sq *Queue) updateMaxRunningAppsMetrics() {
	metrics.GetQueueMetrics(sq.QueuePath).SetQueueMaxRunningAppsMetrics(sq.maxRunningApps)
}

func (sq *Queue) removeMetrics() {
	metrics.RemoveQueueMetrics(sq.QueuePath)
}

// String() takes the receiver lock, safe because no caller formats the object while holding it.
// +lockstringerignore
func (sq *Queue) String() string {
	sq.RLock()
	defer sq.RUnlock()
	return fmt.Sprintf("{QueuePath: %s, State: %s, StateTime: %x, MaxResource: %s}",
		sq.QueuePath, sq.stateMachine.Current(), sq.stateTime, sq.maxResource)
}

// incRunningApps increments the number of running applications for this queue (recursively).
// The count is not capped at the max: an app can start running without passing canRunApp, for example when
// its allocations are recovered after a restart. Capping would drop that app from the count and let the queue
// run more than the max from then on.
func (sq *Queue) incRunningApps(appID string) {
	if sq == nil {
		return
	}
	if sq.parent != nil {
		sq.parent.incRunningApps(appID)
	}
	sq.Lock()
	defer sq.Unlock()
	delete(sq.allocatingAcceptedApps, appID)
	sq.runningApps++
}

// decRunningApps decrements the number of running applications for this queue (recursively).
// Guarded against going negative.
func (sq *Queue) decRunningApps() {
	if sq == nil {
		return
	}
	if sq.parent != nil {
		sq.parent.decRunningApps()
	}
	sq.Lock()
	defer sq.Unlock()
	// sanity check
	if sq.runningApps > 0 {
		sq.runningApps--
	} else {
		log.Log(log.SchedQueue).Debug("queue running apps went negative",
			zap.String("queueName", sq.QueuePath))
	}
}

// setAllocatingAccepted tracks the application in accepted state that have placeholders allocated.
// These applications are considered "running" inside the queue for max running applications' enforcement.
// For this queue (recursively).
func (sq *Queue) setAllocatingAccepted(appID string) {
	if sq == nil {
		return
	}
	if sq.parent != nil {
		sq.parent.setAllocatingAccepted(appID)
	}
	sq.Lock()
	defer sq.Unlock()
	sq.allocatingAcceptedApps[appID] = true
}

// removeAllocatingAccepted stops tracking the application in accepted state that has placeholders allocated.
// Used when the application is removed before it reached the running state, the tracking is otherwise
// cleaned up by incRunningApps. For this queue (recursively).
func (sq *Queue) removeAllocatingAccepted(appID string) {
	if sq == nil {
		return
	}
	if sq.parent != nil {
		sq.parent.removeAllocatingAccepted(appID)
	}
	sq.Lock()
	defer sq.Unlock()
	delete(sq.allocatingAcceptedApps, appID)
}

func (sq *Queue) GetPreemptionPolicy() policies.PreemptionPolicy {
	sq.RLock()
	defer sq.RUnlock()
	return sq.preemptionPolicy
}

// FindEligiblePreemptionVictims is used to locate tasks which may be preempted for the given ask.
// queuePath is the fully-qualified path of the queue where ask resides
// ask is the ask we are attempting to preempt for
// return is a map of potential victims keyed by queue path
func (sq *Queue) FindEligiblePreemptionVictims(queuePath string, ask *Allocation) map[string]*QueuePreemptionSnapshot {
	results := make(map[string]*QueuePreemptionSnapshot)
	priorityMap := make(map[string]int64)

	// get the queue which acts as the fence boundary
	fence := sq.findPreemptionFenceRoot(priorityMap, int64(ask.priority), ask.GetAllocatedResource())
	if fence == nil {
		return nil
	}

	// now, starting from the fence, we travel downward (going depth-first) to find victims of equal or lower priority
	queuePriority, ok := priorityMap[fence.QueuePath]
	if !ok {
		// this shouldn't happen
		log.Log(log.SchedQueue).Error("BUG: No computed priority found for queue", zap.String("queue", fence.QueuePath))
		return nil
	}

	// create snapshot for ask or preemptor queue
	sq.createPreemptionSnapshot(results, queuePath)
	c := sq
	// set the ask queue for all queues in the ask queue hierarchy
	for c.parent != nil {
		results[c.QueuePath].AskQueue = results[queuePath]
		c = c.parent
	}

	// walk the subtree contained within the preemption fence and collect potential victims organized by nodeID
	fence.findEligiblePreemptionVictims(results, queuePath, ask, priorityMap, queuePriority, false)
	// prune snapshots that cannot contribute victims:
	// - leaf snapshots with no victims
	// - non-leaf snapshots not on ask path or any victim path
	prunePreemptionSnapshots(results, queuePath)

	return results
}

// createPreemptionSnapshot is used to create a snapshot of the current queue's resource usage and potential preemption victims
func (sq *Queue) createPreemptionSnapshot(cache map[string]*QueuePreemptionSnapshot, askQueuePath string) *QueuePreemptionSnapshot {
	if sq == nil {
		return nil
	}
	snapshot, ok := cache[sq.QueuePath]
	if ok {
		// already built
		return snapshot
	}

	parentSnapshot := sq.parent.createPreemptionSnapshot(cache, askQueuePath)
	sq.RLock()
	defer sq.RUnlock()
	snapshot = &QueuePreemptionSnapshot{
		Parent:             parentSnapshot,
		QueuePath:          sq.QueuePath,
		Leaf:               sq.isLeaf,
		AllocatedResource:  sq.allocatedResource.Clone(),
		PreemptingResource: sq.preemptingResource.Clone(),
		MaxResource:        sq.maxResource.Clone(),
		GuaranteedResource: sq.guaranteedResource.Clone(),
		PotentialVictims:   make([]*Allocation, 0),
		AskQueue:           cache[askQueuePath],
	}
	cache[sq.QueuePath] = snapshot
	return snapshot
}

func (sq *Queue) findEligiblePreemptionVictims(results map[string]*QueuePreemptionSnapshot, queuePath string, ask *Allocation, priorityMap map[string]int64, askPriority int64, fenced bool) {
	if sq == nil {
		return
	}
	if sq.GetQueuePath() == queuePath {
		return
	}
	if sq.IsLeafQueue() {
		// leaf queue, skip queue if preemption is disabled
		if sq.GetPreemptionPolicy() == policies.DisabledPreemptionPolicy {
			return
		}

		victims := sq.createPreemptionSnapshot(results, queuePath)

		// skip this queue if we are within guaranteed limits
		remaining := results[sq.QueuePath].GetRemainingGuaranteedResource()
		if remaining != nil && resources.StrictlyGreaterThanOrEquals(remaining, resources.Zero) {
			// this queue cannot contribute victims; remove the just-created leaf snapshot
			delete(results, sq.QueuePath)
			return
		}

		// walk allocations and select those that are equal or lower than current priority
		for _, app := range sq.GetCopyOfApps() {
			for _, alloc := range app.GetAllAllocations() {
				// at least any one of the ask resource type should match with potential victim
				if !ask.GetAllocatedResource().MatchAny(alloc.GetAllocatedResource()) {
					continue
				}

				// skip tasks which require a specific node
				if alloc.GetRequiredNode() != "" {
					continue
				}

				// skip placeholder tasks which are marked released
				if alloc.IsReleased() {
					continue
				}

				// skip allocs which have already been preempted
				if alloc.IsPreempted() {
					continue
				}

				// if we have encountered a fence then all tasks are eligible for preemption
				// otherwise the task is a candidate if its priority is less than or equal to the ask priority
				if fenced || int64(alloc.GetPriority()) <= askPriority {
					victims.PotentialVictims = append(victims.PotentialVictims, alloc)
				}
			}
		}

		// remove from potential victim list if there are no potential victims
		if len(victims.PotentialVictims) == 0 {
			delete(results, sq.QueuePath)
		}
	} else {
		// parent queue, walk child queues and evaluate
		for _, child := range sq.GetCopyOfChildren() {
			childFenced := false
			childPriority, ok := priorityMap[child.QueuePath]
			if !ok {
				// we are evaluating a distinct subtree from the one containing the ask, so check policy to compute relative priority
				policy, offset := child.GetPriorityPolicyAndOffset()
				if policy == policies.FencePriorityPolicy {
					// if the queue offset is greater than the ask priority, then none of the child subtasks may be preempted
					if int64(offset) > askPriority {
						continue
					}

					// all tasks in subtree can be preempted, so mark fenced as true
					childFenced = true
					childPriority = askPriority
				} else {
					// queue is not fenced, evaluate child by subtracting the offset from the ask when traversing downward
					childPriority = askPriority - int64(offset)
				}
			}

			// retrieve candidate tasks from child queue
			child.findEligiblePreemptionVictims(results, queuePath, ask, priorityMap, childPriority, fenced || childFenced)
		}
	}
}

func prunePreemptionSnapshots(results map[string]*QueuePreemptionSnapshot, askQueuePath string) {
	if len(results) == 0 {
		return
	}

	keep := make(map[string]struct{}, len(results))
	// Always keep ask queue path and its ancestor chain.
	if askSnapshot, ok := results[askQueuePath]; ok {
		for current := askSnapshot; current != nil; current = current.Parent {
			keep[current.QueuePath] = struct{}{}
		}
	}

	// Keep all leaf snapshots with victims and their ancestor chain.
	for _, snapshot := range results {
		if !snapshot.Leaf || len(snapshot.PotentialVictims) == 0 {
			continue
		}
		for current := snapshot; current != nil; current = current.Parent {
			keep[current.QueuePath] = struct{}{}
		}
	}

	// Remove all snapshots that are not on keep paths.
	for queuePath := range results {
		if _, ok := keep[queuePath]; !ok {
			delete(results, queuePath)
		}
	}
}

func (sq *Queue) findPreemptionFenceRoot(priorityMap map[string]int64, currentPriority int64, askResource *resources.Resource) *Queue {
	if sq == nil {
		return nil
	}
	policy, offset := sq.GetPriorityPolicyAndOffset()
	switch policy {
	case policies.FencePriorityPolicy:
		currentPriority = int64(offset)
	default:
		currentPriority += int64(offset)
	}
	priorityMap[sq.QueuePath] = currentPriority

	shouldFenceByMax := false
	maxResource := sq.GetMaxResource()
	if maxResource != nil && len(maxResource.Resources) > 0 {
		// YUNIKORN-3419: same as above
		projected := resources.Add(sq.allocatedResource, askResource) // +checklocksignore
		shouldFenceByMax = !maxResource.StrictlyGreaterThanOrEqualsOnlyExisting(projected)
	}
	// Return this queue as fence root if:
	// 1. FencePreemptionPolicy is set
	// 2. root queue
	// 3. projected allocations (current usage + ask) reached or exceeded any configured max resource
	if sq.parent == nil || sq.GetPreemptionPolicy() == policies.FencePreemptionPolicy || shouldFenceByMax {
		return sq
	}
	return sq.parent.findPreemptionFenceRoot(priorityMap, currentPriority, askResource)
}

// sortKey returns the values the queue sort compares, read under one lock so they do not change between comparisons.
// The fair max builds on the fair max of the parent and is read first, it locks the queue.
func (sq *Queue) sortKey(parentFairMax *resources.Resource) queueSortKey {
	fairMax := sq.internalGetFairMaxResource(parentFairMax)
	sq.RLock()
	defer sq.RUnlock()
	return queueSortKey{
		queue:          sq,
		fairMax:        fairMax,
		priority:       sq.getCurrentPriority(),
		allocated:      sq.allocatedResource.Clone(),
		guaranteed:     sq.guaranteedResource.Clone(),
		pending:        sq.pending.Clone(),
		lastAllocation: sq.lastAllocationTime,
	}
}

func (sq *Queue) GetCurrentPriority() int32 {
	sq.RLock()
	defer sq.RUnlock()
	return sq.getCurrentPriority()
}

// +checklocksread:sq.RWMutex
func (sq *Queue) getCurrentPriority() int32 {
	return priorityValueByPolicy(sq.priorityPolicy, sq.priorityOffset, sq.currentPriority)
}

func (sq *Queue) GetPriorityPolicyAndOffset() (policies.PriorityPolicy, int32) {
	sq.RLock()
	defer sq.RUnlock()
	return sq.priorityPolicy, sq.priorityOffset
}

func priorityValueByPolicy(policy policies.PriorityPolicy, offset int32, priority int32) int32 {
	// special case - if min, just use that
	if priority == configs.MinPriority {
		return priority
	}

	switch policy {
	case policies.FencePriorityPolicy:
		return offset
	default:
		// add offset to priority, checking for overflow/underflow
		result := int64(offset) + int64(priority)
		if result > int64(configs.MaxPriority) {
			return configs.MaxPriority
		}
		if result < int64(configs.MinPriority) {
			return configs.MinPriority
		}
		return int32(result) //nolint: gosec
	}
}

func (sq *Queue) UpdateApplicationPriority(applicationID string, priority int32) {
	if sq == nil || !sq.IsLeafQueue() {
		return
	}
	value := sq.updateApplicationPriorityInternal(applicationID, priority)
	sq.parent.UpdateQueuePriority(sq.Name, value)
}

func (sq *Queue) updateApplicationPriorityInternal(applicationID string, priority int32) int32 {
	sq.Lock()
	defer sq.Unlock()

	if _, ok := sq.applications[applicationID]; !ok {
		log.Log(log.SchedQueue).Debug("Unknown application", zap.String("applicationID", applicationID))
		return sq.currentPriority
	}

	sq.appPriorities[applicationID] = priority
	return sq.recalculatePriority()
}

func (sq *Queue) UpdateQueuePriority(queueName string, priority int32) {
	if sq == nil || sq.IsLeafQueue() {
		return
	}
	value := sq.updateQueuePriorityInternal(queueName, priority)
	sq.parent.UpdateQueuePriority(sq.Name, value)
}

func (sq *Queue) updateQueuePriorityInternal(queueName string, priority int32) int32 {
	sq.Lock()
	defer sq.Unlock()

	if _, ok := sq.children[queueName]; !ok {
		log.Log(log.SchedQueue).Debug("Unknown queue", zap.String("queueName", queueName))
		return sq.currentPriority
	}

	sq.childPriorities[queueName] = priority
	return sq.recalculatePriority()
}

// +checklocks:sq.RWMutex
func (sq *Queue) recalculatePriority() int32 {
	var items map[string]int32
	if sq.isLeaf {
		items = sq.appPriorities
	} else {
		items = sq.childPriorities
	}

	curr := configs.MinPriority
	for _, v := range items {
		curr = max(v, curr)
	}
	sq.currentPriority = curr
	return priorityValueByPolicy(sq.priorityPolicy, sq.priorityOffset, curr)
}

func (sq *Queue) GetMaxAppUnschedAskBackoff() uint64 {
	sq.RLock()
	defer sq.RUnlock()
	return sq.unschedAskBackoff
}

func (sq *Queue) GetBackoffDelay() time.Duration {
	sq.RLock()
	defer sq.RUnlock()
	return sq.askBackoffDelay
}

// GetReservationMaxTime returns the maximum time an ask in this queue can keep a node reserved.
func (sq *Queue) GetReservationMaxTime() time.Duration {
	sq.RLock()
	defer sq.RUnlock()
	return sq.reservationMaxTime
}
