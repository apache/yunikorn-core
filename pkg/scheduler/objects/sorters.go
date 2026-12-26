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
	"cmp"
	"slices"
	"sort"
	"time"

	"github.com/apache/yunikorn-core/pkg/common/resources"
	"github.com/apache/yunikorn-core/pkg/metrics"
	"github.com/apache/yunikorn-core/pkg/scheduler/policies"
)

// queueSortKey ties a queue to its sort inputs, all read by sortKey. The sort moves the queue and its
// own inputs as one element, an index into a second list does not follow a swap.
type queueSortKey struct {
	queue          *Queue
	fairMax        *resources.Resource
	allocated      *resources.Resource
	guaranteed     *resources.Resource
	pending        *resources.Resource
	priority       int32
	lastAllocation time.Time // read once for the input order in sortQueues
}

func sortQueue(queues []queueSortKey, sortType policies.SortPolicy, considerPriority bool) []*Queue {
	sortingStart := time.Now()
	if sortType == policies.FairSortPolicy {
		if considerPriority {
			sortQueuesByPriorityAndFairness(queues)
		} else {
			sortQueuesByFairnessAndPriority(queues)
		}
	} else {
		if considerPriority {
			sortQueuesByPriority(queues)
		}
	}
	metrics.GetSchedulerMetrics().ObserveQueueSortingLatency(sortingStart)
	sorted := make([]*Queue, 0, len(queues))
	for _, entry := range queues {
		sorted = append(sorted, entry.queue)
	}
	return sorted
}

func sortQueuesByPriority(queues []queueSortKey) {
	sort.SliceStable(queues, func(i, j int) bool {
		return queues[i].priority > queues[j].priority
	})
}

func sortQueuesByPriorityAndFairness(queues []queueSortKey) {
	sort.SliceStable(queues, func(i, j int) bool {
		l := queues[i]
		r := queues[j]
		if comp := cmp.Compare(r.priority, l.priority); comp != 0 {
			return comp < 0
		}
		if comp := resources.CompUsageRatioSeparately(l.allocated, l.guaranteed, l.fairMax,
			r.allocated, r.guaranteed, r.fairMax); comp != 0 {
			return comp < 0
		}
		return resources.StrictlyGreaterThan(resources.Sub(l.pending, r.pending), resources.Zero)
	})
}

func sortQueuesByFairnessAndPriority(queues []queueSortKey) {
	sort.SliceStable(queues, func(i, j int) bool {
		l := queues[i]
		r := queues[j]
		if comp := resources.CompUsageRatioSeparately(l.allocated, l.guaranteed, l.fairMax,
			r.allocated, r.guaranteed, r.fairMax); comp != 0 {
			return comp < 0
		}
		if comp := cmp.Compare(r.priority, l.priority); comp != 0 {
			return comp < 0
		}
		return resources.StrictlyGreaterThan(resources.Sub(l.pending, r.pending), resources.Zero)
	})
}

// appSortKey ties an application to the sort inputs read from it. The sort moves the app and its
// own inputs as one element, an index into a second list does not follow a swap.
type appSortKey struct {
	app    *Application
	shares []float64
	// a higher priority sorts first, so every compare on priority is reversed
	priority       int32
	submissionTime time.Time
}

// sortApplications sorts the keys with the policy and returns the applications in order. Each policy
// also compares submission time and ends on the application ID, so tied applications do not keep
// the random order of the set they came from.
func sortApplications(keys []appSortKey, sortType policies.SortPolicy, considerPriority bool) []*Application {
	switch {
	case sortType == policies.FairSortPolicy && considerPriority:
		sortApplicationsByPriorityAndFairness(keys)
	case sortType == policies.FairSortPolicy:
		sortApplicationsByFairnessAndPriority(keys)
	case sortType == policies.FifoSortPolicy && considerPriority:
		sortApplicationsByPriorityAndSubmissionTime(keys)
	case sortType == policies.FifoSortPolicy:
		sortApplicationsBySubmissionTimeAndPriority(keys)
	}
	sorted := make([]*Application, 0, len(keys))
	for _, key := range keys {
		sorted = append(sorted, key.app)
	}
	return sorted
}

func sortApplicationsByFairnessAndPriority(keys []appSortKey) {
	slices.SortFunc(keys, func(l, r appSortKey) int {
		if comp := resources.CompareShares(l.shares, r.shares); comp != 0 {
			return comp
		}
		if comp := cmp.Compare(r.priority, l.priority); comp != 0 {
			return comp
		}
		if comp := l.submissionTime.Compare(r.submissionTime); comp != 0 {
			return comp
		}
		return cmp.Compare(l.app.ApplicationID, r.app.ApplicationID)
	})
}

func sortApplicationsByPriorityAndFairness(keys []appSortKey) {
	slices.SortFunc(keys, func(l, r appSortKey) int {
		if comp := cmp.Compare(r.priority, l.priority); comp != 0 {
			return comp
		}
		if comp := resources.CompareShares(l.shares, r.shares); comp != 0 {
			return comp
		}
		if comp := l.submissionTime.Compare(r.submissionTime); comp != 0 {
			return comp
		}
		return cmp.Compare(l.app.ApplicationID, r.app.ApplicationID)
	})
}

func sortApplicationsBySubmissionTimeAndPriority(keys []appSortKey) {
	slices.SortFunc(keys, func(l, r appSortKey) int {
		if comp := l.submissionTime.Compare(r.submissionTime); comp != 0 {
			return comp
		}
		if comp := cmp.Compare(r.priority, l.priority); comp != 0 {
			return comp
		}
		return cmp.Compare(l.app.ApplicationID, r.app.ApplicationID)
	})
}

func sortApplicationsByPriorityAndSubmissionTime(keys []appSortKey) {
	slices.SortFunc(keys, func(l, r appSortKey) int {
		if comp := cmp.Compare(r.priority, l.priority); comp != 0 {
			return comp
		}
		if comp := l.submissionTime.Compare(r.submissionTime); comp != 0 {
			return comp
		}
		return cmp.Compare(l.app.ApplicationID, r.app.ApplicationID)
	})
}
