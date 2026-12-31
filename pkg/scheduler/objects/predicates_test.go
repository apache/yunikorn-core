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

	"github.com/apache/yunikorn-core/pkg/mock"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

func TestSolutionScoring(t *testing.T) {
	singleAlloc := scoreMap(nodeID1, []bool{false}, []bool{true})
	singleOriginator := scoreMap(nodeID1, []bool{true}, []bool{true})
	singleNoPreempt := scoreMap(nodeID1, []bool{false}, []bool{false})
	dual := scoreMap(nodeID1, []bool{true, false}, []bool{true, false})

	var none *predicateCheckResult = nil
	assert.Equal(t, scoreUnfit, none.getSolutionScore(singleAlloc), "wrong score for nil")

	missing := &predicateCheckResult{nodeID: "missing", success: true, index: 0}
	assert.Equal(t, scoreUnfit, missing.getSolutionScore(singleAlloc), "wrong score for missing")

	failure := &predicateCheckResult{nodeID: nodeID1, success: false, index: -1}
	assert.Equal(t, scoreUnfit, failure.getSolutionScore(singleAlloc), "wrong score for failure")

	overrun := &predicateCheckResult{nodeID: nodeID1, success: true, index: 1}
	assert.Equal(t, scoreUnfit, overrun.getSolutionScore(singleAlloc), "wrong score for overrun")

	noOp := &predicateCheckResult{nodeID: nodeID1, success: true, index: -1}
	assert.Equal(t, uint64(0), noOp.getSolutionScore(singleAlloc), "wrong score for noop")

	ideal := &predicateCheckResult{nodeID: nodeID1, success: true, index: 0}
	assert.Equal(t, uint64(1), ideal.getSolutionScore(singleAlloc), "wrong score for ideal")

	originator := &predicateCheckResult{nodeID: nodeID1, success: true, index: 0}
	assert.Equal(t, scoreOriginator+1, originator.getSolutionScore(singleOriginator), "wrong score for originator")

	noPreempt := &predicateCheckResult{nodeID: nodeID1, success: true, index: 0}
	assert.Equal(t, scoreNoPreempt+1, noPreempt.getSolutionScore(singleNoPreempt), "wrong score for no-preempt")

	both := &predicateCheckResult{nodeID: nodeID1, success: true, index: 1}
	assert.Equal(t, scoreOriginator+scoreNoPreempt+2, both.getSolutionScore(dual), "wrong score for both")

	assert.Check(t, noOp.betterThan(none, singleAlloc), "noop should be better than nil")
	assert.Check(t, noOp.betterThan(ideal, singleAlloc), "noop should be better than ideal")
	assert.Check(t, noPreempt.getSolutionScore(singleNoPreempt) < originator.getSolutionScore(singleOriginator), "no-preempt should be better than originator")
}

func TestPredicateCheckResult_String(t *testing.T) {
	tests := []struct {
		name   string
		result *predicateCheckResult
		want   string
	}{
		{
			name: "empty nodeID",
			result: &predicateCheckResult{
				nodeID: "",
			},
			want: "",
		},
		{
			name: "basic result without victims",
			result: &predicateCheckResult{
				nodeID:        "node-1",
				allocationKey: "alloc-1",
				success:       true,
				index:         0,
			},
			want: "node: node-1, alloc: alloc-1, success: true, index: 0",
		},
		{
			name: "result with single victim",
			result: &predicateCheckResult{
				nodeID:        "node-1",
				allocationKey: "alloc-1",
				success:       true,
				index:         1,
				victims: []*Allocation{
					newAllocationAll("alloc-key-1", "app-1", "node-1", "", nil, false, 0),
				},
			},
			want: "node: node-1, alloc: alloc-1, success: true, index: 1, victims: [allocationKey alloc-key-1, applicationID app-1, Resource map[], Allocated true]",
		},
		{
			name: "result with multiple victims",
			result: &predicateCheckResult{
				nodeID:        "node-1",
				allocationKey: "alloc-1",
				success:       true,
				index:         2,
				victims: []*Allocation{
					newAllocationAll("alloc-key-1", "app-1", "node-1", "", nil, false, 0),
					newAllocationAll("alloc-key-2", "app-2", "node-2", "", nil, false, 0),
				},
			},
			want: "node: node-1, alloc: alloc-1, success: true, index: 2, victims: [allocationKey alloc-key-1, applicationID app-1, Resource map[], Allocated true, allocationKey alloc-key-2, applicationID app-2, Resource map[], Allocated true]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.result.String()
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestPredicateCheckResult_PopulateVictims(t *testing.T) {
	tests := []struct {
		name          string
		pcr           *predicateCheckResult
		victimsByNode map[string][]*Allocation
		wantVictims   []*Allocation
		wantSuccess   bool
		wantIndex     int
	}{
		{
			name: "nil predicateCheckResult",
			pcr:  nil,
			victimsByNode: map[string][]*Allocation{
				"node-1": {newAllocation("app-1", "node-1", nil)},
			},
			wantVictims: nil,
			wantSuccess: false,
			wantIndex:   0,
		},
		{
			name: "unsuccessful result",
			pcr: &predicateCheckResult{
				nodeID:  "node-1",
				success: false,
				index:   1,
			},
			victimsByNode: map[string][]*Allocation{
				"node-1": {newAllocation("app-1", "node-1", nil)},
			},
			wantVictims: nil,
			wantSuccess: false,
			wantIndex:   1,
		},
		{
			name: "node not found",
			pcr: &predicateCheckResult{
				nodeID:  "node-missing",
				success: true,
				index:   0,
			},
			victimsByNode: map[string][]*Allocation{
				"node-1": {newAllocation("app-1", "node-1", nil)},
			},
			wantVictims: nil,
			wantSuccess: false,
			wantIndex:   -1,
		},
		{
			name: "index too large",
			pcr: &predicateCheckResult{
				nodeID:  "node-1",
				success: true,
				index:   2,
			},
			victimsByNode: map[string][]*Allocation{
				"node-1": {newAllocation("app-1", "node-1", nil)},
			},
			wantVictims: nil,
			wantSuccess: false,
			wantIndex:   -1,
		},
		{
			name: "successful population single victim",
			pcr: &predicateCheckResult{
				nodeID:  "node-1",
				success: true,
				index:   0,
			},
			victimsByNode: map[string][]*Allocation{
				"node-1": {newAllocation("app-1", "node-1", nil)},
			},
			wantVictims: []*Allocation{newAllocation("app-1", "node-1", nil)},
			wantSuccess: true,
			wantIndex:   0,
		},
		{
			name: "successful population multiple victims",
			pcr: &predicateCheckResult{
				nodeID:  "node-1",
				success: true,
				index:   1,
			},
			victimsByNode: map[string][]*Allocation{
				"node-1": {
					newAllocation("app-1", "node-1", nil),
					newAllocation("app-2", "node-1", nil),
				},
			},
			wantVictims: []*Allocation{
				newAllocation("app-1", "node-1", nil),
				newAllocation("app-2", "node-1", nil),
			},
			wantSuccess: true,
			wantIndex:   1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.pcr.populateVictims(tt.victimsByNode)

			if tt.pcr != nil {
				assert.Equal(t, tt.wantSuccess, tt.pcr.success, "success mismatch")
				assert.Equal(t, tt.wantIndex, tt.pcr.index, "index mismatch")
				if tt.wantVictims == nil {
					assert.Assert(t, len(tt.pcr.victims) == 0, "expected no victims")
				} else {
					assert.Equal(t, len(tt.wantVictims), len(tt.pcr.victims), "victims length mismatch")
				}
			}
		})
	}
}

func TestSolutionScoring_VictimAllocationKeys(t *testing.T) {
	alloc0 := newAllocationAll("alloc-0", appID1, nodeID1, "", nil, false, 0) // originator
	alloc0.originator = true
	alloc0.allowPreemptSelf = true
	alloc1 := newAllocationAll("alloc-1", appID1, nodeID1, "", nil, false, 0) // regular
	alloc1.allowPreemptSelf = true
	alloc2 := newAllocationAll("alloc-2", appID1, nodeID1, "", nil, false, 0) // opted-out
	alloc2.allowPreemptSelf = false
	alloc3 := newAllocationAll("alloc-3", appID1, nodeID1, "", nil, false, 0) // regular
	alloc3.allowPreemptSelf = true
	victimsByNode := map[string][]*Allocation{
		nodeID1: {alloc0, alloc1, alloc2, alloc3},
	}

	tests := []struct {
		name string
		pcr  *predicateCheckResult
		want uint64
	}{
		{
			name: "reprieves originator and opted-out pods leaving single regular victim",
			pcr: &predicateCheckResult{
				nodeID:               nodeID1,
				success:              true,
				index:                3,
				victimAllocationKeys: []string{"alloc-3"},
			},
			want: 1,
		},
		{
			name: "non-contiguous subset includes opted-out penalty only for selected victim",
			pcr: &predicateCheckResult{
				nodeID:               nodeID1,
				success:              true,
				index:                3,
				victimAllocationKeys: []string{"alloc-1", "alloc-2"},
			},
			want: scoreNoPreempt + 2,
		},
		{
			name: "unknown key returns scoreUnfit",
			pcr: &predicateCheckResult{
				nodeID:               nodeID1,
				success:              true,
				index:                3,
				victimAllocationKeys: []string{"alloc-3", "alloc-missing"},
			},
			want: scoreUnfit,
		},
		{
			name: "empty keys falls back to index range",
			pcr: &predicateCheckResult{
				nodeID:  nodeID1,
				success: true,
				index:   2,
			},
			want: scoreOriginator + scoreNoPreempt + 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.pcr.getSolutionScore(victimsByNode))
		})
	}
}

func TestPredicateCheckResult_PopulateVictims_VictimAllocationKeys(t *testing.T) {
	alloc0 := newAllocationAll("alloc-0", appID1, nodeID1, "", nil, false, 0)
	alloc1 := newAllocationAll("alloc-1", appID1, nodeID1, "", nil, false, 0)
	alloc2 := newAllocationAll("alloc-2", appID1, nodeID1, "", nil, false, 0)
	alloc3 := newAllocationAll("alloc-3", appID1, nodeID1, "", nil, false, 0)
	victimsByNode := map[string][]*Allocation{
		nodeID1: {alloc0, alloc1, alloc2, alloc3},
	}

	tests := []struct {
		name        string
		pcr         *predicateCheckResult
		wantKeys    []string
		wantSuccess bool
		wantIndex   int
	}{
		{
			name: "non-contiguous subset preserves original order regardless of input key order",
			pcr: &predicateCheckResult{
				nodeID:               nodeID1,
				success:              true,
				index:                3,
				victimAllocationKeys: []string{"alloc-3", "alloc-1"},
			},
			wantKeys:    []string{"alloc-1", "alloc-3"},
			wantSuccess: true,
			wantIndex:   3,
		},
		{
			name: "unknown key marks result unsuccessful",
			pcr: &predicateCheckResult{
				nodeID:               nodeID1,
				success:              true,
				index:                3,
				victimAllocationKeys: []string{"alloc-1", "alloc-missing"},
			},
			wantKeys:    []string{},
			wantSuccess: false,
			wantIndex:   -1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.pcr.populateVictims(victimsByNode)
			assert.Equal(t, tt.wantSuccess, tt.pcr.success)
			assert.Equal(t, tt.wantIndex, tt.pcr.index)
			gotKeys := make([]string, 0, len(tt.pcr.victims))
			for _, v := range tt.pcr.victims {
				gotKeys = append(gotKeys, v.GetAllocationKey())
			}
			assert.DeepEqual(t, tt.wantKeys, gotKeys)
		})
	}
}

type staticPreemptionPlugin struct {
	mock.ResourceManagerCallback
	response *si.PreemptionPredicatesResponse
}

func (p *staticPreemptionPlugin) PreemptionPredicates(_ *si.PreemptionPredicatesArgs) *si.PreemptionPredicatesResponse {
	return p.response
}

func TestRunPredicateChecks_StoresVictimAllocationKeys(t *testing.T) {
	plugin := &staticPreemptionPlugin{
		response: &si.PreemptionPredicatesResponse{
			Success:              true,
			Index:                3,
			VictimAllocationKeys: []string{"alloc-1", "alloc-3"},
		},
	}
	args := &si.PreemptionPredicatesArgs{
		AllocationKey:         "ask-1",
		NodeID:                nodeID1,
		PreemptAllocationKeys: []string{"alloc-0", "alloc-1", "alloc-2", "alloc-3"},
		StartIndex:            0,
	}
	result := runPredicateChecks(plugin, args)
	assert.Assert(t, result.success)
	assert.Equal(t, 3, result.index)
	assert.DeepEqual(t, []string{"alloc-1", "alloc-3"}, result.victimAllocationKeys)
}

func scoreMap(nodeID string, orig, self []bool) map[string][]*Allocation {
	alloc := make([]*Allocation, 0)
	for i := range orig {
		alloc = append(alloc, allocForScore(orig[i], self[i]))
	}
	return map[string][]*Allocation{nodeID: alloc}
}

func allocForScore(originator bool, allowPreemptSelf bool) *Allocation {
	return NewAllocationFromSI(&si.Allocation{
		AllocationKey:    "alloc1",
		ApplicationID:    appID1,
		Originator:       originator,
		NodeID:           nodeID1,
		PreemptionPolicy: &si.PreemptionPolicy{AllowPreemptSelf: allowPreemptSelf},
	})
}
