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
	"fmt"
	"strings"

	"go.uber.org/zap"

	"github.com/apache/yunikorn-core/pkg/log"
)

type predicateCheckResult struct {
	allocationKey        string
	nodeID               string
	success              bool
	index                int
	victimAllocationKeys []string
	victims              []*Allocation
	predicateErrors      map[string]int32
}

func (pcr *predicateCheckResult) betterThan(other *predicateCheckResult, victimsByNode map[string][]*Allocation) bool {
	return pcr.getSolutionScore(victimsByNode) < other.getSolutionScore(victimsByNode)
}

// resolveVictims returns the allocations selected by the shim, preserving the order in victimList.
// When victimAllocationKeys is set, only matching keys are returned; otherwise it falls back to 0..index.
// The shim refers to the victim list it was sent, so victimList (and victimsByNode) must hold that list
// and not the sorted allocations of the node.
func (pcr *predicateCheckResult) resolveVictims(victimList []*Allocation) ([]*Allocation, bool) {
	if len(pcr.victimAllocationKeys) > 0 {
		remainingVictimKeys := make(map[string]struct{}, len(pcr.victimAllocationKeys))
		for _, key := range pcr.victimAllocationKeys {
			remainingVictimKeys[key] = struct{}{}
		}
		resolved := make([]*Allocation, 0, len(remainingVictimKeys))
		for _, victim := range victimList {
			key := victim.GetAllocationKey()
			if _, ok := remainingVictimKeys[key]; ok {
				resolved = append(resolved, victim)
				delete(remainingVictimKeys, key)
				if len(remainingVictimKeys) == 0 {
					break
				}
			}
		}
		if len(remainingVictimKeys) > 0 {
			return nil, false
		}
		return resolved, true
	}

	if pcr.index < 0 {
		return nil, true
	}
	if pcr.index >= len(victimList) {
		return nil, false
	}
	return victimList[:pcr.index+1], true
}

// getSolutionScore scores the victims returned by the shim. Using resolveVictims ensures reprieved
// pods are excluded when victimAllocationKeys is populated, while falling back to 0..index otherwise.
func (pcr *predicateCheckResult) getSolutionScore(victimsByNode map[string][]*Allocation) uint64 {
	if pcr == nil || !pcr.success {
		return scoreUnfit
	}
	victims, ok := victimsByNode[pcr.nodeID]
	if !ok {
		return scoreUnfit
	}

	resolved, valid := pcr.resolveVictims(victims)
	if !valid {
		return scoreUnfit
	}

	var score uint64 = 0
	for _, victim := range resolved {
		if victim.IsOriginator() {
			score |= scoreOriginator
		}
		if !victim.IsAllowPreemptSelf() {
			score |= scoreNoPreempt
		}
	}
	score += uint64(len(resolved)) // differentiates no preemption (0) from preempting 1+ containers

	return score
}

func (pcr *predicateCheckResult) isSatisfactory(victimsByNode map[string][]*Allocation) bool {
	return pcr.getSolutionScore(victimsByNode) < scoreFitMax
}

func (pcr *predicateCheckResult) populateVictims(victimsByNode map[string][]*Allocation) {
	if pcr == nil {
		return
	}
	pcr.victims = nil
	if !pcr.success {
		return
	}

	// abort if node was not found
	victimList, ok := victimsByNode[pcr.nodeID]
	if !ok {
		log.Log(log.SchedPreemption).Warn("BUG: Unable to find node in victim map", zap.String("nodeID", pcr.nodeID))
		pcr.success = false
		pcr.index = -1
		return
	}

	resolved, valid := pcr.resolveVictims(victimList)
	if !valid {
		log.Log(log.SchedPreemption).Warn("BUG: Got invalid victim selection for allocation list",
			zap.String("nodeID", pcr.nodeID),
			zap.Int("index", pcr.index),
			zap.Strings("victimAllocationKeys", pcr.victimAllocationKeys),
			zap.Int("length", len(victimList)))
		pcr.success = false
		pcr.index = -1
		return
	}

	pcr.victims = make([]*Allocation, 0, len(resolved))
	pcr.victims = append(pcr.victims, resolved...)
}

func (p *predicateCheckResult) String() string {
	if p.nodeID == "" {
		return ""
	}
	var result strings.Builder
	fmt.Fprintf(&result, "node: %s, ", p.nodeID)
	fmt.Fprintf(&result, "alloc: %s, ", p.allocationKey)
	fmt.Fprintf(&result, "success: %v, ", p.success)
	fmt.Fprintf(&result, "index: %d", p.index)
	if len(p.victims) > 0 {
		result.WriteString(", victims: [")
		for i, victim := range p.victims {
			if i > 0 {
				result.WriteString(", ")
			}
			result.WriteString(victim.String())
		}
		result.WriteString("]")
	}
	return result.String()
}
