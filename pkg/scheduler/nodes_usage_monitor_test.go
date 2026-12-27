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
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"gotest.tools/v3/assert"

	"github.com/apache/yunikorn-core/pkg/common/resources"
)

// getNodeUsageMetric returns the node count per usage range of the node usage metric of a resource type.
// Ranges with no nodes are left out.
func getNodeUsageMetric(t *testing.T, resourceName string) map[string]float64 {
	families, err := prometheus.DefaultGatherer.Gather()
	assert.NilError(t, err, "failed to gather metrics")
	usage := make(map[string]float64)
	for _, family := range families {
		if family.GetName() != "yunikorn_scheduler_"+resourceName+"_node_usage_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			if value := metric.GetGauge().GetValue(); value != 0 {
				usage[metric.GetLabel()[0].GetValue()] = value
			}
		}
	}
	return usage
}

func TestNodesUsageMonitorRemovedResource(t *testing.T) {
	// use a resource type no other test uses: metrics are global
	const resName = "usageremoved"
	partition, err := newBasePartition()
	assert.NilError(t, err, "partition create failed")
	cc := newClusterContext()
	cc.partitions[partition.Name] = partition
	monitor := newNodesResourceUsageMonitor(cc)

	res := resources.NewResourceFromMap(map[string]resources.Quantity{resName: 8})
	node := newNodeMaxResource(nodeID1, res)
	assert.NilError(t, partition.AddNode(node), "node add failed")
	node.AddAllocation(newAllocation(allocKey, appID1, nodeID1, res))
	monitor.runOnce()
	assert.DeepEqual(t, getNodeUsageMetric(t, resName), map[string]float64{"(90%,100%]": 1})

	// the last node with the resource type is removed: no nodes must be reported
	partition.removeNode(nodeID1)
	monitor.runOnce()
	assert.DeepEqual(t, getNodeUsageMetric(t, resName), map[string]float64{})

	// a node with the resource type is added again
	node = newNodeMaxResource(nodeID2, res)
	assert.NilError(t, partition.AddNode(node), "node add failed")
	monitor.runOnce()
	assert.DeepEqual(t, getNodeUsageMetric(t, resName), map[string]float64{"[0,10%]": 1})
}

func TestNodesUsageMonitorMultiplePartitions(t *testing.T) {
	// use a resource type no other test uses: metrics are global
	const resName = "usagepartitions"
	cc := newClusterContext()
	monitor := newNodesResourceUsageMonitor(cc)
	capacity := resources.NewResourceFromMap(map[string]resources.Quantity{resName: 10})
	for _, part := range []struct {
		name string
		used resources.Quantity
	}{{"part1", 1}, {"part2", 10}} {
		partition, err := newBasePartition()
		assert.NilError(t, err, "partition create failed")
		cc.partitions[part.name] = partition
		node := newNodeMaxResource(nodeID1, capacity)
		assert.NilError(t, partition.AddNode(node), "node add failed")
		used := resources.NewResourceFromMap(map[string]resources.Quantity{resName: part.used})
		node.AddAllocation(newAllocation(allocKey, appID1, nodeID1, used))
	}

	// the nodes of all partitions must be counted
	monitor.runOnce()
	assert.DeepEqual(t, getNodeUsageMetric(t, resName), map[string]float64{"[0,10%]": 1, "(90%,100%]": 1})

	// a partition is removed: only the nodes of the remaining partition are counted
	delete(cc.partitions, "part2")
	monitor.runOnce()
	assert.DeepEqual(t, getNodeUsageMetric(t, resName), map[string]float64{"[0,10%]": 1})
}
