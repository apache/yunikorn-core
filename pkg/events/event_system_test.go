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

package events

import (
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gotest.tools/v3/assert"

	"github.com/apache/yunikorn-core/pkg/common"
	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/metrics"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

// StartService() and Stop() must not cause panic
func TestSimpleStartAndStop(t *testing.T) {
	Init()
	eventSystem := GetEventSystem()
	// adding event to stopped eventSystem does not cause panic
	eventSystem.AddEvent(nil)
	time.Sleep(10 * time.Millisecond) // tiny sleep to yield
	before := runtime.NumGoroutine()
	eventSystem.StartService()
	defer eventSystem.Stop()
	after := runtime.NumGoroutine()
	assert.Equal(t, before+2, after, "expected 2 new go routines: handler and publisher")
	// add an event
	eventSystem.AddEvent(nil)
	eventSystem.Stop()
	time.Sleep(10 * time.Millisecond) // tiny sleep to yield
	after = runtime.NumGoroutine()
	assert.Equal(t, before, after, "expected all go routines to exit")
	// adding event to stopped eventSystem does not cause panic
	eventSystem.AddEvent(nil)
}

// if an EventRecord is added to the EventSystem, the same record
// should be retrieved from the EventStore
func TestSingleEventStoredCorrectly(t *testing.T) {
	Init()
	eventSystem, ok := GetEventSystem().(*EventSystemImpl)
	assert.Assert(t, ok, "expected an EventSystemImpl")
	// don't run publisher, because it can collect the event while we're waiting
	eventSystem.StartServiceWithPublisher(false)
	defer eventSystem.Stop()

	event := si.EventRecord{
		Type:        si.EventRecord_REQUEST,
		ObjectID:    "alloc1",
		ReferenceID: "app1",
		Message:     "message",
	}
	eventSystem.AddEvent(&event)

	// wait for events to be processed
	err := common.WaitForCondition(time.Millisecond, time.Second, func() bool {
		return eventSystem.Store.CountStoredEvents() == 1
	})
	assert.NilError(t, err, "the event should have been processed")

	records := eventSystem.Store.CollectEvents()
	if records == nil {
		t.Fatal("collecting eventChannel should return something")
	}
	assert.Equal(t, len(records), 1)
	record := records[0]
	assert.Equal(t, record.Type, si.EventRecord_REQUEST)
	assert.Equal(t, record.ObjectID, "alloc1")
	assert.Equal(t, record.ReferenceID, "app1")
	assert.Equal(t, record.Message, "message")
}

func TestGetEvents(t *testing.T) {
	Init()
	eventSystem, ok := GetEventSystem().(*EventSystemImpl)
	assert.Assert(t, ok, "expected an EventSystemImpl")
	eventSystem.StartServiceWithPublisher(false)
	defer eventSystem.Stop()

	for i := range 10 {
		event := &si.EventRecord{
			Type:        si.EventRecord_REQUEST,
			ObjectID:    "alloc1",
			ReferenceID: "app1",
			Message:     strconv.Itoa(i),
		}
		eventSystem.AddEvent(event)
	}
	err := common.WaitForCondition(time.Millisecond, time.Second, func() bool {
		return eventSystem.Store.CountStoredEvents() == 10
	})
	assert.NilError(t, err, "the events should have been processed")

	records, lowest, highest := eventSystem.GetEventsFromID(3, 3)
	assert.Equal(t, uint64(0), lowest)
	assert.Equal(t, uint64(9), highest)
	assert.Equal(t, 3, len(records))
	assert.Equal(t, "3", records[0].Message)
	assert.Equal(t, "4", records[1].Message)
	assert.Equal(t, "5", records[2].Message)
}

func TestConfigUpdate(t *testing.T) {
	configs.SetConfigMap(map[string]string{})

	Init()
	eventSystem, ok := GetEventSystem().(*EventSystemImpl)
	assert.Assert(t, ok, "expected an EventSystemImpl")
	eventSystem.StartService()
	// the callback restarts asynchronously on a tracking change: wait for the new publisher before Stop()
	publisher := func() *eventPublisher {
		eventSystem.RLock()
		defer eventSystem.RUnlock()
		return eventSystem.publisher
	}
	waitRestart := func(old *eventPublisher) error {
		return common.WaitForCondition(10*time.Millisecond, 5*time.Second, func() bool {
			p := publisher()
			return p != nil && p != old
		})
	}
	defer func() {
		old := publisher()
		configs.SetConfigMap(map[string]string{})
		assert.Check(t, waitRestart(old) == nil, "event system did not restart")
		eventSystem.Stop()
	}()
	initial := publisher()

	assert.Assert(t, eventSystem.IsEventTrackingEnabled())
	assert.Equal(t, eventSystem.getRingBufferCapacity(), uint64(configs.DefaultEventRingBufferCapacity))
	assert.Equal(t, eventSystem.getRequestCapacity(), uint64(configs.DefaultEventRequestCapacity))
	assert.Equal(t, eventSystem.eventBuffer.capacity, uint64(configs.DefaultEventRingBufferCapacity))

	// update config and wait for refresh
	var newRingBufferCapacity uint64 = 123
	newRequestCapacity := uint64(555)

	configs.SetConfigMap(
		map[string]string{configs.CMEventTrackingEnabled: "false",
			configs.CMEventRingBufferCapacity: strconv.FormatUint(newRingBufferCapacity, 10),
			configs.CMEventRequestCapacity:    strconv.FormatUint(newRequestCapacity, 10),
		})
	err := common.WaitForCondition(10*time.Millisecond,
		5*time.Second,
		func() bool {
			return !eventSystem.IsEventTrackingEnabled()
		},
	)
	assert.NilError(t, err, "timed out waiting for config refresh")
	assert.NilError(t, waitRestart(initial), "event system did not restart")

	assert.Equal(t, eventSystem.getRingBufferCapacity(), newRingBufferCapacity)
	assert.Equal(t, eventSystem.getRequestCapacity(), newRequestCapacity)
	assert.Equal(t, eventSystem.eventBuffer.capacity, newRingBufferCapacity)
}

func TestEventStreaming(t *testing.T) {
	Init()
	eventSystem := GetEventSystem()
	eventSystem.StartService()
	defer eventSystem.Stop()

	stream := eventSystem.CreateEventStream("test", 10)
	defer eventSystem.RemoveStream(stream)
	streams := eventSystem.GetEventStreams()

	assert.Equal(t, 1, len(streams))
	assert.Equal(t, "test", streams[0].Name)
}

func TestRequestCapacity(t *testing.T) {
	assert.Equal(t, uint64(math.MaxUint32), uint64(configs.MaxEventCapacity))
	config := map[string]string{
		configs.CMEventRequestCapacity: "123",
	}
	configs.SetConfigMap(config)

	capacity := getRequestCapacity()
	assert.Equal(t, uint64(123), capacity)

	config = map[string]string{
		configs.CMEventRequestCapacity: "0",
	}
	configs.SetConfigMap(config)
	capacity = getRequestCapacity()
	assert.Equal(t, uint64(configs.DefaultEventRequestCapacity), capacity)

	config = map[string]string{
		configs.CMEventRequestCapacity: "xyz",
	}
	configs.SetConfigMap(config)
	capacity = getRequestCapacity()
	assert.Equal(t, uint64(configs.DefaultEventRequestCapacity), capacity)

	for _, value := range []string{"4294967295", "4294967296", "18446744073709551615"} {
		configs.SetConfigMap(map[string]string{configs.CMEventRequestCapacity: value})
		assert.Equal(t, uint64(configs.MaxEventCapacity), getRequestCapacity(), value)
	}

	// reset to empty
	configs.SetConfigMap(map[string]string{})
}

func TestRingBufferCapacity(t *testing.T) {
	config := map[string]string{
		configs.CMEventRingBufferCapacity: "123",
	}
	configs.SetConfigMap(config)

	capacity := getRingBufferCapacity()
	assert.Equal(t, uint64(123), capacity)

	config = map[string]string{
		configs.CMEventRingBufferCapacity: "0",
	}
	configs.SetConfigMap(config)
	capacity = getRingBufferCapacity()
	assert.Equal(t, uint64(configs.DefaultEventRingBufferCapacity), capacity)

	config = map[string]string{
		configs.CMEventRingBufferCapacity: "xyz",
	}
	configs.SetConfigMap(config)
	capacity = getRingBufferCapacity()
	assert.Equal(t, uint64(configs.DefaultEventRingBufferCapacity), capacity)

	for _, value := range []string{"4294967295", "4294967296", "18446744073709551615"} {
		configs.SetConfigMap(map[string]string{configs.CMEventRingBufferCapacity: value})
		assert.Equal(t, uint64(configs.MaxEventCapacity), getRingBufferCapacity(), value)
	}

	// reset to empty
	configs.SetConfigMap(map[string]string{})
}

func TestTruncateEventMessage(t *testing.T) {
	testCases := []struct {
		name     string
		message  string
		expected string
	}{
		{
			name:     "message length less than 1024 characters",
			message:  getTestString(10),
			expected: getTestString(10),
		},
		{
			name:     "message length exactly 1024 characters",
			message:  getTestString(1024),
			expected: getTestString(1024),
		},
		{
			name:     "message length greater than 1024 characters",
			message:  getTestString(1100),
			expected: getTestString(1024-3) + "...",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			truncated := truncateEventMessage(testCase.message)
			assert.Equal(t, testCase.expected, truncated)
		})
	}
}

func getTestString(stringLength int) string {
	return strings.Repeat("x", stringLength)
}

// TestAddEventConcurrentStop verifies AddEvent and Stop can run concurrently without data races.
func TestAddEventConcurrentStop(t *testing.T) {
	Init()
	eventSystem, ok := GetEventSystem().(*EventSystemImpl)
	assert.Assert(t, ok, "expected an EventSystemImpl")
	eventSystem.StartServiceWithPublisher(false)
	defer eventSystem.Stop()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := range 10000 {
			eventSystem.AddEvent(&si.EventRecord{
				Type:    si.EventRecord_REQUEST,
				Message: strconv.Itoa(i),
			})
		}
	}()

	go func() {
		defer wg.Done()
		time.Sleep(time.Millisecond)
		eventSystem.Stop()
	}()

	wg.Wait()
}

// TestAddEventConcurrentStop verifies AddEvent and Stop can run concurrently without data races.
func TestAddEventAfterRestart(t *testing.T) {
	Init()
	eventSystem, ok := GetEventSystem().(*EventSystemImpl)
	assert.Assert(t, ok, "expected an EventSystemImpl")
	metrics.GetEventMetrics().Reset()
	eventSystem.StartServiceWithPublisher(false)
	defer eventSystem.Stop()

	var wg sync.WaitGroup
	wg.Add(2)

	eventCount := 10000
	go func() {
		defer wg.Done()
		for i := range eventCount {
			eventSystem.AddEvent(&si.EventRecord{
				Type:    si.EventRecord_REQUEST,
				Message: strconv.Itoa(i),
			})
		}
	}()

	go func() {
		defer wg.Done()
		time.Sleep(time.Millisecond)
		eventSystem.restart()
	}()

	wg.Wait()
	counted := metrics.GetEventMetrics().GetEventsDropped()
	assert.Equal(t, counted, 0, "should not have dropped an event")
	counted = metrics.GetEventMetrics().GetEventsCreated()
	assert.Equal(t, counted, eventCount, "number of created events incorrect")
	counted = metrics.GetEventMetrics().GetEventsChanneled()
	notCounted := metrics.GetEventMetrics().GetEventsNotChanneled()
	assert.Equal(t, counted+notCounted, eventCount, "total number of (not)channeled events incorrect")
}
