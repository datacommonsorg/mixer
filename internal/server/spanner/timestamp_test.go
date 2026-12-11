// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package spanner

import (
	"context"
	"fmt"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	pb "github.com/datacommonsorg/mixer/internal/proto"
)

type MockTicker struct {
	channel chan time.Time
}

func NewMockTicker() *MockTicker {
	return &MockTicker{
		channel: make(chan time.Time, 1),
	}
}

func (mt *MockTicker) C() <-chan time.Time {
	return mt.channel
}

func (mt *MockTicker) Stop() {
	// No-op for mock
}

func (mt *MockTicker) Tick() {
	select {
	case mt.channel <- time.Now():
	default:
		// Prevent blocking if the goroutine isn't listening
	}
}

func TestSpannerStalenessTimestamp(t *testing.T) {
	want := time.Date(2026, time.July, 29, 10, 21, 34, 123456000, time.UTC)
	sc := &spannerDatabaseClient{}

	if got, err := sc.SpannerStalenessTimestamp(); err == nil || !got.IsZero() {
		t.Fatalf("SpannerStalenessTimestamp() = (%v, %v), want (zero, error)", got, err)
	}

	sc.timestamp.Store(want.UnixNano())
	if got, err := sc.SpannerStalenessTimestamp(); err != nil || !got.Equal(want) {
		t.Fatalf("SpannerStalenessTimestamp() = (%v, %v), want (%v, nil)", got, err, want)
	}
}

func TestTimestampUpdated(t *testing.T) {
	var updateCount int
	mockTicker := NewMockTicker()
	startTime := time.Date(2025, time.January, 1, 10, 0, 0, 0, time.UTC)
	updateDone := make(chan bool, 1)

	sc := &spannerDatabaseClient{
		ticker: mockTicker,
		stopCh: make(chan struct{}),
	}
	// Store intial timestamp.
	sc.timestamp.Store(startTime.UnixNano())

	// Mock successful update.
	sc.updateTimestamp = func(context.Context) error {
		updateCount++
		nextTimestamp := startTime.Add(1 * time.Hour).UnixNano()
		sc.timestamp.Store(nextTimestamp)
		updateDone <- true
		return nil
	}

	sc.Start()
	mockTicker.Tick()

	<-updateDone
	sc.Close()

	if updateCount != 1 {
		t.Fatalf("Expected updateTimestamp to be called 1 time, got %d", updateCount)
	}
	timestamp, err := sc.SpannerStalenessTimestamp()
	if err != nil {
		t.Fatalf("Error getting staleness timestamp")
	}

	// Expect timestamp to be updated.
	expectedTimestamp := startTime.Add(1 * time.Hour)
	if timestamp != expectedTimestamp {
		t.Fatalf("Expected timestamp to be %v, but got %v", expectedTimestamp, timestamp)
	}
}

func TestTimestampUpdateFailure(t *testing.T) {
	var count int
	mockTicker := NewMockTicker()
	startTime := time.Date(2025, time.January, 1, 10, 0, 0, 0, time.UTC)
	updateDone := make(chan bool, 1)

	sc := &spannerDatabaseClient{
		ticker: mockTicker,
		stopCh: make(chan struct{}),
	}
	// Store initial timestamp
	sc.timestamp.Store(startTime.UnixNano())

	// Mock failed update.
	sc.updateTimestamp = func(context.Context) error {
		count++
		updateDone <- true
		return fmt.Errorf("test spanner failure")
	}

	sc.Start()
	mockTicker.Tick()

	<-updateDone
	sc.Close()

	if count != 1 {
		t.Fatalf("Expected updateTimestamp to be called 1 time, got %d", count)
	}
	timestamp, err := sc.SpannerStalenessTimestamp()
	if err != nil {
		t.Fatalf("Error getting staleness timestamp")
	}

	// Expect timestamp to not have been updated.
	expectedTimestamp := startTime
	if timestamp != expectedTimestamp {
		t.Fatalf("Expected timestamp to be %v, but got %v", expectedTimestamp, timestamp)
	}
}

// Test: Timestamp reset on null or completed run.
// Situation: The client previously held an active ingestion timestamp when the database transitioned to returning null on run completion.
// Expectation: The helper zeros out the timestamp in production code so SpannerStalenessTimestamp returns an error to trigger exact staleness reads.
func TestTimestampResetOnNull(t *testing.T) {
	mockTicker := NewMockTicker()
	startTime := time.Date(2025, time.January, 1, 10, 0, 0, 0, time.UTC)
	updateDone := make(chan bool, 1)

	sc := &spannerDatabaseClient{
		ticker:  mockTicker,
		stopCh:  make(chan struct{}),
		tracker: newStalenessTracker(noChangeLogThreshold, failureLogThreshold),
	}
	sc.timestamp.Store(startTime.UnixNano())

	// Delegate directly to production logic via processStalenessTimestamp without mocking internal mutations.
	sc.updateTimestamp = func(ctx context.Context) error {
		err := sc.processStalenessTimestamp(ctx, spanner.NullTime{Valid: false})
		updateDone <- true
		return err
	}

	sc.Start()
	mockTicker.Tick()

	<-updateDone
	sc.Close()

	if val := sc.timestamp.Load(); val != 0 {
		t.Fatalf("Expected sc.timestamp to be reset to 0, but got %d", val)
	}

	// Expect SpannerStalenessTimestamp to return an error when zero so executeQuery invokes exact staleness fallback reads.
	if _, err := sc.SpannerStalenessTimestamp(); err == nil {
		t.Fatalf("Expected error when staleness timestamp is zero, but got nil")
	}
}

// Test: SpannerReadStatus transitions across NEAR_LIVE, STALE_TIMESTAMP, and EXPIRED_TIMESTAMP_NEAR_LIVE_FALLBACK.
// Situation: Client transitions from zero, to an active timestamp, to expired, then to a newer timestamp and finally back to zero.
// Expectation: SpannerReadStatus returns the matching mode and timestamp at each step and automatically clears expired state when sc.timestamp changes.
func TestSpannerReadStatus(t *testing.T) {
	sc := &spannerDatabaseClient{}
	t1 := time.Date(2026, time.December, 8, 17, 24, 4, 0, time.UTC)
	t2 := time.Date(2026, time.December, 11, 18, 0, 0, 0, time.UTC)

	if mode, ts := sc.SpannerReadStatus(); mode != pb.SpannerReadMode_NEAR_LIVE || !ts.IsZero() {
		t.Fatalf("SpannerReadStatus() = (%v, %v) for zero timestamp, want (NEAR_LIVE, zero)", mode, ts)
	}

	sc.timestamp.Store(t1.UnixNano())
	if mode, ts := sc.SpannerReadStatus(); mode != pb.SpannerReadMode_STALE_TIMESTAMP || !ts.Equal(t1) {
		t.Fatalf("SpannerReadStatus() = (%v, %v) for active timestamp, want (STALE_TIMESTAMP, %v)", mode, ts, t1)
	}

	sc.expiredTimestamp.Store(t1.UnixNano())
	if mode, ts := sc.SpannerReadStatus(); mode != pb.SpannerReadMode_EXPIRED_TIMESTAMP_NEAR_LIVE_FALLBACK || !ts.Equal(t1) {
		t.Fatalf("SpannerReadStatus() = (%v, %v) for expired timestamp, want (EXPIRED_TIMESTAMP_NEAR_LIVE_FALLBACK, %v)", mode, ts, t1)
	}

	sc.timestamp.Store(t2.UnixNano())
	if mode, ts := sc.SpannerReadStatus(); mode != pb.SpannerReadMode_STALE_TIMESTAMP || !ts.Equal(t2) {
		t.Fatalf("SpannerReadStatus() = (%v, %v) after timestamp advanced, want (STALE_TIMESTAMP, %v)", mode, ts, t2)
	}

	sc.timestamp.Store(0)
	if mode, ts := sc.SpannerReadStatus(); mode != pb.SpannerReadMode_NEAR_LIVE || !ts.IsZero() {
		t.Fatalf("SpannerReadStatus() = (%v, %v) after timestamp cleared to zero, want (NEAR_LIVE, zero)", mode, ts)
	}
}
