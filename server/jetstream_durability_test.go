// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// Consumer delivery state must not drift across a restart after messages
// pending on the consumer have been evicted by stream limits.
func TestJetStreamConsumerStateSurvivesEvictionAndRestart(t *testing.T) {
	sd := t.TempDir()
	opts := DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = sd
	s := RunServer(&opts)

	nc, js := jsClientConnect(t, s)
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:     "TEST",
		Subjects: []string{"foo"},
		MaxMsgs:  5,
		Storage:  nats.FileStorage,
	}); err != nil {
		t.Fatalf("AddStream: %v", err)
	}
	if _, err := js.AddConsumer("TEST", &nats.ConsumerConfig{
		Durable:       "dur",
		AckPolicy:     nats.AckExplicitPolicy,
		AckWait:       time.Hour,
		MaxAckPending: 100,
	}); err != nil {
		t.Fatalf("AddConsumer: %v", err)
	}

	for i := 0; i < 5; i++ {
		if _, err := js.Publish("foo", []byte("m")); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	sub, err := js.PullSubscribe("foo", "dur")
	if err != nil {
		t.Fatalf("PullSubscribe: %v", err)
	}
	msgs, err := sub.Fetch(5)
	if err != nil || len(msgs) != 5 {
		t.Fatalf("Fetch: got %d msgs, err %v", len(msgs), err)
	}
	// Ack seq 1 and 2 only; 3, 4, 5 stay pending.
	for _, m := range msgs[:2] {
		if err := m.AckSync(); err != nil {
			t.Fatalf("AckSync: %v", err)
		}
	}
	// Publishing 3 more evicts seq 1..3 from the stream by MaxMsgs.
	for i := 0; i < 3; i++ {
		if _, err := js.Publish("foo", []byte("m")); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	// Wait for eviction processing to settle, then capture the state.
	var before *nats.ConsumerInfo
	checkFor(t, 5*time.Second, 50*time.Millisecond, func() error {
		ci, err := js.ConsumerInfo("TEST", "dur")
		if err != nil {
			return err
		}
		if ci.NumAckPending != 2 {
			return fmt.Errorf("NumAckPending = %d, want 2", ci.NumAckPending)
		}
		before = ci
		return nil
	})
	nc.Close()
	s.Shutdown()
	s.WaitForShutdown()

	// Restart on the same store and compare.
	opts.Port = -1
	s = RunServer(&opts)
	defer s.Shutdown()
	nc, js = jsClientConnect(t, s)
	defer nc.Close()

	after, err := js.ConsumerInfo("TEST", "dur")
	if err != nil {
		t.Fatalf("ConsumerInfo after restart: %v", err)
	}
	if after.NumAckPending != before.NumAckPending ||
		after.NumPending != before.NumPending ||
		after.Delivered.Stream != before.Delivered.Stream ||
		after.AckFloor.Stream != before.AckFloor.Stream {
		t.Fatalf("consumer state drifted across restart:\nbefore: %+v\nafter:  %+v", before, after)
	}
}
