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
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Compacting up to a sequence that was itself removed out of order must not
// resurrect that message, even when interior deletes exist below it.
func TestFileStoreCompactKeepsInteriorDeletesBelowFloor(t *testing.T) {
	testFileStoreAllPermutations(t, func(t *testing.T, fcfg FileStoreConfig) {
		fcfg.BlockSize = 1024 * 1024
		fs, err := newFileStoreWithCreated(fcfg, StreamConfig{Name: "zzz", Storage: FileStorage}, time.Now(), prf(&fcfg), nil)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		defer fs.Stop()

		for i := 0; i < 10; i++ {
			if _, _, err := fs.StoreMsg("foo", nil, []byte("hello")); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
		}
		// Interior deletes: seq 2 is below the compaction point, seq 4 is the point itself.
		for _, seq := range []uint64{2, 4} {
			if ok, err := fs.RemoveMsg(seq); err != nil || !ok {
				t.Fatalf("RemoveMsg(%d) = %v, %v", seq, ok, err)
			}
		}
		if _, err := fs.Compact(4); err != nil {
			t.Fatalf("Compact(4): %v", err)
		}

		var smv StoreMsg
		if sm, err := fs.LoadMsg(4, &smv); err == nil && sm != nil {
			t.Fatalf("removed message seq 4 was resurrected after Compact(4)")
		}
		if state := fs.State(); state.Msgs != 6 || state.FirstSeq != 5 || state.LastSeq != 10 {
			t.Fatalf("Unexpected state after compact: %+v", state)
		}
	})
}

// A failed stream state (index.db) write must be reported, not silently dropped,
// and must be retried successfully once the obstruction is gone.
func TestFileStoreFullStateWriteErrorIsReturned(t *testing.T) {
	fcfg := FileStoreConfig{StoreDir: t.TempDir()}
	fs, err := newFileStore(fcfg, StreamConfig{Name: "zzz", Storage: FileStorage})
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	defer fs.Stop()

	if _, _, err := fs.StoreMsg("foo", nil, []byte("hello")); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	// Block the state file by putting a directory where it must be written.
	fn := filepath.Join(fcfg.StoreDir, msgDir, streamStreamStateFile)
	if err := os.Mkdir(fn, defaultDirPerms); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if err := fs.forceWriteFullState(); err == nil {
		t.Fatalf("Expected error writing full state, got nil")
	}

	// Remove the obstruction; the state must now write and be recoverable.
	if err := os.Remove(fn); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if err := fs.forceWriteFullState(); err != nil {
		t.Fatalf("Unexpected error on retry: %v", err)
	}
}

// A consumer state write that was prepared before Stop must not overwrite the
// final state persisted by Stop, otherwise restart silently drifts.
func TestConsumerFileStoreStaleWriteAfterStopIgnored(t *testing.T) {
	fcfg := FileStoreConfig{StoreDir: t.TempDir()}
	fs, err := newFileStore(fcfg, StreamConfig{Name: "zzz", Storage: FileStorage})
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	defer fs.Stop()

	cs, err := fs.ConsumerStore("obs", &ConsumerConfig{AckPolicy: AckExplicit})
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	o := cs.(*consumerFileStore)

	stale, err := o.EncodedState()
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if err := o.UpdateDelivered(1, 1, 1, time.Now().UnixNano()); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if err := o.Stop(); err != nil {
		t.Fatalf("Unexpected error on stop: %v", err)
	}

	// A late flusher write carrying the stale state arrives after Stop.
	o.writeState(stale)

	buf, err := os.ReadFile(o.ifn)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	st, err := decodeConsumerState(buf)
	if err != nil {
		t.Fatalf("Unexpected error decoding state: %v", err)
	}
	if st.Delivered.Stream != 1 {
		t.Fatalf("Stale write overwrote final state: delivered stream %d, want 1", st.Delivered.Stream)
	}
}
