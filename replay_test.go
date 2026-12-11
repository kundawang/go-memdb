// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: MPL-2.0

package memdb

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type replayObj struct {
	ID    string
	Group string
	Val   int
}

func replayTestSchema() *DBSchema {
	return &DBSchema{
		Tables: map[string]*TableSchema{
			"items": {
				Name: "items",
				Indexes: map[string]*IndexSchema{
					"id": {
						Name:    "id",
						Unique:  true,
						Indexer: &StringFieldIndex{Field: "ID"},
					},
					"group": {
						Name:    "group",
						Indexer: &StringFieldIndex{Field: "Group"},
					},
				},
			},
			"audit": {
				Name: "audit",
				Indexes: map[string]*IndexSchema{
					"id": {
						Name:    "id",
						Unique:  true,
						Indexer: &StringFieldIndex{Field: "ID"},
					},
					"group": {
						Name:    "group",
						Indexer: &StringFieldIndex{Field: "Group"},
					},
				},
			},
		},
	}
}

// flattenBatches turns the independent per-commit log into the expected
// flattened event stream with dense versions starting at 1.
func flattenBatches(batches []Changes) []Event {
	var out []Event
	for i, cs := range batches {
		for _, c := range cs {
			out = append(out, Event{Version: uint64(i + 1), Change: c})
		}
	}
	return out
}

func assertEventsEqual(t *testing.T, want, got []Event) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("event count mismatch: got %d, want %d", len(got), len(want))
	}
	for i := range want {
		w, g := want[i], got[i]
		if g.Version != w.Version {
			t.Fatalf("event %d: version got %d, want %d", i, g.Version, w.Version)
		}
		if g.Table != w.Table {
			t.Fatalf("event %d: table got %q, want %q", i, g.Table, w.Table)
		}
		if g.Before != w.Before || g.After != w.After {
			t.Fatalf("event %d: change mismatch\ngot:  %#v -> %#v\nwant: %#v -> %#v",
				i, g.Before, g.After, w.Before, w.After)
		}
	}
}

// Gate 1: every insert, update and delete is delivered exactly once, and the
// replayed order across tables and indexes matches an independent log built
// from Txn.Changes.
func TestEventReplay_ExactlyOnceInCommitOrder(t *testing.T) {
	db, err := NewMemDB(replayTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	db.EnableEventLog()

	rng := rand.New(rand.NewSource(42))
	live := make(map[string]*replayObj)
	var liveIDs []string
	var wantBatches []Changes

	for i := 0; i < 300; i++ {
		txn := db.Txn(true)
		ops := 1 + rng.Intn(12)
		for j := 0; j < ops; j++ {
			table := "items"
			if rng.Intn(100) < 25 {
				table = "audit"
			}
			switch r := rng.Intn(100); {
			case len(liveIDs) == 0 || r < 45:
				// Insert a new object.
				obj := &replayObj{
					ID:    fmt.Sprintf("obj-%d-%d", i, j),
					Group: fmt.Sprintf("g-%d", rng.Intn(8)),
					Val:   rng.Intn(1000),
				}
				if err := txn.Insert(table, obj); err != nil {
					t.Fatalf("err: %v", err)
				}
				if table == "items" {
					live[obj.ID] = obj
					liveIDs = append(liveIDs, obj.ID)
				}
			case r < 75:
				// Update an existing object with a copy.
				id := liveIDs[rng.Intn(len(liveIDs))]
				obj := &replayObj{
					ID:    id,
					Group: fmt.Sprintf("g-%d", rng.Intn(8)),
					Val:   rng.Intn(1000),
				}
				if err := txn.Insert("items", obj); err != nil {
					t.Fatalf("err: %v", err)
				}
				live[id] = obj
			default:
				// Delete an existing object.
				idx := rng.Intn(len(liveIDs))
				id := liveIDs[idx]
				if err := txn.Delete("items", live[id]); err != nil {
					t.Fatalf("err: %v", err)
				}
				delete(live, id)
				liveIDs = append(liveIDs[:idx], liveIDs[idx+1:]...)
			}
		}
		txn.Commit()
		// Record the independent log for this commit.
		if cs := txn.Changes(); len(cs) > 0 {
			wantBatches = append(wantBatches, cs)
		}
	}

	if got, want := db.EventLogVersion(), uint64(len(wantBatches)); got != want {
		t.Fatalf("log version got %d, want %d", got, want)
	}

	// Replay the whole log and compare against the independent log.
	sess, err := db.Replay("verify", 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	defer sess.Close()

	var got []Event
	for {
		ev, ok, err := sess.TryNext()
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if !ok {
			break
		}
		got = append(got, ev)
	}
	assertEventsEqual(t, flattenBatches(wantBatches), got)

	// Versions must be dense and non-decreasing across the stream.
	for i := 1; i < len(got); i++ {
		if got[i].Version < got[i-1].Version {
			t.Fatalf("versions out of order at %d: %d after %d", i, got[i].Version, got[i-1].Version)
		}
	}
}

// Gate 3: after cancellation, disconnection or a restart, replay resumes
// from the last confirmed version without losing events or re-delivering
// confirmed ones.
func TestEventReplay_ResumeFromConfirmedVersion(t *testing.T) {
	db, err := NewMemDB(replayTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	db.EnableEventLog()

	var wantBatches []Changes
	for i := 0; i < 10; i++ {
		txn := db.Txn(true)
		for j := 0; j < 5; j++ {
			obj := &replayObj{ID: fmt.Sprintf("obj-%d-%d", i, j), Group: "g", Val: j}
			if err := txn.Insert("items", obj); err != nil {
				t.Fatalf("err: %v", err)
			}
		}
		txn.Commit()
		wantBatches = append(wantBatches, txn.Changes())
	}
	want := flattenBatches(wantBatches)

	// First session: read and confirm all of version 1, then read part of
	// version 2 without confirming it, then cancel and disconnect.
	sess, err := db.Replay("sub", 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var seen []Event
	for i := 0; i < 5; i++ { // all of version 1
		ev, err := sess.Next(ctx)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		seen = append(seen, ev)
	}
	sess.Confirm(1)
	for i := 0; i < 2; i++ { // part of version 2, never confirmed
		if _, err := sess.Next(ctx); err != nil {
			t.Fatalf("err: %v", err)
		}
	}
	cancel()
	sess.Close()

	// Reconnect with a stale resume point: the durable checkpoint must clamp
	// it so confirmed events are not re-delivered.
	sess2, err := db.Replay("sub", 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	ev, err := sess2.Next(context.Background())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if ev.Version != 2 {
		t.Fatalf("resumed at version %d, want 2", ev.Version)
	}

	// Drain the rest and confirm everything.
	rest := []Event{ev}
	for {
		ev, ok, err := sess2.TryNext()
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if !ok {
			break
		}
		rest = append(rest, ev)
		sess2.Confirm(ev.Version)
	}
	sess2.Close()

	// The exactly-once stream is version 1 from the first session and
	// versions 2..10 from the second; the unconfirmed tail of version 2
	// seen before the cancel is re-delivered by session 2.
	gotStream := append([]Event{}, seen...)
	gotStream = append(gotStream, rest...)
	assertEventsEqual(t, want, gotStream)

	// A third session for the same subscriber has nothing to replay.
	sess3, err := db.Replay("sub", 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	defer sess3.Close()
	if _, ok, err := sess3.TryNext(); err != nil || ok {
		t.Fatalf("expected no events after full confirm, got ok=%v err=%v", ok, err)
	}
}

// Gate 3 under concurrency: a consumer that keeps disconnecting and
// reconnecting while a writer is committing still applies every event
// exactly once and in order.
func TestEventReplay_ConcurrentReconnectExactlyOnce(t *testing.T) {
	db, err := NewMemDB(replayTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	db.EnableEventLog()

	const commits = 400
	const perCommit = 4

	var mu sync.Mutex
	var wantBatches []Changes
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; i < commits; i++ {
			txn := db.Txn(true)
			for j := 0; j < perCommit; j++ {
				obj := &replayObj{
					ID:    fmt.Sprintf("obj-%d-%d", i, j),
					Group: fmt.Sprintf("g-%d", j),
					Val:   j,
				}
				if err := txn.Insert("items", obj); err != nil {
					panic(err)
				}
			}
			txn.Commit()
			mu.Lock()
			wantBatches = append(wantBatches, txn.Changes())
			mu.Unlock()
		}
	}()

	// Consumer: apply events version by version, confirming only fully
	// consumed versions, and force a reconnect every few events.
	var applied []Event
	var buf []Event
	var bufVer uint64
	flush := func(sess *ReplaySession) {
		if len(buf) > 0 {
			applied = append(applied, buf...)
			sess.Confirm(bufVer)
			buf = buf[:0]
		}
	}
	for {
		sess, err := db.Replay("soak", 0)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		// On reconnect, drop the unconfirmed partial version buffer: it
		// will be redelivered from the last confirmed version.
		buf = buf[:0]
		read := 0
		caughtUp := false
		for {
			ev, ok, err := sess.TryNext()
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if !ok {
				caughtUp = true
				flush(sess)
				break
			}
			if len(buf) > 0 && ev.Version != bufVer {
				flush(sess)
			}
			bufVer = ev.Version
			buf = append(buf, ev)
			read++
			if read >= 7 {
				break // simulate a disconnect mid-stream
			}
		}
		sess.Close()
		if caughtUp {
			select {
			case <-writerDone:
				goto done
			default:
			}
		}
		runtime.Gosched()
	}
done:
	<-writerDone
	assertEventsEqual(t, flattenBatches(wantBatches), applied)
}

// Gate 3: confirmed events are released from the log, and asking for an
// evicted version fails loudly instead of silently skipping events.
func TestEventReplay_EvictionAndErrors(t *testing.T) {
	db, err := NewMemDB(replayTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	// Replay on a disabled log must fail.
	if _, err := db.Replay("sub", 0); err != ErrEventLogDisabled {
		t.Fatalf("expected ErrEventLogDisabled, got %v", err)
	}

	db.EnableEventLog()
	for i := 0; i < 5; i++ {
		txn := db.Txn(true)
		if err := txn.Insert("items", &replayObj{ID: fmt.Sprintf("obj-%d", i), Group: "g"}); err != nil {
			t.Fatalf("err: %v", err)
		}
		txn.Commit()
	}
	el := db.eventLog.Load()
	if got := el.retainedLocked(); got != 5 {
		t.Fatalf("retained got %d, want 5", got)
	}

	// Confirm everything through a session; the log must be released.
	sess, err := db.Replay("sub", 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := sess.Next(context.Background()); err != nil {
			t.Fatalf("err: %v", err)
		}
		sess.Confirm(uint64(i + 1))
	}
	sess.Close()
	if got := el.retainedLocked(); got != 0 {
		t.Fatalf("retained after confirm got %d, want 0", got)
	}

	// A new subscriber asking for evicted versions gets an explicit error.
	if _, err := db.Replay("late", 0); err != ErrEventLogEvicted {
		t.Fatalf("expected ErrEventLogEvicted, got %v", err)
	}

	// Unsubscribing releases the durable checkpoint.
	db.Unsubscribe("sub")
	if _, ok := el.checkpoints["sub"]; ok {
		t.Fatalf("checkpoint for sub should be gone")
	}

	// Snapshots do not inherit the event log.
	snap := db.Snapshot()
	if _, err := snap.Replay("sub", 0); err != ErrEventLogDisabled {
		t.Fatalf("expected ErrEventLogDisabled on snapshot, got %v", err)
	}
}

// Gate 3/4: Next blocks until a commit arrives, and unblocks on cancel and
// on Close. Empty commits do not consume versions.
func TestEventReplay_BlockingAndVersions(t *testing.T) {
	db, err := NewMemDB(replayTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	db.EnableEventLog()

	// An empty commit must not consume a version.
	if v := db.EventLogVersion(); v != 0 {
		t.Fatalf("version got %d, want 0", v)
	}
	txn := db.Txn(true)
	txn.Commit()
	if v := db.EventLogVersion(); v != 0 {
		t.Fatalf("version after empty commit got %d, want 0", v)
	}
	// An aborted commit must not record anything either.
	txn = db.Txn(true)
	if err := txn.Insert("items", &replayObj{ID: "aborted", Group: "g"}); err != nil {
		t.Fatalf("err: %v", err)
	}
	txn.Abort()
	if v := db.EventLogVersion(); v != 0 {
		t.Fatalf("version after abort got %d, want 0", v)
	}

	sess, err := db.Replay("blocker", 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	// Next blocks until a commit lands.
	go func() {
		time.Sleep(20 * time.Millisecond)
		txn := db.Txn(true)
		if err := txn.Insert("items", &replayObj{ID: "obj-1", Group: "g"}); err != nil {
			panic(err)
		}
		txn.Commit()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ev, err := sess.Next(ctx)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if !ev.Created() || ev.Version != 1 {
		t.Fatalf("unexpected event: %+v", ev)
	}

	// Next unblocks with the context error on cancellation.
	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel2()
	}()
	if _, err := sess.Next(ctx2); err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Next unblocks with ErrReplayClosed on Close.
	go func() {
		time.Sleep(10 * time.Millisecond)
		sess.Close()
	}()
	if _, err := sess.Next(context.Background()); err != ErrReplayClosed {
		t.Fatalf("expected ErrReplayClosed, got %v", err)
	}
	if _, err := sess.Next(context.Background()); err != ErrReplayClosed {
		t.Fatalf("expected ErrReplayClosed after close, got %v", err)
	}
}

// Gate 2: replaying 180k events (inserts, updates and deletes across primary
// and secondary indexes) completes well under 500ms and adds less than 8MiB
// of peak heap while streaming, because confirmed batches are released
// instead of the whole replay being materialized in memory.
func TestEventReplay_Performance(t *testing.T) {
	const total = 180000
	const perPhase = total / 3
	const batch = 100

	times := make([]time.Duration, 0, 3)
	peaks := make([]int64, 0, 3)

	for run := 0; run < 3; run++ {
		db, err := NewMemDB(replayTestSchema())
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		db.EnableEventLog()

		// Load the log: inserts, then updates, then deletes of the same
		// objects, in transactions of 100 events.
		for phase := 0; phase < 3; phase++ {
			for i := 0; i < perPhase; i += batch {
				txn := db.Txn(true)
				for j := 0; j < batch; j++ {
					id := fmt.Sprintf("obj-%d", i+j)
					switch phase {
					case 0:
						err = txn.Insert("items", &replayObj{ID: id, Group: "g", Val: j})
					case 1:
						err = txn.Insert("items", &replayObj{ID: id, Group: "h", Val: j + 1})
					default:
						err = txn.Delete("items", &replayObj{ID: id})
					}
					if err != nil {
						t.Fatalf("err: %v", err)
					}
				}
				txn.Commit()
			}
		}
		if got, want := db.EventLogVersion(), uint64(total/batch); got != want {
			t.Fatalf("log version got %d, want %d", got, want)
		}

		runtime.GC()
		var base runtime.MemStats
		runtime.ReadMemStats(&base)

		var peak atomic.Int64
		stop := make(chan struct{})
		go func() {
			var ms runtime.MemStats
			for {
				select {
				case <-stop:
					return
				default:
					runtime.ReadMemStats(&ms)
					if v := int64(ms.HeapAlloc); v > peak.Load() {
						peak.Store(v)
					}
					time.Sleep(100 * time.Microsecond)
				}
			}
		}()

		start := time.Now()
		sess, err := db.Replay("perf", 0)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		count := 0
		last := uint64(0)
		for count < total {
			ev, err := sess.Next(context.Background())
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if ev.Version != last {
				if last > 0 {
					sess.Confirm(last)
				}
				last = ev.Version
			}
			count++
		}
		sess.Confirm(last)
		sess.Close()
		elapsed := time.Since(start)
		close(stop)

		times = append(times, elapsed)
		peaks = append(peaks, peak.Load()-int64(base.HeapAlloc))
		t.Logf("run %d: replayed %d events in %v, peak extra heap %d bytes", run, count, elapsed, peaks[run])
	}

	sorted := append([]time.Duration{}, times...)
	for i := 0; i < 3; i++ {
		for j := i + 1; j < 3; j++ {
			if sorted[j] < sorted[i] {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}
	median := sorted[1]

	var worstPeak int64
	for _, p := range peaks {
		if p > worstPeak {
			worstPeak = p
		}
	}

	t.Logf("median replay time %v, worst peak extra heap %d bytes", median, worstPeak)
	if median > 500*time.Millisecond {
		t.Fatalf("median replay time %v exceeds 500ms", median)
	}
	if worstPeak > 8<<20 {
		t.Fatalf("peak extra heap %d exceeds 8MiB", worstPeak)
	}
}
