// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: MPL-2.0

package memdb

import (
	"context"
	"errors"
	"sync"
)

// Event is a single mutation that was committed to the database. Events are
// delivered by a ReplaySession in exactly the order they were committed,
// across all tables and indexes.
type Event struct {
	// Version identifies the commit that produced this event. Versions are
	// dense and monotonically increasing; every event produced by the same
	// commit shares one version.
	Version uint64

	// Change describes the mutation itself. Created, Updated and Deleted
	// can be used to classify it.
	Change
}

var (
	// ErrEventLogDisabled is returned when replay is requested from a MemDB
	// that does not have the event log enabled.
	ErrEventLogDisabled = errors.New("event log is not enabled")

	// ErrEventLogEvicted is returned when a requested event version has
	// already been confirmed by every subscriber and released from the log.
	ErrEventLogEvicted = errors.New("requested event version is no longer retained")

	// ErrReplayClosed is returned by a ReplaySession that has been closed.
	ErrReplayClosed = errors.New("replay session is closed")
)

// logBatch holds the deduplicated changes of a single committed transaction.
type logBatch struct {
	version uint64
	changes Changes
}

// eventLog is the database-wide, append-only log of committed changes. It
// retains every batch that has not yet been confirmed by all subscribers, so
// a replay session can always resume from its last confirmed version without
// losing events or re-delivering old ones. Memory stays bounded by consumer
// lag: confirmed batches are released eagerly.
type eventLog struct {
	mu     sync.Mutex
	notify chan struct{} // closed and replaced on every append

	// Ring buffer of committed batches with contiguous versions in
	// (oldest, latest]. Evicted slots are zeroed so the GC can reclaim the
	// underlying changes.
	batches []logBatch
	head    int
	size    int
	oldest  uint64 // version of batches[head], valid when size > 0
	latest  uint64 // most recently assigned version

	// sessions holds the attached replay sessions, checkpoints holds the
	// last confirmed version per subscriber ID, including subscribers whose
	// session has disconnected. Both act as retention watermarks.
	sessions    map[*ReplaySession]struct{}
	checkpoints map[string]uint64
}

func newEventLog() *eventLog {
	return &eventLog{
		notify:      make(chan struct{}),
		sessions:    make(map[*ReplaySession]struct{}),
		checkpoints: make(map[string]uint64),
	}
}

// append records a committed batch and wakes any blocked replay sessions.
// It is called from Txn.Commit while the writer lock is held, so versions
// are assigned in exactly the order commits become visible.
func (el *eventLog) append(changes Changes) {
	el.mu.Lock()
	el.latest++
	if el.size == len(el.batches) {
		el.growLocked()
	}
	idx := (el.head + el.size) % len(el.batches)
	el.batches[idx] = logBatch{version: el.latest, changes: changes}
	if el.size == 0 {
		el.oldest = el.latest
	}
	el.size++
	close(el.notify)
	el.notify = make(chan struct{})
	el.mu.Unlock()
}

func (el *eventLog) growLocked() {
	n := 16
	if len(el.batches) > 0 {
		n = 2 * len(el.batches)
	}
	nb := make([]logBatch, n)
	for i := 0; i < el.size; i++ {
		nb[i] = el.batches[(el.head+i)%len(el.batches)]
	}
	el.batches = nb
	el.head = 0
}

// checkAvailableLocked verifies that version v is either not yet committed
// or still retained in the log.
func (el *eventLog) checkAvailableLocked(v uint64) error {
	if v > el.latest {
		return nil
	}
	if el.size == 0 || v < el.oldest {
		return ErrEventLogEvicted
	}
	return nil
}

// fetch returns the changes committed at version v. If v has not been
// committed yet, it returns the channel that will be closed when the next
// batch is appended.
func (el *eventLog) fetch(v uint64) (Changes, <-chan struct{}, error) {
	el.mu.Lock()
	defer el.mu.Unlock()
	if err := el.checkAvailableLocked(v); err != nil {
		return nil, nil, err
	}
	if v > el.latest {
		return nil, el.notify, nil
	}
	idx := (el.head + int(v-el.oldest)) % len(el.batches)
	return el.batches[idx].changes, nil, nil
}

// attach registers a new replay session. If the subscriber has a durable
// checkpoint ahead of fromVersion, the session resumes from the checkpoint
// instead so already-confirmed events are never re-delivered.
func (el *eventLog) attach(id string, fromVersion uint64) (*ReplaySession, error) {
	el.mu.Lock()
	defer el.mu.Unlock()
	if id != "" {
		if cp, ok := el.checkpoints[id]; ok && fromVersion < cp {
			fromVersion = cp
		}
	}
	if err := el.checkAvailableLocked(fromVersion + 1); err != nil {
		return nil, err
	}
	s := &ReplaySession{
		id:        id,
		el:        el,
		next:      fromVersion + 1,
		confirmed: fromVersion,
		done:      make(chan struct{}),
	}
	el.sessions[s] = struct{}{}
	return s, nil
}

// confirm records a subscriber's durable checkpoint and releases any batches
// that every subscriber has confirmed.
func (el *eventLog) confirm(id string, version uint64) {
	el.mu.Lock()
	if id != "" {
		if cp, ok := el.checkpoints[id]; !ok || version > cp {
			el.checkpoints[id] = version
		}
	}
	el.evictLocked()
	el.mu.Unlock()
}

// detach removes a session, preserving its confirmed watermark as a durable
// checkpoint under its subscriber ID so a later session with the same ID
// resumes exactly where this one stopped.
func (el *eventLog) detach(s *ReplaySession, confirmed uint64) {
	el.mu.Lock()
	delete(el.sessions, s)
	if s.id != "" {
		if cp, ok := el.checkpoints[s.id]; !ok || confirmed > cp {
			el.checkpoints[s.id] = confirmed
		}
	}
	el.evictLocked()
	el.mu.Unlock()
}

// unsubscribe drops a subscriber's durable checkpoint, allowing the events
// it was retaining to be released.
func (el *eventLog) unsubscribe(id string) {
	el.mu.Lock()
	delete(el.checkpoints, id)
	el.evictLocked()
	el.mu.Unlock()
}

// watermarkLocked returns the lowest confirmed version across all attached
// sessions and durable checkpoints. Batches at or below it are no longer
// needed by anyone.
func (el *eventLog) watermarkLocked() (uint64, bool) {
	var wm uint64
	found := false
	for s := range el.sessions {
		s.mu.Lock()
		c := s.confirmed
		s.mu.Unlock()
		if !found || c < wm {
			wm = c
			found = true
		}
	}
	for _, c := range el.checkpoints {
		if !found || c < wm {
			wm = c
			found = true
		}
	}
	return wm, found
}

// evictLocked releases every batch at or below the retention watermark,
// zeroing the slots so the memory can be reclaimed.
func (el *eventLog) evictLocked() {
	wm, ok := el.watermarkLocked()
	if !ok {
		return
	}
	for el.size > 0 && el.batches[el.head].version <= wm {
		el.batches[el.head] = logBatch{}
		el.head = (el.head + 1) % len(el.batches)
		el.size--
	}
	if el.size == 0 {
		el.head = 0
	} else {
		el.oldest = el.batches[el.head].version
	}
}

// retainedLocked reports the number of retained batches; used by tests.
func (el *eventLog) retainedLocked() int {
	el.mu.Lock()
	defer el.mu.Unlock()
	return el.size
}

// ReplaySession streams committed events from the event log in commit order.
// A session delivers every event with a version greater than its resume
// point exactly once: after cancellation, disconnection or a restart, a new
// session created with the same subscriber ID continues from the last
// confirmed version without gaps or duplicates.
//
// A session is safe for use by a single consumer goroutine; Confirm may be
// called concurrently with Next.
type ReplaySession struct {
	id string
	el *eventLog

	mu        sync.Mutex
	next      uint64 // next version to fetch from the log
	confirmed uint64 // highest version confirmed by the consumer
	batch     Changes
	batchVer  uint64
	idx       int
	closed    bool
	done      chan struct{}
}

// Next returns the next committed event, blocking until one is available,
// the session is closed, or ctx is done. Events are returned in commit
// order across all tables and indexes; events produced by one commit share
// the same Version and are returned in the order the mutations were
// performed.
func (s *ReplaySession) Next(ctx context.Context) (Event, error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return Event{}, ErrReplayClosed
		}
		if s.idx < len(s.batch) {
			ev := Event{Version: s.batchVer, Change: s.batch[s.idx]}
			s.idx++
			s.mu.Unlock()
			return ev, nil
		}
		next := s.next
		s.mu.Unlock()

		changes, notify, err := s.el.fetch(next)
		if err != nil {
			return Event{}, err
		}
		if changes != nil {
			s.mu.Lock()
			s.batch = changes
			s.batchVer = next
			s.idx = 0
			s.next = next + 1
			s.mu.Unlock()
			continue
		}

		// Caught up with the log; wait for the next commit.
		select {
		case <-ctx.Done():
			return Event{}, ctx.Err()
		case <-s.done:
			return Event{}, ErrReplayClosed
		case <-notify:
		}
	}
}

// TryNext returns the next event if one is immediately available, reporting
// ok=false when the session has caught up with the log.
func (s *ReplaySession) TryNext() (ev Event, ok bool, err error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return Event{}, false, ErrReplayClosed
		}
		if s.idx < len(s.batch) {
			ev := Event{Version: s.batchVer, Change: s.batch[s.idx]}
			s.idx++
			s.mu.Unlock()
			return ev, true, nil
		}
		next := s.next
		s.mu.Unlock()

		changes, _, err := s.el.fetch(next)
		if err != nil {
			return Event{}, false, err
		}
		if changes == nil {
			return Event{}, false, nil
		}
		s.mu.Lock()
		s.batch = changes
		s.batchVer = next
		s.idx = 0
		s.next = next + 1
		s.mu.Unlock()
	}
}

// Confirm records that every event with a version less than or equal to
// version has been durably processed. Confirmed versions are never
// re-delivered to this subscriber, and once all subscribers have confirmed
// a version its events are released from the log. Consumers should only
// confirm a version after processing every event carrying it.
func (s *ReplaySession) Confirm(version uint64) {
	s.mu.Lock()
	if s.closed || version <= s.confirmed {
		s.mu.Unlock()
		return
	}
	s.confirmed = version
	s.mu.Unlock()
	s.el.confirm(s.id, version)
}

// Confirmed returns the highest version confirmed so far.
func (s *ReplaySession) Confirmed() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.confirmed
}

// Close detaches the session. The subscriber's confirmed version is kept as
// a durable checkpoint, so a later session with the same subscriber ID
// resumes exactly where this one stopped. Use MemDB.Unsubscribe to release
// the checkpoint entirely.
func (s *ReplaySession) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	close(s.done)
	confirmed := s.confirmed
	s.mu.Unlock()
	s.el.detach(s, confirmed)
}

// EnableEventLog turns on the database-wide event log. Once enabled, every
// write transaction tracks its changes and each commit that mutated any
// object appends one versioned batch to the log, which replay sessions
// attach to with MemDB.Replay. It is idempotent and should be called before
// the writes that need to be replayed. Snapshots do not inherit the log.
//
// Events are retained until every subscriber has confirmed them, so memory
// stays bounded by consumer lag; a subscriber that stops confirming will
// pin the log until it confirms or MemDB.Unsubscribe is called.
func (db *MemDB) EnableEventLog() {
	db.eventLog.CompareAndSwap(nil, newEventLog())
}

// EventLogVersion returns the version of the most recent commit recorded in
// the event log, or 0 if the log is disabled or no mutating commit has been
// recorded yet.
func (db *MemDB) EventLogVersion() uint64 {
	el := db.eventLog.Load()
	if el == nil {
		return 0
	}
	el.mu.Lock()
	defer el.mu.Unlock()
	return el.latest
}

// Replay attaches a replay session that delivers every committed event with
// a version greater than fromVersion, in commit order. The subscriber ID is
// used to keep a durable checkpoint: if this subscriber has already
// confirmed a later version, the session resumes from that checkpoint
// instead of fromVersion, so restarts never re-deliver confirmed events.
// An empty subscriber ID creates an ephemeral session with no durable
// checkpoint. ErrEventLogEvicted is returned if the events right after the
// resume point have already been confirmed by everyone and released.
func (db *MemDB) Replay(subscriber string, fromVersion uint64) (*ReplaySession, error) {
	el := db.eventLog.Load()
	if el == nil {
		return nil, ErrEventLogDisabled
	}
	return el.attach(subscriber, fromVersion)
}

// Unsubscribe drops the durable checkpoint kept for the given subscriber ID,
// allowing the events it was retaining to be released once no other
// subscriber needs them.
func (db *MemDB) Unsubscribe(subscriber string) {
	if el := db.eventLog.Load(); el != nil {
		el.unsubscribe(subscriber)
	}
}
