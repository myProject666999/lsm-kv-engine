package lsm

// Snapshot is a fixed read view at a sequence number. Writes committed after
// the snapshot's sequence are invisible to it, and compaction retains the
// versions it needs until Release.
type Snapshot struct {
	db    *DB
	seq   uint64
	alive bool
}

// NewSnapshot returns a snapshot of the latest committed view.
func (db *DB) NewSnapshot() (*Snapshot, error) { return db.SnapshotAt(0) }

// SnapshotAt returns a snapshot at sequence seq. seq must be 0 (latest) or a
// committed batch boundary. Because a batch commits as a unit, a sequence
// strictly inside a multi-entry batch (for example the second entry of a
// two-entry batch) is not a valid snapshot point and yields ErrNoSnapshot.
func (db *DB) SnapshotAt(seq uint64) (*Snapshot, error) {
	// Wait for any in-flight flush or compaction, then register the snapshot
	// while no compaction is running. This guarantees a compaction that
	// starts afterwards observes the snapshot and retains the versions it
	// needs. (Versions pruned by an earlier compaction that ran with no live
	// snapshot cannot be resurrected; take a snapshot before compacting if
	// you need an old view.)
	db.flushMu.Lock()
	defer db.flushMu.Unlock()

	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, errClosed
	}
	at := seq
	if at == 0 {
		at = db.visible
	}
	if at > db.visible || db.interior[at] {
		return nil, errNoSnapshot
	}
	if at < db.snapFloor {
		// The versions this view needs have been compacted away; it cannot be
		// served exactly.
		return nil, errNoSnapshot
	}
	db.snaps[at]++
	return &Snapshot{db: db, seq: at, alive: true}, nil
}

// Seq returns the snapshot's sequence number.
func (s *Snapshot) Seq() uint64 { return s.seq }

// Get reads key as of the snapshot.
func (s *Snapshot) Get(key []byte) ([]byte, error) { return s.db.GetAt(key, s.seq) }

// NewIterator returns an ascending iterator over [lower, upper) pinned to the
// snapshot.
func (s *Snapshot) NewIterator(lower, upper []byte) *Iterator {
	return s.db.iteratorAt(s.seq, lower, upper, false)
}

// NewReverseIterator returns a descending iterator pinned to the snapshot.
func (s *Snapshot) NewReverseIterator(lower, upper []byte) *Iterator {
	return s.db.iteratorAt(s.seq, lower, upper, true)
}

// Release drops the snapshot, allowing compaction to discard versions only it
// needed.
func (s *Snapshot) Release() {
	if s == nil || !s.alive {
		return
	}
	s.alive = false
	s.db.mu.Lock()
	s.db.snaps[s.seq]--
	if s.db.snaps[s.seq] <= 0 {
		delete(s.db.snaps, s.seq)
	}
	s.db.mu.Unlock()
	s.db.maybeCompact()
}
