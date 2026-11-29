package lsm

import (
	"bytes"
	"sort"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/sst"
)

// Get returns the value stored under key at the latest committed view. It
// returns ErrNotFound when the key has no visible version or its newest
// visible version is a tombstone.
func (db *DB) Get(key []byte) ([]byte, error) { return db.GetAt(key, 0) }

// GetAt returns key's value visible at snapshot sequence seq. A seq of 0 means
// the latest committed view.
func (db *DB) GetAt(key []byte, seq uint64) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, errcore.ErrClosed
	}
	at := seq
	if at == 0 {
		at = db.visible
	}
	if e, ok := lookupMem(db.mem, key, at); ok {
		return entryResult(e)
	}
	if e, ok := lookupMem(db.frozen, key, at); ok {
		return entryResult(e)
	}
	// A newer level always shadows an older one: sequence numbers increase
	// over time and compaction only moves data downward.
	for _, lvl := range db.levels {
		var best sst.Entry
		found := false
		for _, tf := range lvl {
			if tf.tbl == nil {
				continue
			}
			if e, ok := lookupTable(tf.tbl, key, at); ok {
				if !found || e.Seq > best.Seq {
					best = e
					found = true
				}
			}
		}
		if found {
			return entryResult(best)
		}
	}
	return nil, errcore.ErrNotFound
}

func lookupMem(m *memtable, key []byte, seq uint64) (sst.Entry, bool) {
	if m == nil {
		return sst.Entry{}, false
	}
	return m.lookup(key, seq)
}

func lookupTable(t *sst.Table, key []byte, seq uint64) (sst.Entry, bool) {
	entries := t.Entries
	i := sort.Search(len(entries), func(i int) bool { return bytes.Compare(entries[i].Key, key) >= 0 })
	for ; i < len(entries) && bytes.Equal(entries[i].Key, key); i++ {
		if entries[i].Seq <= seq {
			return entries[i], true
		}
	}
	return sst.Entry{}, false
}

func entryResult(e sst.Entry) ([]byte, error) {
	if e.Kind == sst.KindDelete {
		return nil, errcore.ErrNotFound
	}
	return e.Value, nil
}

// Iterator walks live keys in ascending byte order within an optional half-open
// [lower, upper) range (or descending with NewReverseIterator). It fixes its
// read view when created: later writes and compactions do not change what it
// returns, and files it references are kept on disk until Close.
type Iterator struct {
	db           *DB
	view         *view
	lower, upper []byte
	reverse      bool

	pairs  []pair // one visible entry per key, ordered by key ascending
	pos    int
	err    error
	closed bool
}

type pair struct {
	key, val []byte
}

// NewIterator returns an ascending iterator over [lower, upper). Nil bounds
// mean unbounded.
func (db *DB) NewIterator(lower, upper []byte) *Iterator {
	return db.iteratorAt(0, lower, upper, false)
}

// NewReverseIterator returns a descending iterator over [lower, upper).
func (db *DB) NewReverseIterator(lower, upper []byte) *Iterator {
	return db.iteratorAt(0, lower, upper, true)
}

// iteratorAt builds an iterator pinned to seq (0 means the latest view).
func (db *DB) iteratorAt(seq uint64, lower, upper []byte, reverse bool) *Iterator {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return &Iterator{err: errcore.ErrClosed, closed: true}
	}
	at := seq
	if at == 0 {
		at = db.visible
	}
	// Collect entries and pin every referenced file while holding the read
	// lock, so a concurrent compaction cannot delete a file between the copy
	// and the pin. Lock order db.mu -> cleanupMu matches installCompaction,
	// which releases db.mu before taking cleanupMu in dropTables.
	v := &view{db: db, seq: at}
	db.cleanupMu.Lock()
	db.views[v] = struct{}{}
	var srcs [][]sst.Entry
	if db.mem != nil && db.mem.count > 0 {
		srcs = append(srcs, db.mem.entries())
	}
	if db.frozen != nil && db.frozen.count > 0 {
		srcs = append(srcs, db.frozen.entries())
	}
	for _, lvl := range db.levels {
		for _, tf := range lvl {
			v.refs = append(v.refs, tf)
			db.openRefs[tf]++
			if tf.tbl != nil && len(tf.tbl.Entries) > 0 {
				srcs = append(srcs, tf.tbl.Entries)
			}
		}
	}
	db.cleanupMu.Unlock()
	db.mu.RUnlock()

	it := &Iterator{db: db, view: v,
		lower: append([]byte(nil), lower...), upper: append([]byte(nil), upper...),
		reverse: reverse}
	it.pairs = mergeVisible(srcs, lower, upper, at)
	return it
}

// mergeVisible sorts all versions, keeps the newest visible version of each
// key, drops tombstones, and returns only live entries.
func mergeVisible(srcs [][]sst.Entry, lower, upper []byte, seq uint64) []pair {
	var all []sst.Entry
	for _, src := range srcs {
		for _, e := range src {
			if e.Seq > seq {
				continue
			}
			if lower != nil && bytes.Compare(e.Key, lower) < 0 {
				continue
			}
			if upper != nil && bytes.Compare(e.Key, upper) >= 0 {
				continue
			}
			all = append(all, e)
		}
	}
	sort.SliceStable(all, func(i, j int) bool {
		if c := bytes.Compare(all[i].Key, all[j].Key); c != 0 {
			return c < 0
		}
		return all[i].Seq > all[j].Seq
	})
	out := make([]pair, 0, len(all))
	for i := 0; i < len(all); {
		j := i + 1
		for j < len(all) && bytes.Equal(all[j].Key, all[i].Key) {
			j++
		}
		if all[i].Kind != sst.KindDelete {
			out = append(out, pair{key: all[i].Key, val: all[i].Value})
		}
		i = j
	}
	return out
}

// view pins table files for the lifetime of an iterator.
type view struct {
	db   *DB
	seq  uint64
	refs []*tableFile
}

func (v *view) release() {
	v.db.mu.Lock()
	delete(v.db.views, v)
	v.db.mu.Unlock()
	v.db.cleanupMu.Lock()
	removed := false
	for _, tf := range v.refs {
		v.db.openRefs[tf]--
		if v.db.openRefs[tf] <= 0 {
			delete(v.db.openRefs, tf)
			if tf.dropped {
				v.db.fs.Remove(v.db.opts.path(tf.name))
				removed = true
			}
		}
	}
	v.db.cleanupMu.Unlock()
	if removed {
		v.db.fs.SyncDir(v.db.opts.Dir)
	}
}

// Valid reports whether the iterator points at an entry.
func (it *Iterator) Valid() bool {
	return it.err == nil && !it.closed && it.pos >= 0 && it.pos < len(it.pairs)
}

// Key returns the current key. The slice is valid until the next call to Next.
func (it *Iterator) Key() []byte {
	if !it.Valid() {
		return nil
	}
	return it.pairs[it.pos].key
}

// Value returns the current value.
func (it *Iterator) Value() []byte {
	if !it.Valid() {
		return nil
	}
	return it.pairs[it.pos].val
}

// Err returns the first error encountered.
func (it *Iterator) Err() error { return it.err }

// Next advances one entry in the iterator's direction.
func (it *Iterator) Next() {
	if it.err != nil || it.closed || !it.Valid() {
		return
	}
	if it.reverse {
		it.pos--
	} else {
		it.pos++
	}
}

// First positions the iterator at its first entry.
func (it *Iterator) First() { it.SeekToFirst() }

// SeekToFirst positions the iterator at its first entry.
func (it *Iterator) SeekToFirst() {
	if it.err != nil || it.closed {
		return
	}
	if it.reverse {
		it.pos = len(it.pairs) - 1
	} else {
		it.pos = 0
	}
}

// SeekToLast positions the iterator at its last entry.
func (it *Iterator) SeekToLast() {
	if it.err != nil || it.closed {
		return
	}
	if it.reverse {
		it.pos = 0
	} else {
		it.pos = len(it.pairs) - 1
	}
}

// Seek positions the iterator at the first entry with key >= target.
func (it *Iterator) Seek(target []byte) {
	if it.err != nil || it.closed {
		return
	}
	it.pos = sort.Search(len(it.pairs), func(i int) bool {
		return bytes.Compare(it.pairs[i].key, target) >= 0
	})
}

// SeekForPrev positions the iterator at the last entry with key <= target.
func (it *Iterator) SeekForPrev(target []byte) {
	if it.err != nil || it.closed {
		return
	}
	i := sort.Search(len(it.pairs), func(i int) bool {
		return bytes.Compare(it.pairs[i].key, target) > 0
	})
	it.pos = i - 1
}

// Close releases the iterator's file references.
func (it *Iterator) Close() {
	if it.closed {
		return
	}
	it.closed = true
	if it.view != nil {
		it.view.release()
		it.view = nil
	}
}
