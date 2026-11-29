package lsm

import (
	"bytes"
	"math/rand"

	"lsm-kv-engine/internal/sst"
)

// maxHeight bounds the skiplist height.
const maxHeight = 12

// memEntry is one skiplist node holding one version of one key.
type memEntry struct {
	key  []byte
	seq  uint64
	kind byte
	val  []byte
	next []*memEntry
}

// entryBeforeEntry orders (key ascending, sequence descending).
func entryBeforeEntry(a *memEntry, e sst.Entry) bool {
	if c := bytes.Compare(a.key, e.Key); c != 0 {
		return c < 0
	}
	return a.seq > e.Seq
}

// memtable is a skiplist ordered by (key ascending, sequence descending).
type memtable struct {
	head   *memEntry
	height int
	size   int64
	count  int
	rng    *rand.Rand

	minSeq, maxSeq uint64
	hasSeq         bool
}

func newMemtable() *memtable {
	h := &memEntry{next: make([]*memEntry, maxHeight)}
	return &memtable{head: h, height: 1, rng: rand.New(rand.NewSource(0x5eed5eed))}
}

func (m *memtable) randomHeight() int {
	h := 1
	for h < maxHeight && m.rng.Int63()&3 == 0 {
		h++
	}
	return h
}

// insert adds one version. The key and value slices are retained; callers
// must pass slices they do not mutate afterwards.
func (m *memtable) insert(e sst.Entry) {
	var prev [maxHeight]*memEntry
	x := m.head
	for i := m.height - 1; i >= 0; i-- {
		for x.next[i] != nil && entryBeforeEntry(x.next[i], e) {
			x = x.next[i]
		}
		prev[i] = x
	}
	h := m.randomHeight()
	if h > m.height {
		for i := m.height; i < h; i++ {
			prev[i] = m.head
		}
		m.height = h
	}
	n := &memEntry{key: e.Key, seq: e.Seq, kind: e.Kind, val: e.Value, next: make([]*memEntry, h)}
	for i := 0; i < h; i++ {
		n.next[i] = prev[i].next[i]
		prev[i].next[i] = n
	}
	m.size += int64(len(e.Key)+len(e.Value)) + 24
	m.count++
	if !m.hasSeq {
		m.minSeq, m.maxSeq, m.hasSeq = e.Seq, e.Seq, true
	} else {
		if e.Seq < m.minSeq {
			m.minSeq = e.Seq
		}
		if e.Seq > m.maxSeq {
			m.maxSeq = e.Seq
		}
	}
}

// seek returns the first node with key >= key.
func (m *memtable) seek(key []byte) *memEntry {
	x := m.head
	for i := m.height - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].key, key) < 0 {
			x = x.next[i]
		}
	}
	return x.next[0]
}

// lookup returns the newest version of key whose sequence is at most seq.
func (m *memtable) lookup(key []byte, seq uint64) (sst.Entry, bool) {
	for n := m.seek(key); n != nil && bytes.Equal(n.key, key); n = n.next[0] {
		if n.seq <= seq {
			return sst.Entry{Key: n.key, Seq: n.seq, Kind: n.kind, Value: n.val}, true
		}
	}
	return sst.Entry{}, false
}

// entries returns every version in key order, sequence descending.
func (m *memtable) entries() []sst.Entry {
	out := make([]sst.Entry, 0, m.count)
	for n := m.head.next[0]; n != nil; n = n.next[0] {
		out = append(out, sst.Entry{Key: n.key, Seq: n.seq, Kind: n.kind, Value: n.val})
	}
	return out
}

// entriesOfKey returns every version of key, newest first.
func (m *memtable) entriesOfKey(key []byte) []sst.Entry {
	var out []sst.Entry
	for n := m.seek(key); n != nil && bytes.Equal(n.key, key); n = n.next[0] {
		out = append(out, sst.Entry{Key: n.key, Seq: n.seq, Kind: n.kind, Value: n.val})
	}
	return out
}
