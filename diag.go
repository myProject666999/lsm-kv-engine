package lsm

// Diagnostic enumeration of a key's versions, used by the tests to verify the
// compaction policy. It reports sequence numbers only, never values.

import (
	"lsm-kv-engine/internal/sst"
)

// Version is one version of a key held somewhere in the engine.
type Version struct {
	// Where is "memtable", "frozen" or "sst".
	Where string
	// File is the SST name when Where == "sst".
	File string
	// Level is the level of the SST.
	Level int
	// Seq is the sequence number of the version.
	Seq uint64
	// Deleted reports a tombstone.
	Deleted bool
}

// VersionsOfKey lists every version of key held by the engine, in memory
// tables and in SST files, newest sequence first. It is a read-only
// diagnostic; it takes a consistent view and does not change any state.
func (db *DB) VersionsOfKey(key []byte) []Version {
	db.mu.RLock()
	defer db.mu.RUnlock()
	var out []Version
	for _, e := range db.mem.entriesOfKey(key) {
		out = append(out, Version{Where: "memtable", Seq: e.Seq, Deleted: e.Kind == sst.KindDelete})
	}
	if db.frozen != nil {
		for _, e := range db.frozen.entriesOfKey(key) {
			out = append(out, Version{Where: "frozen", Seq: e.Seq, Deleted: e.Kind == sst.KindDelete})
		}
	}
	for level, lvl := range db.levels {
		for _, tf := range lvl {
			if tf.tbl == nil {
				continue
			}
			for _, e := range tf.tbl.Entries {
				if string(e.Key) == string(key) {
					out = append(out, Version{Where: "sst", File: tf.name, Level: level,
						Seq: e.Seq, Deleted: e.Kind == sst.KindDelete})
				}
			}
		}
	}
	sortVersions(out)
	return out
}

func sortVersions(v []Version) {
	for i := 1; i < len(v); i++ {
		for j := i; j > 0 && v[j].Seq > v[j-1].Seq; j-- {
			v[j], v[j-1] = v[j-1], v[j]
		}
	}
}

// FileList returns the current SST names, grouped by level, for diagnostics.
func (db *DB) FileList() [][]string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([][]string, len(db.levels))
	for i, lvl := range db.levels {
		for _, tf := range lvl {
			out[i] = append(out[i], tf.name)
		}
	}
	return out
}
