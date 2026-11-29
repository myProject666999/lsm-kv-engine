package lsm

import (
	"bytes"
	"sort"

	"lsm-kv-engine/internal/manifest"
	"lsm-kv-engine/internal/sst"
)

// Compaction policy: leveled by size.
//
// Level 0 holds the SSTs produced by flushes and may overlap; it is compacted
// as a whole into level 1 once it reaches L0CompactionFiles. A deeper level is
// compacted when its total byte size exceeds BaseLevelSize*multiplier^(n-1):
// one file (the oldest by sequence) is merged with the key-overlapping files
// of the next level and the result is written there. Levels above 0 keep
// disjoint key ranges, so a read touches at most one file per level.
//
// The alternative, size-tiered compaction, groups files of similar size and
// rewrites each group together. It is cheap per byte but keeps several
// overlapping runs alive in every level. Under repeated overwrites of the same
// key set each flush forms a run overlapping every older run, so a hot key's
// newest version sits at the top of a stack whose height grows with the flush
// count: read cost and space amplification climb with no bound, and merging is
// delayed until enough similarly sized runs accumulate. Leveled compaction
// bounds overlap per level instead, keeping reads and space bounded at the cost
// of higher write amplification.

// CompactAll merges every SST and every retained version into level 1 (or
// level 0 when MaxLevels is 1), applying the snapshot-aware version policy. It
// flushes the active memtable first. This is the whole-store compaction the
// task's snapshot example describes.
func (db *DB) CompactAll() error {
	db.flushMu.Lock()
	defer db.flushMu.Unlock()
	if err := db.flushLocked(); err != nil {
		return err
	}

	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return errClosed
	}
	var inputs []*tableFile
	for _, lvl := range db.levels {
		inputs = append(inputs, lvl...)
	}
	snaps := db.snapshotSeqsLocked()
	// A whole-store compaction writes to the bottom-most level so obsolete
	// tombstones and versions really can be discarded.
	dstLevel := len(db.levels) - 1
	if dstLevel < 0 {
		dstLevel = 0
	}
	bottom := true
	db.mu.RUnlock()

	if len(inputs) == 0 {
		return nil
	}
	outputs, err := db.mergeAndWrite(inputs, dstLevel, snaps, bottom)
	if err != nil {
		return err
	}
	if err := db.installCompaction(inputs, dstLevel, outputs, true); err != nil {
		return err
	}
	db.raiseSnapFloor(snaps)
	return nil
}

// maybeCompact runs compaction steps while the tree is outside policy.
func (db *DB) maybeCompact() {
	db.flushMu.Lock()
	defer db.flushMu.Unlock()
	db.compactLocked()
}

// compactLocked performs compaction steps until none is due. Caller holds
// flushMu.
func (db *DB) compactLocked() {
	for db.compactStepLocked() {
	}
}

// compactStepLocked performs at most one compaction step. Caller holds flushMu.
func (db *DB) compactStepLocked() bool {

	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return false
	}
	srcLevel := -1
	for l := 0; l < len(db.levels)-1; l++ {
		if l == 0 {
			if len(db.levels[0]) >= db.opts.L0CompactionFiles {
				srcLevel = 0
				break
			}
			continue
		}
		if db.levelSizeLocked(l) > db.targetSize(l) {
			srcLevel = l
			break
		}
	}
	if srcLevel < 0 {
		db.mu.RUnlock()
		return false
	}

	dstLevel := srcLevel + 1
	var srcFiles, dstFiles []*tableFile
	if srcLevel == 0 {
		srcFiles = append([]*tableFile(nil), db.levels[0]...)
		lo, hi := keyRange(srcFiles)
		for _, tf := range db.levels[dstLevel] {
			if overlaps(tf, lo, hi) {
				dstFiles = append(dstFiles, tf)
			}
		}
	} else {
		ordered := append([]*tableFile(nil), db.levels[srcLevel]...)
		sort.Slice(ordered, func(i, j int) bool { return ordered[i].min < ordered[j].min })
		chosen := ordered[0]
		srcFiles = []*tableFile{chosen}
		for _, tf := range db.levels[dstLevel] {
			if overlaps(tf, chosen.keyMin, chosen.keyMax) {
				dstFiles = append(dstFiles, tf)
			}
		}
	}
	snaps := db.snapshotSeqsLocked()
	// The output may drop tombstones only when it is the deepest populated
	// level, so no lower level can resurface a key.
	bottom := true
	for l := dstLevel + 1; l < len(db.levels); l++ {
		if len(db.levels[l]) > 0 {
			bottom = false
			break
		}
	}
	db.mu.RUnlock()

	inputs := append(append([]*tableFile(nil), srcFiles...), dstFiles...)
	outputs, err := db.mergeAndWrite(inputs, dstLevel, snaps, bottom)
	if err != nil {
		return false
	}
	if err := db.installCompaction(inputs, dstLevel, outputs, false); err != nil {
		return false
	}
	db.raiseSnapFloor(snaps)
	return true
}

func (db *DB) levelSizeLocked(level int) int64 {
	var n int64
	for _, tf := range db.levels[level] {
		n += tf.size
	}
	return n
}

func (db *DB) targetSize(level int) int64 {
	size := db.opts.BaseLevelSize
	for i := 1; i < level; i++ {
		size *= int64(db.opts.LevelSizeMultiplier)
	}
	return size
}

func (db *DB) snapshotSeqsLocked() []uint64 {
	out := make([]uint64, 0, len(db.snaps))
	for s, n := range db.snaps {
		if n > 0 {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func keyRange(files []*tableFile) ([]byte, []byte) {
	var lo, hi []byte
	for _, tf := range files {
		if lo == nil || bytes.Compare(tf.keyMin, lo) < 0 {
			lo = tf.keyMin
		}
		if hi == nil || bytes.Compare(tf.keyMax, hi) > 0 {
			hi = tf.keyMax
		}
	}
	return lo, hi
}

func overlaps(tf *tableFile, lo, hi []byte) bool {
	if len(tf.keyMin) == 0 && len(tf.keyMax) == 0 {
		return true
	}
	return bytes.Compare(tf.keyMax, lo) >= 0 && bytes.Compare(tf.keyMin, hi) <= 0
}

// mergeAndWrite merges the inputs, applies the version policy, and writes the
// survivors as SSTs in dstLevel.
func (db *DB) mergeAndWrite(inputs []*tableFile, dstLevel int, snaps []uint64, bottom bool) ([]*tableFile, error) {
	var all []sst.Entry
	for _, tf := range inputs {
		if tf.tbl == nil {
			continue
		}
		all = append(all, tf.tbl.Entries...)
	}
	if len(all) == 0 {
		return nil, nil
	}
	sort.SliceStable(all, func(i, j int) bool {
		if c := bytes.Compare(all[i].Key, all[j].Key); c != 0 {
			return c < 0
		}
		return all[i].Seq > all[j].Seq
	})
	kept := applyVersionPolicy(all, snaps, bottom)

	const maxSSTBytes = 4 << 20
	var out []*tableFile
	var chunk []sst.Entry
	var chunkBytes int
	flushChunk := func() error {
		if len(chunk) == 0 {
			return nil
		}
		tf, err := db.writeSST(dstLevel, chunk)
		if err != nil {
			return err
		}
		out = append(out, tf)
		chunk = nil
		chunkBytes = 0
		return nil
	}
	for _, e := range kept {
		chunk = append(chunk, e)
		chunkBytes += len(e.Key) + len(e.Value) + 24
		if chunkBytes >= maxSSTBytes {
			if err := flushChunk(); err != nil {
				return nil, err
			}
		}
	}
	if err := flushChunk(); err != nil {
		return nil, err
	}
	return out, nil
}

// applyVersionPolicy keeps:
//   - the newest version of every key (the latest view needs it);
//   - every version newer than every live snapshot;
//   - among versions at or below the oldest live snapshot, only the newest.
//
// A tombstone that is the only survivor is dropped when bottom is set and no
// live snapshot can observe it (oldest snapshot >= its sequence). At that point
// no reader can resurrect the key and no lower level holds a shadowing version.
func applyVersionPolicy(entries []sst.Entry, snaps []uint64, bottom bool) []sst.Entry {
	haveSnap := len(snaps) > 0
	var oldestSnap uint64
	if haveSnap {
		oldestSnap = snaps[0]
	}
	out := make([]sst.Entry, 0, len(entries))
	for i := 0; i < len(entries); {
		j := i + 1
		for j < len(entries) && bytes.Equal(entries[j].Key, entries[i].Key) {
			j++
		}
		group := entries[i:j] // seq descending
		var kept []sst.Entry
		keptBelowSnap := false
		for _, e := range group {
			if !haveSnap {
				if len(kept) == 0 {
					kept = append(kept, e)
				}
				continue
			}
			if e.Seq > oldestSnap {
				kept = append(kept, e)
				continue
			}
			if !keptBelowSnap {
				kept = append(kept, e)
				keptBelowSnap = true
			}
		}
		if len(kept) == 1 && kept[0].Kind == sst.KindDelete && bottom {
			if !haveSnap || oldestSnap >= kept[0].Seq {
				i = j
				continue
			}
		}
		out = append(out, kept...)
		i = j
	}
	return out
}

// writeSST encodes entries and writes them to a new SST file in level.
func (db *DB) writeSST(level int, entries []sst.Entry) (*tableFile, error) {
	db.lastTableID++
	id := db.lastTableID
	name := tableName(id)
	if err := db.writeFileSynced(db.opts.path(name), sst.Encode(entries)); err != nil {
		return nil, err
	}
	tf := &tableFile{name: name, level: level,
		size: fileSize(db.fs, db.opts.path(name)),
		tbl:  &sst.Table{Entries: entries}}
	if len(entries) > 0 {
		tf.keyMin = append([]byte(nil), entries[0].Key...)
		tf.keyMax = append([]byte(nil), entries[len(entries)-1].Key...)
		tf.min = entries[0].Seq
		tf.max = entries[0].Seq
		for _, e := range entries {
			if e.Seq < tf.min {
				tf.min = e.Seq
			}
			if e.Seq > tf.max {
				tf.max = e.Seq
			}
		}
	}
	return tf, nil
}

// installCompaction records outputs in the manifest and installs them in
// dstLevel, then marks the inputs for deletion. When clearAll is set every
// level other than dstLevel is emptied first (whole-store compaction).
func (db *DB) installCompaction(inputs []*tableFile, dstLevel int, outputs []*tableFile, clearAll bool) error {
	inputSet := make(map[*tableFile]bool, len(inputs))
	for _, tf := range inputs {
		inputSet[tf] = true
	}
	outputByName := make(map[string]bool, len(outputs))
	for _, tf := range outputs {
		outputByName[tf.name] = true
	}

	// Update the manifest first: it must never reference a deleted file.
	if err := db.withManifest(func(m *manifest.Manifest) error {
		for len(m.Levels) <= dstLevel {
			m.Levels = append(m.Levels, nil)
		}
		names := make(map[string]bool, len(inputs))
		for _, tf := range inputs {
			names[tf.name] = true
		}
		for l := range m.Levels {
			if clearAll && l != dstLevel {
				m.Levels[l] = nil
				continue
			}
			kept := m.Levels[l][:0]
			for _, f := range m.Levels[l] {
				if !names[f.Name] {
					kept = append(kept, f)
				}
			}
			m.Levels[l] = kept
		}
		for _, tf := range outputs {
			m.Levels[dstLevel] = append(m.Levels[dstLevel], manifest.File{
				Name: tf.name, Min: tf.min, Max: tf.max,
			})
		}
		return nil
	}); err != nil {
		for _, tf := range outputs {
			db.fs.Remove(db.opts.path(tf.name))
		}
		return err
	}

	db.mu.Lock()
	for l := range db.levels {
		if clearAll && l != dstLevel {
			db.levels[l] = nil
			continue
		}
		kept := db.levels[l][:0]
		for _, tf := range db.levels[l] {
			if !inputSet[tf] {
				kept = append(kept, tf)
			}
		}
		db.levels[l] = kept
	}
	db.levels[dstLevel] = append(db.levels[dstLevel], outputs...)
	sort.Slice(db.levels[dstLevel], func(i, j int) bool {
		return bytes.Compare(db.levels[dstLevel][i].keyMin, db.levels[dstLevel][j].keyMin) < 0
	})
	db.mu.Unlock()

	db.dropTables(inputs)
	return nil
}

// dropTables marks files for deletion and removes them from disk once no
// iterator or snapshot references them.
func (db *DB) dropTables(files []*tableFile) {
	db.cleanupMu.Lock()
	defer db.cleanupMu.Unlock()
	removed := false
	for _, tf := range files {
		tf.dropped = true
		if db.openRefs[tf] == 0 {
			db.fs.Remove(db.opts.path(tf.name))
			removed = true
		}
	}
	if removed {
		db.fs.SyncDir(db.opts.Dir)
	}
}

// raiseSnapFloor records the oldest sequence whose full version history is
// still retained after a compaction. A compaction keeps the newest version at
// or below the oldest live snapshot plus every version above it, so views at or
// above that snapshot stay exact while older views collapse. With no live
// snapshot the whole committed history below the current view collapses to the
// newest version per key, so the floor moves to the current visible sequence.
// The floor never decreases, so SnapshotAt can reject views it can no longer
// serve exactly instead of returning a wrong result.
func (db *DB) raiseSnapFloor(snaps []uint64) {
	db.mu.Lock()
	defer db.mu.Unlock()
	floor := db.visible
	if len(snaps) > 0 {
		floor = snaps[0] // snaps are sorted ascending
	}
	if floor > db.snapFloor {
		db.snapFloor = floor
	}
}
