package lsm

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
	"lsm-kv-engine/internal/manifest"
	"lsm-kv-engine/internal/sst"
	"lsm-kv-engine/internal/wal"
)

func errorsIs(err, target error) bool     { return errors.Is(err, target) }
func errorsAs(err error, target any) bool { return errors.As(err, target) }

// Options configures a DB.
type Options struct {
	// FS is the filesystem used for every file access. Required.
	FS fsmem.FS
	// Dir is the directory holding the log, manifest and SST files.
	Dir string
	// SyncWrites makes a write durable before it returns. When false a crash
	// may lose recent writes, but recovery always yields a prefix of the
	// write history: a later write is never present while an earlier one is
	// missing.
	SyncWrites bool
	// MemtableSize is the approximate byte size that freezes the active
	// memtable. Defaults to 1 MiB.
	MemtableSize int64
	// L0CompactionFiles triggers a compaction when level 0 holds this many
	// SSTs. Defaults to 4.
	L0CompactionFiles int
	// MaxLevels is the number of levels. Defaults to 6.
	MaxLevels int
	// LevelSizeMultiplier sizes level n+1 at this multiple of level n.
	// Defaults to 10.
	LevelSizeMultiplier int
	// BaseLevelSize is the target size in bytes of level 1. Defaults to 8 MiB.
	BaseLevelSize int64
}

const (
	logName      = "wal.log"
	manifestName = "MANIFEST"
)

func (o *Options) defaults() {
	if o.MemtableSize <= 0 {
		o.MemtableSize = 1 << 20
	}
	if o.L0CompactionFiles <= 0 {
		o.L0CompactionFiles = 4
	}
	if o.MaxLevels <= 0 {
		o.MaxLevels = 6
	}
	if o.LevelSizeMultiplier <= 0 {
		o.LevelSizeMultiplier = 10
	}
	if o.BaseLevelSize <= 0 {
		o.BaseLevelSize = 8 << 20
	}
	if o.Dir == "" {
		o.Dir = "."
	}
}

func (o *Options) path(name string) string { return filepath.Join(o.Dir, name) }

var (
	errNilFS      = errors.New("lsm: Options.FS is required")
	errClosed     = errcore.ErrClosed
	errNoSnapshot = errcore.ErrNoSnapshot
)

// DB is a log-structured merge tree key/value store.
//
// All file access goes through Options.FS, making the engine testable against
// an in-memory filesystem with crash simulation.
type DB struct {
	opts Options
	fs   fsmem.FS

	// writeMu serialises log appends with memtable installation, so a batch
	// lands atomically.
	writeMu sync.Mutex
	// rotateMu serialises the whole flush-then-rotate sequence against
	// appends. A flush updates the manifest with the durable sequence, then
	// rotates the log; without this lock a concurrent append could land in the
	// old log between those steps and be lost when the log is rotated away.
	rotateMu sync.Mutex

	mu        sync.RWMutex
	closed    bool
	visible   uint64 // sequence of the last committed batch's last entry
	nextSeq   uint64 // next sequence number to hand out
	mem       *memtable
	frozen    *memtable
	frozenSeq uint64
	levels    [][]*tableFile
	log       *wal.Log

	snaps map[uint64]int
	// interior holds sequences strictly inside a committed batch; such a
	// sequence can never be a snapshot point.
	interior map[uint64]bool
	// snapFloor is the oldest sequence whose historical view is still fully
	// retained. Compaction discards versions at or below snapFloor (keeping
	// the newest per key), so a snapshot older than snapFloor can no longer be
	// served exactly and SnapshotAt rejects it.
	snapFloor uint64

	// logStart is the sequence number of the first record in the current log.
	// It becomes the numbered name of the log when it is rotated away.
	logStart uint64

	// flushMu serialises flush and compaction (they both rewrite the level
	// structure and the manifest).
	flushMu sync.Mutex

	cleanupMu sync.Mutex
	openRefs  map[*tableFile]int
	views     map[*view]struct{}

	lastTableID uint64
}

// tableFile is an SST referenced from the manifest.
type tableFile struct {
	name     string
	level    int
	keyMin   []byte
	keyMax   []byte
	min, max uint64
	size     int64
	tbl      *sst.Table
	// dropped is guarded by cleanupMu. A dropped file's name is removed from
	// disk once its last reference is released.
	dropped bool
}

// Open opens or creates a store in opts.Dir.
func Open(opts Options) (*DB, error) {
	opts.defaults()
	if opts.FS == nil {
		return nil, errNilFS
	}
	if err := opts.FS.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	db := &DB{
		opts:     opts,
		fs:       opts.FS,
		snaps:    map[uint64]int{},
		interior: map[uint64]bool{},
		openRefs: map[*tableFile]int{},
		views:    map[*view]struct{}{},
		nextSeq:  1,
	}
	if err := db.recover(); err != nil {
		if db.log != nil {
			db.log.Close()
		}
		return nil, err
	}
	return db, nil
}

// Close releases the engine's files. Unflushed data stays in the log and is
// recovered by the next Open.
func (db *DB) Close() error {
	db.writeMu.Lock()
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		db.writeMu.Unlock()
		return nil
	}
	db.closed = true
	log := db.log
	db.log = nil
	db.mu.Unlock()
	db.writeMu.Unlock()
	if log == nil {
		return nil
	}
	if err := log.Sync(); err != nil {
		log.Close()
		return err
	}
	return log.Close()
}

// --- recovery ---

func (db *DB) recover() error {
	m, manifestExists, err := db.loadManifest()
	if err != nil {
		return err
	}
	db.levels = make([][]*tableFile, db.opts.MaxLevels)
	for level, files := range m.Levels {
		if level >= len(db.levels) {
			if len(files) > 0 {
				return &errcore.CorruptError{File: manifestName, Offset: 0,
					Reason: "manifest references a level beyond MaxLevels"}
			}
			continue
		}
		for _, f := range files {
			t, err := sst.Read(db.fs, db.opts.path(f.Name))
			if err != nil {
				return asCorrupt(err, f.Name)
			}
			tf := &tableFile{name: f.Name, level: level, min: f.Min, max: f.Max,
				size: fileSize(db.fs, db.opts.path(f.Name)), tbl: t}
			if len(t.Entries) > 0 {
				tf.keyMin = append([]byte(nil), t.Entries[0].Key...)
				tf.keyMax = append([]byte(nil), t.Entries[len(t.Entries)-1].Key...)
			}
			db.levels[level] = append(db.levels[level], tf)
			if id, ok := tableID(f.Name); ok && id > db.lastTableID {
				db.lastTableID = id
			}
		}
	}
	for _, s := range m.Interior {
		db.interior[s] = true
	}
	db.snapFloor = m.SnapFloor
	db.visible = m.LastSeq
	db.nextSeq = m.LastSeq + 1

	// Replay and validate every log before touching the filesystem, so a
	// corrupt store is reported without modifying any file.
	maxLogSeq, err := db.replayLogs()
	if err != nil {
		return err
	}
	if maxLogSeq > db.visible {
		db.visible = maxLogSeq
	}
	if maxLogSeq >= db.nextSeq {
		db.nextSeq = maxLogSeq + 1
	}
	// Only now perform the writes recovery requires: persist a fresh or
	// upgraded manifest, drop orphans, open (or create) the newest log. A
	// version 1 manifest is rewritten as version 2 here, after the rest of the
	// store validated, so a failed open never modifies a file.
	if !manifestExists || m.Upgraded {
		if err := manifest.Write(db.fs, db.opts.path(manifestName), m); err != nil {
			return err
		}
	}
	if err := db.removeOrphanTables(m); err != nil {
		return err
	}
	return db.openLogs()
}

// baseCorrupt rewrites a CorruptError's File to the base name so errors name a
// file, not a directory-qualified path.
func baseCorrupt(err error) error {
	var ce *errcore.CorruptError
	if errorsAs(err, &ce) {
		ce.File = filepath.Base(ce.File)
	}
	return err
}

func asCorrupt(err error, name string) error {
	var ce *errcore.CorruptError
	if errorsAs(err, &ce) {
		ce.File = name
		return ce
	}
	var uv *errcore.UnsupportedVersionError
	if errorsAs(err, &uv) {
		uv.File = name
		return uv
	}
	return &errcore.CorruptError{File: name, Offset: 0, Reason: err.Error()}
}

// loadManifest reads the manifest. The bool reports whether the manifest
// already existed; when it did not, the caller writes the returned empty
// manifest after validating the rest of the store.
func (db *DB) loadManifest() (*manifest.Manifest, bool, error) {
	m, err := manifest.Read(db.fs, db.opts.path(manifestName))
	if err == nil {
		return m, true, nil
	}
	if !isNotExist(err) {
		var ce *errcore.CorruptError
		if errorsAs(err, &ce) {
			ce.File = manifestName
		}
		return nil, false, err
	}
	m = &manifest.Manifest{Version: manifest.CurrentVersion, Levels: make([][]manifest.File, db.opts.MaxLevels)}
	return m, false, nil
}

func isNotExist(err error) bool { return err != nil && errorsIs(err, errcore.ErrNotExist) }

func (db *DB) removeOrphanTables(m *manifest.Manifest) error {
	referenced := map[string]bool{}
	for _, f := range m.AllFiles() {
		referenced[f.Name] = true
	}
	names, err := db.fs.ListDir(db.opts.Dir)
	if err != nil {
		return err
	}
	removed := false
	for _, full := range names {
		b := filepath.Base(full)
		if !isTableName(b) || referenced[b] {
			continue
		}
		if err := db.fs.Remove(db.opts.path(b)); err != nil {
			return err
		}
		removed = true
	}
	if removed {
		return db.fs.SyncDir(db.opts.Dir)
	}
	return nil
}

func isTableName(name string) bool {
	_, ok := tableID(name)
	return ok
}

func tableName(id uint64) string { return "s" + strconv.FormatUint(id, 10) + ".sst" }

func tableID(name string) (uint64, bool) {
	if len(name) < 6 || name[0] != 's' || !strings.HasSuffix(name, ".sst") {
		return 0, false
	}
	mid := name[1 : len(name)-4]
	if mid == "" {
		return 0, false
	}
	for i := 0; i < len(mid); i++ {
		if mid[i] < '0' || mid[i] > '9' {
			return 0, false
		}
	}
	id, err := strconv.ParseUint(mid, 10, 64)
	return id, err == nil
}

func numberedLogName(start uint64) string { return "wal." + strconv.FormatUint(start, 10) + ".log" }

func numberedLogStart(name string) (uint64, bool) {
	if name == logName || !strings.HasPrefix(name, "wal.") || !strings.HasSuffix(name, ".log") {
		return 0, false
	}
	mid := name[len("wal.") : len(name)-len(".log")]
	n, err := strconv.ParseUint(mid, 10, 64)
	return n, err == nil
}

// applyRecord installs one replayed record, skipping sequences at or below
// durable, the largest sequence already covered by an SST.
func (db *DB) applyRecord(rec wal.Record, durable uint64) {
	for i, op := range rec.Ops {
		seq := rec.Start + uint64(i)
		if i < len(rec.Ops)-1 {
			db.interior[seq] = true
		}
		if seq <= durable {
			continue
		}
		e := sst.Entry{Key: append([]byte(nil), op.Key...), Seq: seq, Kind: op.Type}
		if op.Type == wal.OpWrite {
			e.Value = append([]byte(nil), op.Value...)
		}
		db.mem.insert(e)
	}
}

// replayLogs reads every log in the directory in sequence order and installs
// its records, skipping sequences at or below the durable sequence. Only the
// newest log (wal.log) may have a torn tail; a torn or corrupt older log is an
// error.
func (db *DB) replayLogs() (maxSeq uint64, err error) {
	names, err := db.fs.ListDir(db.opts.Dir)
	if err != nil {
		return 0, err
	}
	type lg struct {
		name  string
		start uint64
	}
	var old []lg
	newestExists := false
	for _, full := range names {
		b := filepath.Base(full)
		if s, ok := numberedLogStart(b); ok {
			old = append(old, lg{b, s})
		} else if b == logName {
			newestExists = true
		}
	}
	sort.Slice(old, func(i, j int) bool { return old[i].start < old[j].start })
	db.mem = newMemtable()
	durable := db.visible
	for _, l := range old {
		recs, _, _, _, err := wal.Read(db.fs, db.opts.path(l.name), false)
		if err != nil {
			return 0, baseCorrupt(err)
		}
		for _, rec := range recs {
			db.applyRecord(rec, durable)
			if rec.MaxSeq() > maxSeq {
				maxSeq = rec.MaxSeq()
			}
		}
	}
	if newestExists {
		recs, logMax, _, _, err := wal.Read(db.fs, db.opts.path(logName), true)
		if err != nil {
			return 0, baseCorrupt(err)
		}
		for _, rec := range recs {
			db.applyRecord(rec, durable)
		}
		if logMax > maxSeq {
			maxSeq = logMax
		}
	}
	return maxSeq, nil
}

// openLogs replays every log and opens the newest log for appending, then
// drops logs whose sequences are entirely durable.
func (db *DB) openLogs() error {
	db.logStart = db.nextSeq

	log, _, _, err := wal.Open(db.fs, db.opts.path(logName), true)
	if err != nil {
		return err
	}
	db.log = log
	// The log may have just been created; make its directory entry durable so
	// a crash before the first SyncDir does not lose the file.
	if err := db.fs.SyncDir(db.opts.Dir); err != nil {
		return err
	}
	db.removeCoveredLogs(db.visible)
	return nil
}

// removeCoveredLogs deletes numbered logs whose largest sequence is at or below
// the durable sequence, then syncs the directory.
func (db *DB) removeCoveredLogs(durable uint64) {
	names, err := db.fs.ListDir(db.opts.Dir)
	if err != nil {
		return
	}
	removed := false
	for _, full := range names {
		b := filepath.Base(full)
		if _, ok := numberedLogStart(b); !ok {
			continue
		}
		_, maxSeq, _, _, err := wal.Read(db.fs, db.opts.path(b), false)
		if err != nil {
			continue
		}
		if maxSeq <= durable {
			db.fs.Remove(db.opts.path(b))
			removed = true
		}
	}
	if removed {
		db.fs.SyncDir(db.opts.Dir)
	}
}

// --- write path ---

// Put stores value under key.
func (db *DB) Put(key, value []byte) error {
	return db.apply([]wal.Op{{Type: wal.OpWrite, Key: key, Value: value}})
}

// Delete removes key. A tombstone is written even when key was never written,
// because a lower level may hold an older version.
func (db *DB) Delete(key []byte) error {
	return db.apply([]wal.Op{{Type: wal.OpDelete, Key: key}})
}

// WriteBatch groups operations into one atomic batch.
type WriteBatch struct{ ops []wal.Op }

// Put adds a write to the batch.
func (b *WriteBatch) Put(key, value []byte) {
	b.ops = append(b.ops, wal.Op{Type: wal.OpWrite,
		Key: append([]byte(nil), key...), Value: append([]byte(nil), value...)})
}

// Delete adds a delete to the batch.
func (b *WriteBatch) Delete(key []byte) {
	b.ops = append(b.ops, wal.Op{Type: wal.OpDelete, Key: append([]byte(nil), key...)})
}

// Len reports the number of queued operations.
func (b *WriteBatch) Len() int { return len(b.ops) }

// Commit applies the batch atomically and makes it visible.
func (db *DB) Commit(b *WriteBatch) error {
	if b == nil || len(b.ops) == 0 {
		return nil
	}
	return db.apply(b.ops)
}

func (db *DB) apply(ops []wal.Op) error {
	db.rotateMu.Lock()
	db.writeMu.Lock()

	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		db.writeMu.Unlock()
		db.rotateMu.Unlock()
		return errClosed
	}
	start := db.nextSeq
	log := db.log
	db.mu.RUnlock()

	if err := log.Append(start, ops, db.opts.SyncWrites); err != nil {
		db.writeMu.Unlock()
		db.rotateMu.Unlock()
		return err
	}
	end := start + uint64(len(ops))

	db.mu.Lock()
	db.nextSeq = end
	for i, op := range ops {
		if i < len(ops)-1 {
			db.interior[start+uint64(i)] = true
		}
		e := sst.Entry{Key: append([]byte(nil), op.Key...), Seq: start + uint64(i), Kind: op.Type}
		if op.Type == wal.OpWrite {
			e.Value = append([]byte(nil), op.Value...)
		}
		db.mem.insert(e)
	}
	// The whole batch becomes visible at once, so a snapshot taken now sees
	// all of it or none of it and its sequence is a full batch boundary.
	db.visible = end - 1
	needFlush := db.frozen != nil || db.mem.size >= db.opts.MemtableSize
	db.mu.Unlock()
	db.writeMu.Unlock()
	// Release rotateMu before flushing: the flush re-acquires it. Holding it
	// here would deadlock, since maybeFlush -> flushFrozen takes rotateMu.
	db.rotateMu.Unlock()

	if needFlush {
		db.maybeFlush()
	}
	return nil
}

// --- flush ---

// maybeFlush flushes the frozen memtable, freezing the active memtable first if
// needed. A flush writes and syncs the SST, records the SST and the durable
// sequence in the manifest, and only then rotates the log and removes the
// records it covers.
func (db *DB) maybeFlush() {
	db.flushMu.Lock()
	defer db.flushMu.Unlock()

	db.mu.Lock()
	if db.frozen == nil && db.mem.size < db.opts.MemtableSize {
		db.mu.Unlock()
		return
	}
	frozen := db.freezeLocked()
	db.mu.Unlock()

	_ = db.flushFrozen(frozen)
}

// Flush forces the active memtable to be written to an SST.
func (db *DB) Flush() error {
	db.flushMu.Lock()
	defer db.flushMu.Unlock()
	return db.flushLocked()
}

// flushLocked flushes both any frozen memtable and the active memtable.
// Caller holds flushMu.
func (db *DB) flushLocked() error {
	for {
		db.mu.Lock()
		if db.frozen == nil && db.mem.count == 0 {
			db.mu.Unlock()
			return nil
		}
		frozen := db.freezeLocked()
		db.mu.Unlock()
		if err := db.flushFrozen(frozen); err != nil {
			return err
		}
	}
}

// freezeLocked moves the active memtable to the frozen slot, returning the
// frozen memtable. Caller holds db.mu.
func (db *DB) freezeLocked() *memtable {
	if db.frozen == nil {
		db.frozen = db.mem
		db.frozenSeq = db.mem.maxSeq
		db.mem = newMemtable()
	}
	return db.frozen
}

// flushFrozen writes frozen to an SST, records it in the manifest, and only
// then lets the covered log records go. The caller holds flushMu. On a write
// error the frozen memtable is kept so no committed data is lost.
func (db *DB) flushFrozen(frozen *memtable) error {
	// Hold rotateMu across the manifest update and the log rotation so no
	// append can slip into the old log after the durable sequence advanced.
	db.rotateMu.Lock()
	defer db.rotateMu.Unlock()

	// Every version is written, not just the newest: a live snapshot may
	// need an older version of a key, and the SST format holds all versions.
	entries := frozen.entries()
	db.lastTableID++
	name := tableName(db.lastTableID)
	hasFile := len(entries) > 0

	if hasFile {
		if err := db.writeFileSynced(db.opts.path(name), sst.Encode(entries)); err != nil {
			return err
		}
	}

	if err := db.withManifest(func(m *manifest.Manifest) error {
		if hasFile {
			m.Levels[0] = append(m.Levels[0], manifest.File{
				Name: name, Min: frozen.minSeq, Max: frozen.maxSeq,
			})
		}
		if frozen.maxSeq > m.LastSeq {
			m.LastSeq = frozen.maxSeq
		}
		return nil
	}); err != nil {
		// The SST is now an orphan removed on the next open; keep the frozen
		// memtable so the data survives this process too.
		return err
	}

	db.mu.Lock()
	if hasFile {
		tf := &tableFile{name: name, level: 0, min: frozen.minSeq, max: frozen.maxSeq,
			size: fileSize(db.fs, db.opts.path(name)),
			tbl:  &sst.Table{Entries: entries, MinSeq: frozen.minSeq, MaxSeq: frozen.maxSeq}}
		if len(entries) > 0 {
			tf.keyMin = entries[0].Key
			tf.keyMax = entries[len(entries)-1].Key
		}
		db.levels[0] = append(db.levels[0], tf)
	}
	db.frozen = nil
	db.frozenSeq = 0
	db.mu.Unlock()

	// The manifest now covers the frozen sequences. Rotate the log so the new
	// log holds only newer records, then drop the covered old log. The old log
	// is the crash-safety net until the manifest update above is durable.
	db.rotateLog()
	db.removeCoveredLogs(frozen.maxSeq)
	db.compactLocked()
	return nil
}

// withManifest applies mutate to the manifest and writes it atomically. The
// batch-interior sequence set is persisted with it so snapshot validity
// survives reopen.
func (db *DB) withManifest(mutate func(*manifest.Manifest) error) error {
	m, err := manifest.Read(db.fs, db.opts.path(manifestName))
	if err != nil {
		return err
	}
	for len(m.Levels) < db.opts.MaxLevels {
		m.Levels = append(m.Levels, nil)
	}
	db.mu.RLock()
	m.SnapFloor = db.snapFloor
	m.Interior = m.Interior[:0]
	for s := range db.interior {
		m.Interior = append(m.Interior, s)
	}
	db.mu.RUnlock()
	sort.Slice(m.Interior, func(i, j int) bool { return m.Interior[i] < m.Interior[j] })
	if err := mutate(m); err != nil {
		return err
	}
	return manifest.Write(db.fs, db.opts.path(manifestName), m)
}

func fileSize(fs fsmem.FS, name string) int64 {
	f, err := fs.Open(name)
	if err != nil {
		return 0
	}
	defer f.Close()
	n, _ := f.Size()
	return n
}

// rotateLog renames the current log to a numbered name and opens a fresh
// wal.log. The numbered log stays replayable until its sequences are durable,
// at which point removeCoveredLogs deletes it. Caller holds rotateMu, so no
// append is in progress.
func (db *DB) rotateLog() {
	db.mu.Lock()
	old := db.log
	oldStart := db.logStart
	db.mu.Unlock()
	if old == nil {
		return
	}
	if err := old.Sync(); err != nil {
		return
	}
	oldName := db.opts.path(logName)
	rotated := db.opts.path(numberedLogName(oldStart))
	if err := old.Close(); err != nil {
		return
	}
	// Rename first, then create the fresh log, so a crash between the two
	// leaves only a numbered log, replayed on recovery.
	if err := db.fs.Rename(oldName, rotated); err != nil {
		if reopened, _, _, err2 := wal.Open(db.fs, oldName, true); err2 == nil {
			db.mu.Lock()
			db.log = reopened
			db.mu.Unlock()
		}
		return
	}
	newLog, err := wal.Create(db.fs, oldName)
	if err != nil {
		if err := db.fs.SyncDir(db.opts.Dir); err != nil {
			db.mu.Lock()
			db.log = nil
			db.mu.Unlock()
		}
		return
	}
	if err := db.fs.SyncDir(db.opts.Dir); err != nil {
		db.mu.Lock()
		db.log = newLog
		db.mu.Unlock()
		return
	}
	// Start the new log's name at the next sequence so a subsequent rotation
	// names it unambiguously.
	db.mu.Lock()
	db.log = newLog
	db.logStart = db.nextSeq
	db.mu.Unlock()
}

func (db *DB) writeFileSynced(name string, data []byte) error {
	f, err := db.fs.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		db.fs.Remove(name)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		db.fs.Remove(name)
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return db.fs.SyncDir(db.opts.Dir)
}
