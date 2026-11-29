// Package lsm is a log-structured merge tree key/value store.
//
// A DB stores keys and values with these properties:
//
//   - Writes go first to a write-ahead log and then to an in-memory table.
//     Batches committed through a WriteBatch are atomic: all entries become
//     visible to readers at once, so a snapshot's sequence is always a full
//     batch boundary.
//   - Reads have snapshot visibility by sequence number. A Snapshot fixes a
//     sequence; later writes are invisible to it, and compaction retains the
//     versions it needs until the snapshot is released.
//   - Iterators work in key byte order over a half-open [lower, upper) range
//     and fix their view when created. Files replaced by compaction are kept
//     on disk until the last iterator or snapshot that references them is
//     released.
//   - Recovery replays the log, discards a torn tail, and continues the
//     sequence counter past the maximum durable sequence. With SyncWrites a
//     returned write survives a crash; without it recovery yields a prefix of
//     the write history.
//
// All file access goes through fsmem.FS, so tests can drive the engine against
// an in-memory filesystem with crash simulation.
//
// Errors are sentinels tested with errors.Is: errcore.ErrCorrupt,
// errcore.ErrUnsupportedVersion, errcore.ErrNotFound, errcore.ErrNoSnapshot
// and errcore.ErrClosed. Error strings name files, sequence numbers and
// offsets but never key or value bytes.
package lsm
