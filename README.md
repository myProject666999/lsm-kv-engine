# lsm-kv-engine

A single-node log-structured merge tree key/value store in Go, using only the
standard library. It offers atomic batches, snapshots with sequence-number
visibility, leveled compaction that respects live snapshots, and crash recovery
through a write-ahead log plus a versioned manifest.

All file access goes through an injectable filesystem interface
(`internal/fsmem.FS`). The tests drive the engine against an in-memory
implementation that can simulate crashes at byte and directory granularity.

## Building and testing

```sh
go build ./...
go test ./...          # unit, integration, crash, randomized and race tests
go test -race ./...
```

Go 1.27 is required (`go.mod` declares `go 1.27`).

## Public API

```go
db, err := lsm.Open(lsm.Options{
    FS:         fsmem.NewMemFS(), // any fsmem.FS
    Dir:        "/store",
    SyncWrites: true,
})
defer db.Close()

db.Put([]byte("k"), []byte("v"))
v, err := db.Get([]byte("k"))          // errors.Is(err, errcore.ErrNotFound)
db.Delete([]byte("k"))

var b lsm.WriteBatch
b.Put([]byte("a"), []byte("1"))
b.Put([]byte("b"), []byte("2"))
db.Commit(&b)                          // atomic: all visible or none

it := db.NewIterator([]byte("a"), []byte("z")) // half-open [a, z)
for it.SeekToFirst(); it.Valid(); it.Next() {
    _ = it.Key()
    _ = it.Value()
}
it.Close()
db.NewReverseIterator(nil, nil)        // descending

snap, err := db.NewSnapshot()          // or db.SnapshotAt(seq)
v, err = snap.Get([]byte("k"))
sit := snap.NewIterator(nil, nil)
sit.Close()
snap.Release()

db.Flush()        // force the active memtable to an SST
db.CompactAll()   // whole-store compaction honoring live snapshots

// Diagnostics (read-only; report sequence numbers, never values):
db.VersionsOfKey([]byte("a")) // []Version{Where, File, Level, Seq, Deleted}
db.FileList()                 // SST names grouped by level
```

Errors are sentinels tested with `errors.Is`:

| Sentinel | Meaning |
| --- | --- |
| `errcore.ErrCorrupt` | damaged on-disk data that is not a torn tail |
| `errcore.ErrUnsupportedVersion` | a file's format version is newer than this build |
| `errcore.ErrNotFound` | no visible value for the key |
| `errcore.ErrNoSnapshot` | the requested sequence is not a usable snapshot point |
| `errcore.ErrNotExist` | a required file is missing |
| `errcore.ErrClosed` | use of a closed engine |

`ErrCorrupt` is a `*errcore.CorruptError` carrying `File`, `Offset` and a short
`Reason`. Error strings contain file names, sequence numbers and offsets; they
never contain key or value bytes.

## On-disk formats

### Write-ahead log (fixed by the task)

A record is an 8-byte header followed by a body:

- header: `uint32` body length, `uint32` CRC32 (IEEE) of the body, little endian
- body: `uint64` start sequence, uvarint entry count, then per entry:
  1-byte type (1 = write, 0 = delete), uvarint key length, key bytes, and for a
  write, uvarint value length, value bytes.

A record is one atomic batch. Entry `i` has sequence `start+i`; the next record
starts at `start+count`. The three fixed sample records encode and decode
byte-for-byte (`internal/wal/wal_test.go`):

```
seq 1  write k1=v1   1000000059a38ce801000000000000000101026b31027631
seq 2  delete k1     0d00000041bc1b8602000000000000000100026b31
seq 3  batch a=x,b=y 130000000504817a03000000000000000201016101780101620179
```

Concatenated they are 72 bytes; recovery yields max sequence 4.

### Torn tails

The log tail may be a torn write. All of the following are treated as an
incomplete tail and discarded on reopen, truncating the file to the end of the
last complete record:

- fewer than 8 bytes remain for a header;
- the header's declared body length exceeds the remaining bytes;
- the body's checksum fails and no bytes follow the record.

A checksum failure with bytes after the record cannot be a mid-write tear and
makes `Open` return `ErrCorrupt` without changing any file. With multiple log
files, only the newest (`wal.log`) may have a torn tail; a torn or corrupt older
numbered log (`wal.<startseq>.log`) is `ErrCorrupt`. Damage in the newest log's
middle (with records after it) is also `ErrCorrupt`.

Appending also tolerates a stray extra byte after a complete record (e.g. a
partially written header): the complete records are recovered and the stray
bytes are truncated away.

### SST files (implementation-defined)

```
magic    "LSMSST01"                                             8 bytes
version  uint32 little endian (currently 1)                     4 bytes
blocks   data blocks: uvarint count, then per entry
           uvarint key length, key, uint64 seq, 1-byte kind,
           and for a write: uvarint value length, value
index    uvarint block count, then per block:
           uvarint last-key length, last key, uint64 offset, uint32 length
footer   uint64 index offset, uint32 index length,
         uint64 min seq, uint64 max seq, uint64 entry count
crc      uint32 CRC32 (IEEE) over every preceding byte
```

Entries are sorted by user key ascending and, for one key, sequence descending.
A tombstone has kind 0 and an empty value. Blocks are about 4 KiB or 256 entries.
A damaged table is reported as `ErrCorrupt` (with its name and offset) on open; a
newer `version` is rejected with `ErrUnsupportedVersion` before any parsing.

### Manifest (implementation-defined)

```
magic    "LSMMANI\001"                                          8 bytes
version  uint32 little endian (currently 2)                     4 bytes
levels   uvarint level count, then per level:
           uvarint level number, uvarint file count,
           per file: uvarint name length, name,
                     uvarint min seq, uvarint max seq
lastSeq  uint64 little endian                                   (version 2+)
snapFloor uint64 little endian                                  (version 2+)
interior uvarint count, then each interior sequence as uvarint  (version 2+)
crc      uint32 CRC32 (IEEE) over every preceding byte
```

Level 0 is newest; deeper levels hold older data. `lastSeq` is the largest
sequence durable in an SST, `snapFloor` is the oldest sequence whose full version
history is still retained, and `interior` lists sequence numbers strictly inside
an atomic batch (never valid snapshot points).

The manifest is switched atomically: write `MANIFEST.tmp`, sync it, rename it
over `MANIFEST`, then sync the directory.

**Version 1 upgrade and its one-way consequence.** A version 1 manifest has no
`lastSeq`, `snapFloor` or `interior` fields. On read, `lastSeq` is taken as the
largest sequence among the listed SSTs, `snapFloor` is 0 and `interior` is empty;
the next update writes version 2. This build always writes version 2, so a
version 1 reader cannot read the upgraded manifest.

> **User-facing note.** Opening a store written by this build with an older
> version 1 build will fail with a version error. This forward-incompatible
> upgrade is accepted. Back up the directory before downgrading, or keep the
> store at version 1 by using a build that writes version 1.

## Recovery

`Open` validates the manifest and every referenced SST before touching any file.
A referenced SST that is missing or fails its checksum makes `Open` return
`ErrCorrupt` naming that file; no file is modified. Unreferenced SSTs are then
removed. Logs are replayed in sequence order; entries with sequence `<= lastSeq`
(already durable in an SST) are skipped. The newest log's torn tail is truncated.

**Flush ordering** (sequence of durable steps):

1. write the frozen memtable's SST and sync it;
2. record the SST plus the new durable sequence in the manifest (atomic rename);
3. rename the old log to a numbered name and open a fresh `wal.log`, then delete
   covered numbered logs.

A crash at any point recovers to the same visible state: the data is neither lost
nor duplicated and the sequence counter continues past the maximum. If step 2
fails, the new SST is an orphan cleaned up on the next open and the frozen
memtable is retained (readable in-process, and its records remain in the log), so
subsequent writes succeed or return a clear error and the data survives.

**Durability and `SyncWrites`.**

- `SyncWrites: true`: a write returns only after its log record is synced, so a
  crash loses none of the writes that returned.
- `SyncWrites: false`: recent writes may be lost, but recovery yields a prefix of
  the write history — a later key is never present while an earlier one is
  missing. (A multi-entry batch is recovered whole or not at all, because a batch
  is a single log record.)

## Reads, snapshots and compaction

Reads and iterators work in key byte order. Iterators take a half-open
`[lower, upper)` range (nil bounds are unbounded) and fix their view at creation:
later writes and compactions do not change what they return. A file replaced by
compaction is deleted only after the last iterator or snapshot referencing it is
released (verified through the in-memory filesystem's delete log).

A batch is atomic to readers. The whole batch is logged before any of it enters
the memtable, and the visible sequence advances once to the batch's last entry.
So a snapshot taken while a batch is being installed sees either all of it or none
of it, and its sequence is always a full batch boundary. For a batch at sequences
3 and 4, a snapshot at 3 is impossible (`ErrNoSnapshot`) and the snapshot after the
batch is at 4.

A key written twice in one batch keeps both entries with increasing sequences;
reads use the later one. Deleting a never-written key still writes a tombstone
(and flushes it), because a lower level may hold an older version.

`SnapshotAt(seq)` accepts the latest view, any committed batch boundary at or
above the retained floor, and rejects interior sequences and sequences below the
floor with `ErrNoSnapshot`. The floor rises when compaction collapses history: if
compaction runs with no live snapshot, only the newest version per key survives,
so older views can no longer be served exactly and are rejected instead of
returning a wrong answer.

### Version retention

Compaction keeps, for each user key:

- the newest version;
- every version newer than the oldest live snapshot;
- among versions at or below the oldest live snapshot, only the newest.

A tombstone is discarded only when all three hold: the output is in the deepest
populated level, no lower level holds any version of the key, and no live snapshot
is older than the tombstone's sequence.

The task's example: `a` written with value 1 at seq 1, value 2 at seq 2, deleted
at seq 3; `b` written at seq 4; a snapshot at seq 2; then whole-store compaction.
Afterwards `a` has two versions on disk, seq 2 and seq 3; the snapshot reads 2;
the latest view cannot see `a`. After the snapshot is released, a second
compaction removes every version of `a`, leaving only `b`. This is checked by
`TestSnapshotCompactionExample` using `VersionsOfKey`.

### Compaction policy and its alternative

**Chosen: leveled by size.** Level 0 holds flush outputs and may overlap; it is
compacted as a whole into level 1 once it reaches `L0CompactionFiles`. A deeper
level is compacted when its size exceeds `BaseLevelSize * multiplier^(level-1)`:
one file is merged with the key-overlapping files of the next level, and the
result is written there. Levels above 0 keep disjoint key ranges, so a read
touches at most one file per level.

**Alternative: size-tiered.** Group files of similar size and rewrite each group
together into the next level. It is cheap per byte but keeps several overlapping
runs alive at every level. Under repeated overwrites of the same key set, every
flush forms a run that overlaps all older runs. The newest version of a hot key
then sits at the top of a stack of runs whose height grows with the number of
flushes, so read amplification grows without bound (a lookup must consult every
run). Space amplification also grows because space is reclaimed only after several
similar-sized runs merge, and merging waits for enough runs to accumulate. This is
where size-tiered compaction loses control first: unbounded read and space
amplification on a hot, overwritten key set, even though its per-byte write cost
is lower. Leveled compaction bounds per-level overlap at the cost of higher write
amplification.

## Crash-simulation filesystem

`internal/fsmem` implements `FS` in memory. `Crash(unsyncedPrefix)` keeps only
each file's synced bytes plus up to `unsyncedPrefix` unsynced bytes, and rolls the
directory back to the state at the last `SyncDir`: creates, renames (including
overwrites) and deletes not followed by a directory sync are undone, restoring
the prior directory entries and file contents. `InjectWriteError(name)` makes the
next write or truncate fail, used to test flush error handling.

## Package layout

```
db.go, read.go, snapshot.go, compact.go, diag.go, memtable.go   engine
internal/wal        fixed write-ahead log format, torn-tail rules
internal/sst        sorted-string-table format
internal/manifest   versioned file-set manifest
internal/fsmem      injectable in-memory filesystem with crash simulation
internal/errcore    shared sentinel and structured errors
```
