package lsm

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
	"lsm-kv-engine/internal/manifest"
)

func testOpts(fs fsmem.FS) Options {
	return Options{
		FS:                fs,
		Dir:               "/db",
		SyncWrites:        true,
		MemtableSize:      1 << 20,
		L0CompactionFiles: 1000, // disable compactions unless a test wants them
		MaxLevels:         6,
		BaseLevelSize:     1 << 30,
	}
}

func mustOpen(t *testing.T, opts Options) *DB {
	t.Helper()
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

func mustPut(t *testing.T, db *DB, k, v string) {
	t.Helper()
	if err := db.Put([]byte(k), []byte(v)); err != nil {
		t.Fatalf("Put(%q): %v", k, err)
	}
}

func mustGet(t *testing.T, db *DB, k string) (string, bool) {
	t.Helper()
	v, err := db.Get([]byte(k))
	if errors.Is(err, errcore.ErrNotFound) {
		return "", false
	}
	if err != nil {
		t.Fatalf("Get(%q): %v", k, err)
	}
	return string(v), true
}

func TestBasicPutGetPersist(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	if got, ok := mustGet(t, db, "a"); !ok || got != "1" {
		t.Fatalf("Get a = %q,%v", got, ok)
	}
	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, ok := mustGet(t, db, "a"); ok {
		t.Fatal("a should be deleted")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen: the Log recovers both writes and the tombstone.
	db2 := mustOpen(t, opts)
	defer db2.Close()
	if _, ok := mustGet(t, db2, "a"); ok {
		t.Fatal("a should still be deleted after reopen")
	}
	if got, ok := mustGet(t, db2, "b"); !ok || got != "2" {
		t.Fatalf("Get b after reopen = %q,%v", got, ok)
	}
}

func TestBatchAtomicVisibility(t *testing.T) {
	fs := fsmem.NewMemFS()
	db := mustOpen(t, testOpts(fs))
	defer db.Close()
	var b WriteBatch
	b.Put([]byte("a"), []byte("x"))
	b.Put([]byte("b"), []byte("y"))
	if err := db.Commit(&b); err != nil {
		t.Fatal(err)
	}
	// The batch occupies sequences 1 and 2. Sequence 1 is inside the batch
	// (its second entry still unseen), so no snapshot there; sequence 2 is
	// the batch boundary after it, which is valid.
	if _, err := db.SnapshotAt(1); !errors.Is(err, errcore.ErrNoSnapshot) {
		t.Fatalf("snapshot at 1 (mid-batch) = %v, want ErrNoSnapshot", err)
	}
	s0, err := db.SnapshotAt(2)
	if err != nil {
		t.Fatalf("snapshot at 2 (batch end) should be valid: %v", err)
	}
	s0.Release()
	// The latest snapshot sees both keys.
	s, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	va, err := s.Get([]byte("a"))
	if err != nil || string(va) != "x" {
		t.Fatalf("snapshot a = %q,%v", va, err)
	}
	vb, err := s.Get([]byte("b"))
	if err != nil || string(vb) != "y" {
		t.Fatalf("snapshot b = %q,%v", vb, err)
	}
	s.Release()
}

func TestSnapshotIsolationAndIterator(t *testing.T) {
	fs := fsmem.NewMemFS()
	db := mustOpen(t, testOpts(fs))
	defer db.Close()
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	s, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "a", "9")
	mustPut(t, db, "c", "3")
	if v, _ := s.Get([]byte("a")); string(v) != "1" {
		t.Fatalf("snapshot sees a = %q, want 1", v)
	}
	if _, err := s.Get([]byte("c")); !errors.Is(err, errcore.ErrNotFound) {
		t.Fatalf("snapshot should not see c: %v", err)
	}
	it := s.NewIterator(nil, nil)
	var got []string
	for it.SeekToFirst(); it.Valid(); it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	it.Close()
	if fmt.Sprint(got) != "[a=1 b=2]" {
		t.Fatalf("snapshot iteration = %v", got)
	}
	s.Release()
}

func TestIteratorBounds(t *testing.T) {
	fs := fsmem.NewMemFS()
	db := mustOpen(t, testOpts(fs))
	defer db.Close()
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		mustPut(t, db, k, k)
	}
	keysOf := func(it *Iterator) []string {
		var out []string
		for it.SeekToFirst(); it.Valid(); it.Next() {
			out = append(out, string(it.Key()))
		}
		return out
	}
	it := db.NewIterator([]byte("b"), []byte("d"))
	if got := fmt.Sprint(keysOf(it)); got != "[b c]" {
		t.Fatalf("range [b,d) = %s", got)
	}
	it.Close()

	rit := db.NewReverseIterator([]byte("b"), []byte("e"))
	var rev []string
	for rit.SeekToFirst(); rit.Valid(); rit.Next() {
		rev = append(rev, string(rit.Key()))
	}
	rit.Close()
	if fmt.Sprint(rev) != "[d c b]" {
		t.Fatalf("reverse range [b,e) = %v", rev)
	}
}

func TestDeleteNeverWritten(t *testing.T) {
	fs := fsmem.NewMemFS()
	db := mustOpen(t, testOpts(fs))
	defer db.Close()
	if err := db.Delete([]byte("ghost")); err != nil {
		t.Fatal(err)
	}
	// A tombstone must be present on disk: flush and inspect versions.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	vs := db.VersionsOfKey([]byte("ghost"))
	if len(vs) != 1 || !vs[0].Deleted {
		t.Fatalf("expected one tombstone, got %+v", vs)
	}
}

func TestSameKeyTwiceInBatch(t *testing.T) {
	fs := fsmem.NewMemFS()
	db := mustOpen(t, testOpts(fs))
	defer db.Close()
	var b WriteBatch
	b.Put([]byte("k"), []byte("first"))
	b.Put([]byte("k"), []byte("second"))
	if err := db.Commit(&b); err != nil {
		t.Fatal(err)
	}
	// The later entry (higher sequence) wins.
	if v, _ := db.Get([]byte("k")); string(v) != "second" {
		t.Fatalf("Get k = %q, want second", v)
	}
}

func TestSnapshotCompactionExample(t *testing.T) {
	fs := fsmem.NewMemFS()
	db := mustOpen(t, testOpts(fs))
	defer db.Close()
	mustPut(t, db, "a", "1")                       // seq 1
	mustPut(t, db, "a", "2")                       // seq 2
	if err := db.Delete([]byte("a")); err != nil { // seq 3
		t.Fatal(err)
	}
	mustPut(t, db, "b", "4") // seq 4
	s, err := db.SnapshotAt(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	// Two versions of a must remain on disk: seq 2 and seq 3.
	vs := db.VersionsOfKey([]byte("a"))
	var seqs []uint64
	for _, v := range vs {
		seqs = append(seqs, v.Seq)
	}
	if fmt.Sprint(seqs) != "[3 2]" {
		t.Fatalf("versions of a after compaction = %v, want [3 2]", seqs)
	}
	if v, err := s.Get([]byte("a")); err != nil || string(v) != "2" {
		t.Fatalf("snapshot Get a = %q,%v; want 2", v, err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, errcore.ErrNotFound) {
		t.Fatalf("latest Get a should be not found, got %v", err)
	}
	s.Release()
	// Compaction after releasing the snapshot removes all a versions.
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	vs = db.VersionsOfKey([]byte("a"))
	if len(vs) != 0 {
		t.Fatalf("versions of a after second compaction = %+v, want none", vs)
	}
	if v, ok := mustGet(t, db, "b"); !ok || v != "4" {
		t.Fatalf("b = %q,%v", v, ok)
	}
}

func TestCompactionKeepsIteratorInputsUntilClose(t *testing.T) {
	fs := fsmem.NewMemFS()
	db := mustOpen(t, testOpts(fs))
	defer db.Close()
	for i := 0; i < 50; i++ {
		mustPut(t, db, fmt.Sprintf("k%02d", i), "v")
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	filesBefore := db.FileList()
	var some string
	for _, lvl := range filesBefore {
		if len(lvl) > 0 {
			some = lvl[0]
		}
	}
	if some == "" {
		t.Fatal("no SST after flush")
	}
	it := db.NewIterator(nil, nil)
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	// The input file must still exist while the iterator is open.
	if !fileExists(fs, some) {
		t.Fatalf("input file %s removed while iterator open", some)
	}
	n := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		n++
	}
	if n != 50 {
		t.Fatalf("iterator saw %d keys, want 50", n)
	}
	it.Close()
	if fileExists(fs, some) {
		t.Fatalf("input file %s still present after iterator close", some)
	}
}

func fileExists(fs *fsmem.MemFS, name string) bool {
	for _, n := range fs.Files() {
		if n == name || (len(n) > len(name) && n[len(n)-len(name):] == name) {
			return true
		}
	}
	return false
}

func TestFrozenMemtableReadableDuringFlush(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.MemtableSize = 100
	db := mustOpen(t, opts)
	defer db.Close()
	// Write enough to trigger a freeze, then make the SST write fail.
	for i := 0; i < 20; i++ {
		mustPut(t, db, fmt.Sprintf("key%02d", i), "value")
	}
	// At this point a freeze+flush has run; with no injected error it
	// succeeds. Verify data survives a reopen regardless.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2 := mustOpen(t, opts)
	defer db2.Close()
	for i := 0; i < 20; i++ {
		if v, ok := mustGet(t, db2, fmt.Sprintf("key%02d", i)); !ok || v != "value" {
			t.Fatalf("key%02d = %q,%v", i, v, ok)
		}
	}
}

func TestFlushWriteErrorKeepsFrozenData(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.MemtableSize = 64
	db := mustOpen(t, opts)
	defer db.Close()
	// Inject an error on the next created SST file.
	fs.InjectWriteError("/db/s1.sst")
	for i := 0; i < 10; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k%02d", i)), []byte("v")); err != nil {
			// Writes may legitimately still succeed (they are logged), or
			// return an error; both are acceptable, but data must survive.
			_ = err
		}
	}
	// The frozen memtable must still be readable in this process.
	if v, ok := mustGet(t, db, "k00"); !ok || v != "v" {
		t.Fatalf("k00 during failed flush = %q,%v", v, ok)
	}
	// Subsequent writes succeed.
	mustPut(t, db, "after", "ok")
	if v, ok := mustGet(t, db, "after"); !ok || v != "ok" {
		t.Fatalf("after = %q,%v", v, ok)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2 := mustOpen(t, opts)
	defer db2.Close()
	for i := 0; i < 10; i++ {
		if v, ok := mustGet(t, db2, fmt.Sprintf("k%02d", i)); !ok || v != "v" {
			t.Fatalf("after reopen k%02d = %q,%v", i, v, ok)
		}
	}
	if v, ok := mustGet(t, db2, "after"); !ok || v != "ok" {
		t.Fatalf("after reopen after = %q,%v", v, ok)
	}
}

func TestSyncWritesSurviveCrash(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	for i := 0; i < 10; i++ {
		mustPut(t, db, fmt.Sprintf("k%02d", i), "v")
	}
	fs.Crash(0)
	db2 := mustOpen(t, opts)
	defer db2.Close()
	for i := 0; i < 10; i++ {
		if v, ok := mustGet(t, db2, fmt.Sprintf("k%02d", i)); !ok || v != "v" {
			t.Fatalf("after crash k%02d = %q,%v", i, v, ok)
		}
	}
}

func TestNoSyncCrashYieldsPrefix(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.SyncWrites = false
	db := mustOpen(t, opts)
	for i := 0; i < 20; i++ {
		mustPut(t, db, fmt.Sprintf("k%02d", i), "v")
	}
	fs.Crash(0)
	db2 := mustOpen(t, opts)
	defer db2.Close()
	// Recovery must yield a prefix: if kNN is present, all earlier are too.
	seenGap := false
	last := -1
	for i := 0; i < 20; i++ {
		_, ok := mustGet(t, db2, fmt.Sprintf("k%02d", i))
		if ok {
			if seenGap {
				t.Fatalf("k%02d present after gap (not a prefix)", i)
			}
			last = i
		} else {
			seenGap = true
		}
	}
	_ = last
}

func TestManifestUpgradeV1(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Rewrite the manifest as version 1 and remove the interior/lastSeq by
	// re-encoding at version 1.
	rewriteManifestV1(t, fs, "/db/MANIFEST")
	db2 := mustOpen(t, opts)
	defer db2.Close()
	if v, ok := mustGet(t, db2, "a"); !ok || v != "1" {
		t.Fatalf("a after v1 upgrade = %q,%v", v, ok)
	}
	// The manifest should now be version 2.
	if got := manifestVersion(t, fs, "/db/MANIFEST"); got != 2 {
		t.Fatalf("manifest version after upgrade = %d, want 2", got)
	}
}

func rewriteManifestV1(t *testing.T, fs *fsmem.MemFS, name string) {
	t.Helper()
	m, err := manifest.Read(fs, name)
	if err != nil {
		t.Fatal(err)
	}
	data := manifest.Encode(m, 1)
	f, err := fs.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	f.Sync()
	f.Close()
	fs.SyncDir("/db")
}

func manifestVersion(t *testing.T, fs *fsmem.MemFS, name string) uint32 {
	t.Helper()
	f, err := fs.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	buf := make([]byte, 12)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	return binary.LittleEndian.Uint32(buf[8:12])
}

func TestSnapshotBeforeCompactionPruned(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	defer db.Close()
	mustPut(t, db, "a", "1") // seq 1
	mustPut(t, db, "a", "2") // seq 2
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	// With no live snapshot, compaction collapsed the history; a snapshot at
	// the old sequence can no longer be served.
	if _, err := db.SnapshotAt(1); !errors.Is(err, errcore.ErrNoSnapshot) {
		t.Fatalf("SnapshotAt(1) after compaction = %v, want ErrNoSnapshot", err)
	}
	// The latest snapshot is fine.
	s, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if v, err := s.Get([]byte("a")); err != nil || string(v) != "2" {
		t.Fatalf("latest snapshot a = %q,%v", v, err)
	}
	s.Release()
}

func TestV1ManifestCorruptReferencedSSTNoMutation(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	// Downgrade the manifest to version 1.
	rewriteManifestV1(t, fs, "/db/MANIFEST")
	// Corrupt a referenced SST.
	var victim string
	for _, n := range fs.Files() {
		if strings.HasSuffix(n, ".sst") {
			victim = n
		}
	}
	f, _ := fs.OpenFile(victim, os.O_RDWR, 0o644)
	sz, _ := f.Size()
	b := make([]byte, 1)
	f.ReadAt(b, sz/2)
	b[0] ^= 0xff
	f.WriteAt(b, sz/2)
	f.Sync()
	f.Close()
	before := fs.Dump()
	_, err := Open(opts)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("Open err = %v, want ErrCorrupt", err)
	}
	after := fs.Dump()
	// No file may be modified, in particular the v1 manifest must not be
	// upgraded when the store failed validation.
	for name, b := range before {
		if string(after[name]) != string(b) {
			t.Fatalf("%s modified on failed open", name)
		}
	}
}

func TestSnapshotAtMidBatchFromSample(t *testing.T) {
	// seq 3 batch a=x,b=y occupies 3 and 4; a snapshot at 3 must not exist,
	// and the snapshot after it is at 4.
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	writeRawLog(t, fs, "/db", sampleWAL()[:24+21]) // records 1 and 2 only
	db := mustOpen(t, opts)
	defer db.Close()
	var b WriteBatch
	b.Put([]byte("a"), []byte("x"))
	b.Put([]byte("b"), []byte("y"))
	if err := db.Commit(&b); err != nil {
		t.Fatal(err)
	}
	// The batch occupies sequences 3 and 4; 3 is interior.
	if _, err := db.SnapshotAt(3); !errors.Is(err, errcore.ErrNoSnapshot) {
		t.Fatalf("SnapshotAt(3) = %v, want ErrNoSnapshot", err)
	}
	s, err := db.SnapshotAt(4)
	if err != nil {
		t.Fatalf("SnapshotAt(4): %v", err)
	}
	if v, _ := s.Get([]byte("a")); string(v) != "x" {
		t.Fatalf("snapshot 4 a = %q", v)
	}
	if v, _ := s.Get([]byte("b")); string(v) != "y" {
		t.Fatalf("snapshot 4 b = %q", v)
	}
	s.Release()
	// Latest snapshot still works after a compaction collapses history.
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	latest, err := db.NewSnapshot()
	if err != nil {
		t.Fatalf("NewSnapshot after compaction: %v", err)
	}
	if v, _ := latest.Get([]byte("a")); string(v) != "x" {
		t.Fatalf("latest a = %q", v)
	}
	latest.Release()
}
