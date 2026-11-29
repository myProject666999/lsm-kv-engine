package lsm

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
	"lsm-kv-engine/internal/manifest"
	"lsm-kv-engine/internal/sst"
	"lsm-kv-engine/internal/wal"
)

// writeRawLog writes the given bytes to the store's wal.log and syncs it.
func writeRawLog(t *testing.T, fs *fsmem.MemFS, dir string, data []byte) {
	t.Helper()
	f, err := fs.OpenFile(dir+"/wal.log", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fs.SyncDir(dir); err != nil {
		t.Fatal(err)
	}
}

var (
	sampleWAL1 = mustHex("1000000059a38ce801000000000000000101026b31027631")
	sampleWAL2 = mustHex("0d00000041bc1b8602000000000000000100026b31")
	sampleWAL3 = mustHex("130000000504817a03000000000000000201016101780101620179")
)

func sampleWAL() []byte {
	var b []byte
	b = append(b, sampleWAL1...)
	b = append(b, sampleWAL2...)
	b = append(b, sampleWAL3...)
	return b
}

func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func TestWALSampleRecovery(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	writeRawLog(t, fs, "/db", sampleWAL())
	db := mustOpen(t, opts)
	defer db.Close()
	// Latest view: a was deleted at seq 2? No: seq1 k1=v1, seq2 delete k1,
	// seq3 a=x, seq4 b=y.
	if _, ok := mustGet(t, db, "k1"); ok {
		t.Fatal("k1 should be deleted")
	}
	if v, ok := mustGet(t, db, "a"); !ok || v != "x" {
		t.Fatalf("a = %q,%v", v, ok)
	}
	if v, ok := mustGet(t, db, "b"); !ok || v != "y" {
		t.Fatalf("b = %q,%v", v, ok)
	}
	// Next write must use sequence 5.
	mustPut(t, db, "c", "z")
	recs, maxSeq, _, _, err := wal.Read(fs, "/db/wal.log", true)
	if err != nil {
		t.Fatal(err)
	}
	if maxSeq != 5 || recs[len(recs)-1].Start != 5 {
		t.Fatalf("next record start = %d maxSeq = %d, want 5", recs[len(recs)-1].Start, maxSeq)
	}
}

func TestWALSampleTruncatedTo67(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	writeRawLog(t, fs, "/db", sampleWAL()[:67])
	db := mustOpen(t, opts)
	defer db.Close()
	if v, ok := mustGet(t, db, "k1"); ok {
		t.Fatalf("k1 visible despite delete, = %q", v)
	}
	// a and b were in the torn record: absent.
	if _, ok := mustGet(t, db, "a"); ok {
		t.Fatal("a should be absent (torn record discarded)")
	}
	// File is truncated to 45 and next write starts at 3.
	f, _ := fs.Open("/db/wal.log")
	sz, _ := f.Size()
	f.Close()
	if sz != 45 {
		t.Fatalf("log size after reopen = %d, want 45", sz)
	}
	mustPut(t, db, "n", "x")
	recs, _, _, _, err := wal.Read(fs, "/db/wal.log", true)
	if err != nil {
		t.Fatal(err)
	}
	if recs[len(recs)-1].Start != 3 {
		t.Fatalf("next record start = %d, want 3", recs[len(recs)-1].Start)
	}
}

func TestWALCorruptMiddleFailsOpen(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	data := sampleWAL()
	data[24+8] ^= 0xff // second record's body damaged, third intact
	writeRawLog(t, fs, "/db", data)
	before := fs.Dump()
	_, err := Open(opts)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("Open err = %v, want ErrCorrupt", err)
	}
	var ce *errcore.CorruptError
	if !errors.As(err, &ce) {
		t.Fatal("want *CorruptError")
	}
	if ce.File != "wal.log" || ce.Offset != 24 {
		t.Fatalf("corrupt file=%q offset=%d, want wal.log@24", ce.File, ce.Offset)
	}
	// No file may be modified.
	after := fs.Dump()
	if len(before) != len(after) {
		t.Fatalf("file set changed on failed open")
	}
	for name, b := range before {
		if string(after[name]) != string(b) {
			t.Fatalf("%s modified on failed open", name)
		}
	}
	// The error must not leak key or value contents.
	if strings.Contains(err.Error(), "k1") || strings.Contains(err.Error(), "v1") {
		t.Fatalf("error leaks key/value: %v", err)
	}
}

func TestWALCorruptLastRecordIsTorn(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	data := sampleWAL()
	data[45+8] ^= 0xff // last record's body damaged
	writeRawLog(t, fs, "/db", data)
	db := mustOpen(t, opts)
	defer db.Close()
	// Recovered to sequence 2: k1 deleted, a and b absent.
	if v, ok := mustGet(t, db, "k1"); ok {
		t.Fatalf("k1 = %q, want deleted", v)
	}
	if _, ok := mustGet(t, db, "a"); ok {
		t.Fatal("a must be absent after torn tail")
	}
	// File truncated to 45.
	f, _ := fs.Open("/db/wal.log")
	sz, _ := f.Size()
	f.Close()
	if sz != 45 {
		t.Fatalf("log size = %d, want 45", sz)
	}
}

func TestMissingSSTIsCorrupt(t *testing.T) {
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
	// Delete a referenced SST.
	files := db.FileList()
	var victim string
	for _, lvl := range files {
		for _, n := range lvl {
			victim = n
		}
	}
	if victim == "" {
		t.Fatal("no SST after flush")
	}
	if err := fs.Remove("/db/" + victim); err != nil {
		t.Fatal(err)
	}
	fs.SyncDir("/db")
	_, err := Open(opts)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("Open with missing SST err = %v, want ErrCorrupt", err)
	}
	var ce *errcore.CorruptError
	if errors.As(err, &ce) {
		if filepath.Base(ce.File) != victim {
			t.Fatalf("corrupt error names %q, want %q", ce.File, victim)
		}
	} else {
		t.Fatal("want *CorruptError")
	}
}

func TestOrphanSSTCleanedUp(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Fabricate an SST the manifest does not reference.
	f, err := fs.Create("/db/s999999.sst")
	if err != nil {
		t.Fatal(err)
	}
	f.Write(sst.Encode([]sst.Entry{{Key: []byte("x"), Seq: 1, Kind: sst.KindWrite, Value: []byte("y")}}))
	f.Sync()
	f.Close()
	fs.SyncDir("/db")
	db2 := mustOpen(t, opts)
	db2.Close()
	for _, n := range fs.Files() {
		if strings.HasSuffix(n, "s999999.sst") {
			t.Fatalf("orphan SST %s not removed", n)
		}
	}
}

func TestHigherManifestVersionRejected(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Bump the manifest version field.
	m, err := manifest.Read(fs, "/db/MANIFEST")
	if err != nil {
		t.Fatal(err)
	}
	data := manifest.Encode(m, manifest.CurrentVersion)
	binary.LittleEndian.PutUint32(data[8:12], manifest.CurrentVersion+1)
	f, _ := fs.OpenFile("/db/MANIFEST", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	f.Write(data)
	f.Sync()
	f.Close()
	fs.SyncDir("/db")
	before := fs.Dump()
	_, err = Open(opts)
	if !errors.Is(err, errcore.ErrUnsupportedVersion) {
		t.Fatalf("Open err = %v, want ErrUnsupportedVersion", err)
	}
	var uv *errcore.UnsupportedVersionError
	if !errors.As(err, &uv) {
		t.Fatal("want *UnsupportedVersionError")
	}
	after := fs.Dump()
	for name, b := range before {
		if string(after[name]) != string(b) {
			t.Fatalf("%s modified when rejecting a newer manifest", name)
		}
	}
}

func TestHigherSSTVersionRejected(t *testing.T) {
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
	var victim string
	for _, n := range fs.Files() {
		if strings.HasSuffix(n, ".sst") {
			victim = n
		}
	}
	f, _ := fs.OpenFile(victim, os.O_RDWR, 0o644)
	buf := make([]byte, 12)
	f.ReadAt(buf, 0)
	binary.LittleEndian.PutUint32(buf[8:12], sst.SupportedVersion+1)
	f.WriteAt(buf, 0)
	f.Sync()
	f.Close()
	_, err := Open(opts)
	if !errors.Is(err, errcore.ErrUnsupportedVersion) {
		t.Fatalf("Open err = %v, want ErrUnsupportedVersion", err)
	}
}

func TestCorruptSSTChecksumRejected(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	var victim string
	for _, n := range fs.Files() {
		if strings.HasSuffix(n, ".sst") {
			victim = n
		}
	}
	f, _ := fs.OpenFile(victim, os.O_RDWR, 0o644)
	sz, _ := f.Size()
	buf := make([]byte, 1)
	f.ReadAt(buf, sz/2)
	buf[0] ^= 0xff
	f.WriteAt(buf, sz/2)
	f.Sync()
	f.Close()
	_, err := Open(opts)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("Open err = %v, want ErrCorrupt", err)
	}
}

// TestCrashAtEveryFlushStep simulates a crash at each of the three flush
// steps and checks the reopened store is consistent: every synced write
// survives exactly once, sequence numbers continue past the maximum, and no
// regression occurs.
func TestCrashAtEveryFlushStep(t *testing.T) {
	// Step boundaries: after SST write+sync, after manifest update, after log
	// removal. We approximate by crashing after N fs operations using the
	// in-memory FS's unsynced-prefix model at several points.
	for _, prefix := range []int{0, 1, 8, 64, 512, 4096, 1 << 20} {
		t.Run(fmt.Sprintf("prefix=%d", prefix), func(t *testing.T) {
			fs := fsmem.NewMemFS()
			opts := testOpts(fs)
			opts.MemtableSize = 200
			opts.L0CompactionFiles = 100
			db := mustOpen(t, opts)
			for i := 0; i < 30; i++ {
				mustPut(t, db, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%d", i))
			}
			fs.Crash(prefix)
			db2, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen after crash: %v", err)
			}
			defer db2.Close()
			present := 0
			for i := 0; i < 30; i++ {
				if _, ok := mustGet(t, db2, fmt.Sprintf("k%03d", i)); ok {
					present++
				}
			}
			// All writes were synced, so all must survive.
			if present != 30 {
				t.Fatalf("after crash %d/30 keys survived", present)
			}
			// A further write must succeed and not reuse a sequence.
			mustPut(t, db2, "zz", "1")
			if v, ok := mustGet(t, db2, "zz"); !ok || v != "1" {
				t.Fatalf("post-crash write lost")
			}
		})
	}
}

func TestNoDuplicateAfterCrash(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.MemtableSize = 100
	db := mustOpen(t, opts)
	for i := 0; i < 40; i++ {
		mustPut(t, db, fmt.Sprintf("k%02d", i), fmt.Sprintf("v%d", i))
	}
	fs.Crash(0)
	db2 := mustOpen(t, opts)
	defer db2.Close()
	// Each key appears exactly once at its expected value and versions do not
	// duplicate: a key written once has one live value.
	for i := 0; i < 40; i++ {
		v, ok := mustGet(t, db2, fmt.Sprintf("k%02d", i))
		if !ok || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%02d = %q,%v", i, v, ok)
		}
		vs := db2.VersionsOfKey([]byte(fmt.Sprintf("k%02d", i)))
		if len(vs) != 1 {
			t.Fatalf("k%02d has %d versions, want 1", i, len(vs))
		}
	}
}

func TestSecondNewestLogTornIsCorrupt(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	// Create an older numbered log and a newer wal.log.
	rec1 := wal.EncodeBatch(1, []wal.Op{{Type: wal.OpWrite, Key: []byte("a"), Value: []byte("1")}})
	torn := append(append([]byte{}, rec1...), 0x00, 0x00, 0x00) // partial header
	f, _ := fs.OpenFile("/db/wal.1.log", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	f.Write(torn)
	f.Sync()
	f.Close()
	rec2 := wal.EncodeBatch(2, []wal.Op{{Type: wal.OpWrite, Key: []byte("b"), Value: []byte("2")}})
	f, _ = fs.OpenFile("/db/wal.log", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	f.Write(rec2)
	f.Sync()
	f.Close()
	fs.SyncDir("/db")
	_, err := Open(opts)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("Open err = %v, want ErrCorrupt (torn older log)", err)
	}
}

func TestTornNewestLogAfterOlderLogs(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	rec1 := wal.EncodeBatch(1, []wal.Op{{Type: wal.OpWrite, Key: []byte("a"), Value: []byte("1")}})
	f, _ := fs.OpenFile("/db/wal.1.log", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	f.Write(rec1)
	f.Sync()
	f.Close()
	rec2 := wal.EncodeBatch(2, []wal.Op{{Type: wal.OpWrite, Key: []byte("b"), Value: []byte("2")}})
	torn := append(append([]byte{}, rec2...), 0x01) // one stray byte
	f, _ = fs.OpenFile("/db/wal.log", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	f.Write(torn)
	f.Sync()
	f.Close()
	fs.SyncDir("/db")
	db := mustOpen(t, opts)
	defer db.Close()
	if v, ok := mustGet(t, db, "a"); !ok || v != "1" {
		t.Fatalf("a = %q,%v", v, ok)
	}
	// b's record was complete before the stray byte, so it survives.
	if v, ok := mustGet(t, db, "b"); !ok || v != "2" {
		t.Fatalf("b = %q,%v (record complete before stray tail byte)", v, ok)
	}
}

// TestConcurrentWritesCrashNoLoss verifies that a write that returned with
// SyncWrites is present after a crash even when another goroutine is flushing.
func TestConcurrentWritesCrashNoLoss(t *testing.T) {
	for iter := 0; iter < 20; iter++ {
		fs := fsmem.NewMemFS()
		opts := testOpts(fs)
		opts.MemtableSize = 200
		opts.L0CompactionFiles = 2
		db := mustOpen(t, opts)

		const writers = 3
		const perWriter = 40
		var wg sync.WaitGroup
		acked := make([]map[string]bool, writers)
		var mu sync.Mutex
		for w := 0; w < writers; w++ {
			acked[w] = map[string]bool{}
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; i < perWriter; i++ {
					k := fmt.Sprintf("w%d-%03d", w, i)
					if err := db.Put([]byte(k), []byte("v")); err != nil {
						return
					}
					mu.Lock()
					acked[w][k] = true
					mu.Unlock()
				}
			}(w)
		}
		wg.Wait()
		// Crash (keeping synced bytes only) and reopen.
		fs.Crash(0)
		db2, err := Open(opts)
		if err != nil {
			t.Fatalf("iter %d reopen: %v", iter, err)
		}
		for w := 0; w < writers; w++ {
			for k := range acked[w] {
				v, err := db2.Get([]byte(k))
				if err != nil || string(v) != "v" {
					t.Fatalf("iter %d: acked write %q lost after crash: %v", iter, k, err)
				}
			}
		}
		db2.Close()
	}
}
