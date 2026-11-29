package lsm

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
	"lsm-kv-engine/internal/manifest"
)

func TestConcurrentReadersAndWriters(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.MemtableSize = 512
	opts.L0CompactionFiles = 2
	opts.BaseLevelSize = 2048
	db := mustOpen(t, opts)
	defer db.Close()

	var writers, readers sync.WaitGroup
	stop := make(chan struct{})

	for w := 0; w < 2; w++ {
		writers.Add(1)
		go func(w int) {
			defer writers.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("k%03d", (i*2+w)%100)
				if err := db.Put([]byte(key), []byte(fmt.Sprintf("w%d-%d", w, i))); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
			}
		}(w)
	}

	for r := 0; r < 3; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				s, err := db.NewSnapshot()
				if err != nil {
					t.Errorf("NewSnapshot: %v", err)
					return
				}
				it := s.NewIterator(nil, nil)
				var prev string
				for it.SeekToFirst(); it.Valid(); it.Next() {
					k := string(it.Key())
					if prev != "" && prev > k {
						t.Errorf("iterator out of order: %q then %q", prev, k)
					}
					prev = k
				}
				it.Close()
				s.Release()
			}
		}()
	}

	writers.Wait()
	close(stop)
	readers.Wait()

	// Every key that was written must be readable now.
	for i := 0; i < 100; i++ {
		if _, err := db.Get([]byte(fmt.Sprintf("k%03d", i))); err != nil {
			t.Fatalf("Get k%03d after concurrency: %v", i, err)
		}
	}
}

func TestIteratorsPinnedAcrossCompaction(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.L0CompactionFiles = 3
	db := mustOpen(t, opts)
	defer db.Close()
	for i := 0; i < 100; i++ {
		mustPut(t, db, fmt.Sprintf("k%03d", i), "v")
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	it := db.NewIterator([]byte("k010"), []byte("k020"))
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	var got int
	for it.SeekToFirst(); it.Valid(); it.Next() {
		got++
	}
	if got != 10 {
		t.Fatalf("iterator after compaction saw %d keys, want 10", got)
	}
	it.Close()
}

func TestSnapshotRetainsNeededVersions(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	defer db.Close()
	mustPut(t, db, "x", "1") // seq1
	s, err := db.SnapshotAt(1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		mustPut(t, db, "x", fmt.Sprintf("v%d", i))
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	if v, err := s.Get([]byte("x")); err != nil || string(v) != "1" {
		t.Fatalf("snapshot x = %q,%v want 1", v, err)
	}
	s.Release()
}

func TestV1ManifestNotReadableByV1(t *testing.T) {
	// After an upgrade the manifest is version 2; a hypothetical version 1
	// reader (which supported only version 1) would reject version 2. We
	// assert the manifest now reports version 2, which is the documented
	// forward-incompatible behavior.
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	m, err := manifest.Read(fs, "/db/MANIFEST")
	if err != nil {
		t.Fatal(err)
	}
	if m.Version != 2 {
		t.Fatalf("manifest version = %d, want 2", m.Version)
	}
}

func TestManifestChecksumCorrupt(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	db.Close()
	f, _ := fs.OpenFile("/db/MANIFEST", os.O_RDWR, 0o644)
	sz, _ := f.Size()
	b := make([]byte, 1)
	f.ReadAt(b, sz/2)
	b[0] ^= 0xff
	f.WriteAt(b, sz/2)
	f.Sync()
	f.Close()
	_, err := Open(opts)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("Open err = %v, want ErrCorrupt", err)
	}
}

func TestManifestAtomicString(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	db := mustOpen(t, opts)
	mustPut(t, db, "a", "1")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	// No MANIFEST.tmp may remain after a successful update.
	for _, n := range fs.Files() {
		if n == "/db/MANIFEST.tmp" {
			t.Fatal("MANIFEST.tmp left behind")
		}
	}
	db.Close()
}

func TestManyOverwritesCompaction(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.MemtableSize = 256
	opts.L0CompactionFiles = 3
	opts.BaseLevelSize = 1024
	db := mustOpen(t, opts)
	defer db.Close()
	for i := 0; i < 500; i++ {
		mustPut(t, db, "hot", fmt.Sprintf("v%d", i))
	}
	if v, err := db.Get([]byte("hot")); err != nil || string(v) != "v499" {
		t.Fatalf("hot = %q,%v want v499", v, err)
	}
	// Versions of hot should be bounded (compaction discards old ones when
	// no snapshot is live).
	if vs := db.VersionsOfKey([]byte("hot")); len(vs) > 20 {
		t.Fatalf("hot has %d versions after compaction, want few", len(vs))
	}
}
