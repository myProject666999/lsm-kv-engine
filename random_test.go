package lsm

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"lsm-kv-engine/internal/fsmem"
)

// model is a reference map used by the randomized test.
type model struct {
	m      map[string]string
	maxSeq uint64
}

// TestRandomizedAgainstModel performs a mix of writes, deletes, snapshots,
// flushes and compactions and checks every read against a reference map.
func TestRandomizedAgainstModel(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.MemtableSize = 300
	opts.L0CompactionFiles = 3
	opts.BaseLevelSize = 1500
	opts.LevelSizeMultiplier = 4
	db := mustOpen(t, opts)
	defer db.Close()

	rng := rand.New(rand.NewSource(42))
	ref := map[string]string{}

	type snap struct {
		s    *Snapshot
		want map[string]string
		copy map[string]string
	}
	var snaps []snap

	checkAll := func() {
		keys := make([]string, 0, len(ref))
		for k := range ref {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v, err := db.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%q): %v", k, err)
			}
			if string(v) != ref[k] {
				t.Fatalf("Get(%q) = %q, want %q", k, v, ref[k])
			}
		}
		// Iterator must agree with the model.
		it := db.NewIterator(nil, nil)
		var got []string
		for it.SeekToFirst(); it.Valid(); it.Next() {
			got = append(got, string(it.Key())+"="+string(it.Value()))
		}
		it.Close()
		var want []string
		for _, k := range keys {
			want = append(want, k+"="+ref[k])
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("iterator mismatch:\n got=%v\nwant=%v", got, want)
		}
		for _, sn := range snaps {
			for k, v := range sn.copy {
				gv, err := sn.s.Get([]byte(k))
				if err != nil {
					t.Fatalf("snapshot Get(%q): %v", k, err)
				}
				if string(gv) != v {
					t.Fatalf("snapshot Get(%q) = %q, want %q", k, gv, v)
				}
			}
		}
	}

	for step := 0; step < 2000; step++ {
		switch rng.Intn(100) {
		case 0, 1:
			// Take a snapshot.
			if len(snaps) < 5 {
				s, err := db.NewSnapshot()
				if err != nil {
					t.Fatalf("NewSnapshot: %v", err)
				}
				cp := map[string]string{}
				for k, v := range ref {
					cp[k] = v
				}
				snaps = append(snaps, snap{s: s, copy: cp})
			}
		case 2, 3, 4:
			// Release a snapshot.
			if len(snaps) > 0 {
				i := rng.Intn(len(snaps))
				snaps[i].s.Release()
				snaps = append(snaps[:i], snaps[i+1:]...)
			}
		case 5:
			if err := db.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
		case 6, 7, 8, 9, 10, 11, 12, 13, 14:
			// Batch write. Track the batch's final effect per key so the
			// model stays exact (a later op in the same batch wins).
			var b WriteBatch
			type eff struct {
				val     string
				deleted bool
			}
			final := map[string]eff{}
			n := 1 + rng.Intn(4)
			for i := 0; i < n; i++ {
				k := fmt.Sprintf("k%02d", rng.Intn(40))
				if rng.Intn(4) == 0 {
					b.Delete([]byte(k))
					final[k] = eff{deleted: true}
				} else {
					v := fmt.Sprintf("v%d", rng.Intn(1000))
					b.Put([]byte(k), []byte(v))
					final[k] = eff{val: v}
				}
			}
			if err := db.Commit(&b); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			for k, e := range final {
				if e.deleted {
					delete(ref, k)
				} else {
					ref[k] = e.val
				}
			}
		default:
			// Single put or delete.
			k := fmt.Sprintf("k%02d", rng.Intn(40))
			if rng.Intn(5) == 0 {
				if err := db.Delete([]byte(k)); err != nil {
					t.Fatalf("Delete: %v", err)
				}
				delete(ref, k)
			} else {
				v := fmt.Sprintf("v%d", rng.Intn(1000))
				if err := db.Put([]byte(k), []byte(v)); err != nil {
					t.Fatalf("Put: %v", err)
				}
				ref[k] = v
			}
		}
	}
	checkAll()
	for _, sn := range snaps {
		sn.s.Release()
	}
}

// TestRandomizedSimple exercises only single-key operations so the model can be
// maintained exactly, including flushes, compactions and reopen.
func TestRandomizedSimple(t *testing.T) {
	fs := fsmem.NewMemFS()
	opts := testOpts(fs)
	opts.MemtableSize = 200
	opts.L0CompactionFiles = 2
	opts.BaseLevelSize = 800
	opts.LevelSizeMultiplier = 3
	db := mustOpen(t, opts)
	ref := map[string]string{}
	rng := rand.New(rand.NewSource(7))

	for step := 0; step < 3000; step++ {
		k := fmt.Sprintf("k%02d", rng.Intn(30))
		if rng.Intn(4) == 0 {
			if err := db.Delete([]byte(k)); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			delete(ref, k)
		} else {
			v := fmt.Sprintf("v%d", rng.Intn(100000))
			if err := db.Put([]byte(k), []byte(v)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			ref[k] = v
		}
		if step%500 == 499 {
			// Reopen to exercise recovery.
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			db = mustOpen(t, opts)
			for k, v := range ref {
				gv, err := db.Get([]byte(k))
				if err != nil {
					t.Fatalf("after reopen Get(%q): %v", k, err)
				}
				if string(gv) != v {
					t.Fatalf("after reopen Get(%q) = %q, want %q", k, gv, v)
				}
			}
		}
	}
	db.Close()
	db = mustOpen(t, opts)
	defer db.Close()
	for k, v := range ref {
		gv, err := db.Get([]byte(k))
		if err != nil {
			t.Fatalf("final Get(%q): %v", k, err)
		}
		if string(gv) != v {
			t.Fatalf("final Get(%q) = %q, want %q", k, gv, v)
		}
	}
}
