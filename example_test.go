package lsm_test

import (
	"fmt"

	lsm "lsm-kv-engine"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
)

func Example() {
	fs := fsmem.NewMemFS()
	db, err := lsm.Open(lsm.Options{FS: fs, Dir: "/db", SyncWrites: true})
	if err != nil {
		fmt.Println("open:", err)
		return
	}
	defer db.Close()

	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		panic(err)
	}

	var b lsm.WriteBatch
	b.Put([]byte("b"), []byte("2"))
	b.Put([]byte("c"), []byte("3"))
	if err := db.Commit(&b); err != nil {
		panic(err)
	}

	snap, err := db.NewSnapshot()
	if err != nil {
		panic(err)
	}
	defer snap.Release()

	if err := db.Delete([]byte("a")); err != nil {
		panic(err)
	}

	// The snapshot still sees the pre-delete view.
	v, _ := snap.Get([]byte("a"))
	fmt.Printf("snapshot a=%s\n", v)
	if _, err := db.Get([]byte("a")); err == errcore.ErrNotFound {
		fmt.Println("latest a is gone")
	}

	it := snap.NewIterator(nil, nil)
	defer it.Close()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		fmt.Printf("%s=%s\n", it.Key(), it.Value())
	}

	// Output:
	// snapshot a=1
	// latest a is gone
	// a=1
	// b=2
	// c=3
}
