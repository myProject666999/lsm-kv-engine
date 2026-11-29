package sst

import (
	"bytes"
	"errors"
	"testing"

	"lsm-kv-engine/internal/errcore"
)

func sampleEntries() []Entry {
	return []Entry{
		{Key: []byte("a"), Seq: 5, Kind: KindWrite, Value: []byte("a5")},
		{Key: []byte("a"), Seq: 3, Kind: KindWrite, Value: []byte("a3")},
		{Key: []byte("a"), Seq: 2, Kind: KindDelete},
		{Key: []byte("b"), Seq: 4, Kind: KindWrite, Value: []byte("b4")},
		{Key: []byte("c"), Seq: 1, Kind: KindWrite, Value: []byte("c1")},
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	img := Encode(sampleEntries())
	tbl, err := Decode("t.sst", img)
	if err != nil {
		t.Fatal(err)
	}
	if len(tbl.Entries) != 5 {
		t.Fatalf("entries = %d", len(tbl.Entries))
	}
	for i, e := range tbl.Entries {
		want := sampleEntries()[i]
		if !bytes.Equal(e.Key, want.Key) || e.Seq != want.Seq || e.Kind != want.Kind || !bytes.Equal(e.Value, want.Value) {
			t.Fatalf("entry %d = %+v, want %+v", i, e, want)
		}
	}
	if tbl.MinSeq != 1 || tbl.MaxSeq != 5 {
		t.Fatalf("seq range = %d..%d", tbl.MinSeq, tbl.MaxSeq)
	}
}

func TestEmptyTable(t *testing.T) {
	img := Encode(nil)
	tbl, err := Decode("empty.sst", img)
	if err != nil {
		t.Fatal(err)
	}
	if len(tbl.Entries) != 0 {
		t.Fatalf("entries = %d", len(tbl.Entries))
	}
}

func TestCorruptDetected(t *testing.T) {
	img := Encode(sampleEntries())
	img[len(img)/2] ^= 0xff
	_, err := Decode("t.sst", img)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	var ce *errcore.CorruptError
	if !errors.As(err, &ce) || ce.File != "t.sst" {
		t.Fatalf("corrupt error = %+v", err)
	}
}

func TestUnsupportedVersion(t *testing.T) {
	img := Encode(sampleEntries())
	img[8] = 99
	_, err := Decode("t.sst", img)
	if !errors.Is(err, errcore.ErrUnsupportedVersion) {
		t.Fatalf("err = %v, want ErrUnsupportedVersion", err)
	}
}

func TestBadMagic(t *testing.T) {
	img := Encode(sampleEntries())
	img[0] = 'X'
	_, err := Decode("t.sst", img)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestManyBlocks(t *testing.T) {
	var entries []Entry
	for i := 0; i < 5000; i++ {
		key := []byte{byte(i >> 8), byte(i)}
		entries = append(entries, Entry{Key: key, Seq: uint64(i + 1), Kind: KindWrite, Value: bytes.Repeat([]byte("x"), 20)})
	}
	img := Encode(entries)
	tbl, err := Decode("big.sst", img)
	if err != nil {
		t.Fatal(err)
	}
	if len(tbl.Entries) != len(entries) {
		t.Fatalf("entries = %d, want %d", len(tbl.Entries), len(entries))
	}
}
