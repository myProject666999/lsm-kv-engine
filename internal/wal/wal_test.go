package wal

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
)

// The three fixed sample records from the task statement.
var (
	sample1 = "1000000059a38ce801000000000000000101026b31027631"
	sample2 = "0d00000041bc1b8602000000000000000100026b31"
	sample3 = "130000000504817a03000000000000000201016101780101620179"
)

func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func sampleBytes() []byte {
	return append(append(mustHex(sample1), mustHex(sample2)...), mustHex(sample3)...)
}

func TestSampleRecordsEncode(t *testing.T) {
	cases := []struct {
		name  string
		start uint64
		ops   []Op
		want  string
	}{
		{"write", 1, []Op{{OpWrite, []byte("k1"), []byte("v1")}}, sample1},
		{"delete", 2, []Op{{OpDelete, []byte("k1"), nil}}, sample2},
		{"batch", 3, []Op{{OpWrite, []byte("a"), []byte("x")}, {OpWrite, []byte("b"), []byte("y")}}, sample3},
	}
	for _, c := range cases {
		got := EncodeBatch(c.start, c.ops)
		if hex.EncodeToString(got) != c.want {
			t.Fatalf("%s: got %x want %s", c.name, got, c.want)
		}
	}
}

func writeLog(t *testing.T, fs *fsmem.MemFS, name string, data []byte) {
	t.Helper()
	f, err := fs.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := fs.SyncDir("."); err != nil {
		t.Fatal(err)
	}
}

func TestSampleRecordsDecode(t *testing.T) {
	fs := fsmem.NewMemFS()
	writeLog(t, fs, "log", sampleBytes())
	recs, maxSeq, _, hasTorn, err := Read(fs, "log", true)
	if err != nil {
		t.Fatal(err)
	}
	if hasTorn {
		t.Fatal("unexpected torn tail")
	}
	if len(recs) != 3 {
		t.Fatalf("records = %d", len(recs))
	}
	if maxSeq != 4 {
		t.Fatalf("maxSeq = %d", maxSeq)
	}
	if string(recs[2].Ops[0].Key) != "a" || string(recs[2].Ops[0].Value) != "x" {
		t.Fatalf("unexpected entry 0: %+v", recs[2].Ops[0])
	}
	if recs[2].Start != 3 || recs[2].MaxSeq() != 4 {
		t.Fatalf("batch start/max = %d/%d", recs[2].Start, recs[2].MaxSeq())
	}
}

func TestTruncatedTailDiscarded(t *testing.T) {
	fs := fsmem.NewMemFS()
	full := sampleBytes()
	writeLog(t, fs, "log", full[:67])

	l, recs, maxSeq, err := Open(fs, "log", true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if len(recs) != 2 || maxSeq != 2 {
		t.Fatalf("recs=%d maxSeq=%d", len(recs), maxSeq)
	}
	if l.Size() != 45 {
		t.Fatalf("size after truncation = %d, want 45", l.Size())
	}
	// Next write starts at 3.
	if err := l.Append(3, []Op{{OpWrite, []byte("c"), []byte("z")}}, true); err != nil {
		t.Fatal(err)
	}
	recs2, maxSeq2, _, torn, err := Read(fs, "log", true)
	if err != nil || torn {
		t.Fatalf("reread: %v torn=%v", err, torn)
	}
	if maxSeq2 != 3 || len(recs2) != 3 || recs2[2].Start != 3 {
		t.Fatalf("maxSeq=%d recs=%d", maxSeq2, len(recs2))
	}
}

func TestCorruptMiddleIsErrCorrupt(t *testing.T) {
	fs := fsmem.NewMemFS()
	data := sampleBytes()
	data[24+8] ^= 0xff // flip a byte in record 2's body
	writeLog(t, fs, "log", data)
	_, _, _, _, err := Read(fs, "log", true)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	var ce *errcore.CorruptError
	if !errors.As(err, &ce) {
		t.Fatal("want *CorruptError")
	}
	if ce.File != "log" || ce.Offset != 24 {
		t.Fatalf("file=%q offset=%d", ce.File, ce.Offset)
	}
}

func TestCorruptTailTreatedAsTorn(t *testing.T) {
	fs := fsmem.NewMemFS()
	data := sampleBytes()
	data[45+8] ^= 0xff // flip a byte in the last record's body
	writeLog(t, fs, "log", data)
	l, recs, maxSeq, err := Open(fs, "log", true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if len(recs) != 2 || maxSeq != 2 {
		t.Fatalf("recs=%d maxSeq=%d", len(recs), maxSeq)
	}
	if l.Size() != 45 {
		t.Fatalf("size = %d, want 45", l.Size())
	}
	// Ensure no bytes after truncation.
	if recs[1].End != 45 {
		t.Fatalf("record 2 end = %d", recs[1].End)
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	ops := []Op{
		{OpWrite, []byte(""), []byte("empty-key")},
		{OpWrite, []byte("k2"), []byte("")},
		{OpDelete, []byte("k3"), nil},
	}
	data := EncodeBatch(100, ops)
	fs := fsmem.NewMemFS()
	writeLog(t, fs, "log", data)
	recs, maxSeq, _, _, err := Read(fs, "log", true)
	if err != nil {
		t.Fatal(err)
	}
	if maxSeq != 102 || len(recs) != 1 {
		t.Fatalf("maxSeq=%d recs=%d", maxSeq, len(recs))
	}
	for i, op := range recs[0].Ops {
		if !bytes.Equal(op.Key, ops[i].Key) || !bytes.Equal(op.Value, ops[i].Value) || op.Type != ops[i].Type {
			t.Fatalf("op %d mismatch", i)
		}
	}
}
