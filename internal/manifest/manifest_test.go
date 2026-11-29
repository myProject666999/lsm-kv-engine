package manifest

import (
	"bytes"
	"errors"
	"testing"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
)

func sample() *Manifest {
	return &Manifest{
		Version: CurrentVersion,
		Levels: [][]File{
			{{Name: "s1.sst", Min: 1, Max: 3}},
			{{Name: "s2.sst", Min: 4, Max: 9}, {Name: "s3.sst", Min: 10, Max: 12}},
		},
		LastSeq:  12,
		Interior: []uint64{2, 5, 7},
	}
}

func TestRoundTrip(t *testing.T) {
	data := Encode(sample(), CurrentVersion)
	m, err := Decode("MANIFEST", data)
	if err != nil {
		t.Fatal(err)
	}
	if m.LastSeq != 12 || len(m.Levels) != 2 || len(m.Levels[1]) != 2 {
		t.Fatalf("decoded = %+v", m)
	}
	if len(m.Interior) != 3 || m.Interior[1] != 5 {
		t.Fatalf("interior = %v", m.Interior)
	}
}

func TestV1HasNoLastSeq(t *testing.T) {
	data := Encode(sample(), 1)
	m, err := Decode("MANIFEST", data)
	if err != nil {
		t.Fatal(err)
	}
	if m.Version != 1 || !m.Upgraded {
		t.Fatalf("version=%d upgraded=%v", m.Version, m.Upgraded)
	}
	// v1 LastSeq is derived from the largest listed SST.
	if m.LastSeq != 12 {
		t.Fatalf("v1 LastSeq = %d, want 12", m.LastSeq)
	}
	if len(m.Interior) != 0 {
		t.Fatalf("v1 interior = %v, want empty", m.Interior)
	}
}

func TestUnsupportedVersion(t *testing.T) {
	data := Encode(sample(), CurrentVersion)
	data[8] = 9
	_, err := Decode("MANIFEST", data)
	if !errors.Is(err, errcore.ErrUnsupportedVersion) {
		t.Fatalf("err = %v, want ErrUnsupportedVersion", err)
	}
}

func TestChecksum(t *testing.T) {
	data := Encode(sample(), CurrentVersion)
	data[15] ^= 0xff
	_, err := Decode("MANIFEST", data)
	if !errors.Is(err, errcore.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	var ce *errcore.CorruptError
	if !errors.As(err, &ce) || ce.File != "MANIFEST" {
		t.Fatalf("corrupt error = %v", err)
	}
}

func TestWriteAtomic(t *testing.T) {
	fs := fsmem.NewMemFS()
	if err := Write(fs, "/db/MANIFEST", sample()); err != nil {
		t.Fatal(err)
	}
	got, err := Read(fs, "/db/MANIFEST")
	if err != nil {
		t.Fatal(err)
	}
	if got.LastSeq != 12 {
		t.Fatalf("LastSeq = %d", got.LastSeq)
	}
	for _, n := range fs.Files() {
		if bytes.HasSuffix([]byte(n), []byte(".tmp")) {
			t.Fatalf("temp file %s left behind", n)
		}
	}
}

func TestReadMissing(t *testing.T) {
	fs := fsmem.NewMemFS()
	_, err := Read(fs, "/db/MANIFEST")
	if !errors.Is(err, errcore.ErrNotExist) {
		t.Fatalf("err = %v, want ErrNotExist", err)
	}
}
