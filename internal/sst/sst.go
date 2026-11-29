// Package sst implements the sorted-string-table file format.
//
// Layout:
//
//	magic   "LSMSST01"                         (8 bytes)
//	version uint32 little endian               (currently 1)
//	blocks  data blocks, each holding entries in (key asc, seq desc) order
//	index   uint64 offset + uint32 length of every block, plus last key
//	footer  index offset/length, sequence range, entry count, CRC32
//
// Each block holds entries sorted by user key ascending and, for the same
// key, sequence number descending. A tombstone entry has kind 0 and an empty
// value. The file ends with a CRC32 (IEEE) over every preceding byte, so a
// damaged table is detected on open and reported as ErrCorrupt. A file whose
// version is newer than SupportedVersion is rejected with
// ErrUnsupportedVersion before any other parsing happens.
package sst

import (
	"encoding/binary"
	"hash/crc32"
	"sort"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
)

// Entry kinds, matching the WAL entry types.
const (
	KindDelete byte = 0
	KindWrite  byte = 1
)

// SupportedVersion is the newest SST format version this build understands.
const SupportedVersion uint32 = 1

// Magic is the 8-byte file magic.
var Magic = [8]byte{'L', 'S', 'M', 'S', 'S', 'T', '0', '1'}

// Entry is one version of one user key.
type Entry struct {
	Key   []byte
	Seq   uint64
	Kind  byte
	Value []byte
}

// Table is a decoded SST held in memory.
type Table struct {
	Entries []Entry // sorted (key asc, seq desc)
	MinSeq  uint64
	MaxSeq  uint64
}

const (
	footerSize   = 8 + 4 + 8 + 8 + 8 + 4 // indexOff, indexLen, minSeq, maxSeq, count, crc
	targetBlock  = 4 << 10
	footerOffset = footerSize
)

func entryOrder(a, b Entry) bool {
	if c := compareBytes(a.Key, b.Key); c != 0 {
		return c < 0
	}
	return a.Seq > b.Seq
}

func compareBytes(a, b []byte) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	return 0
}

func encodeBlock(entries []Entry) []byte {
	var b []byte
	b = binary.AppendUvarint(b, uint64(len(entries)))
	for _, e := range entries {
		b = binary.AppendUvarint(b, uint64(len(e.Key)))
		b = append(b, e.Key...)
		b = binary.LittleEndian.AppendUint64(b, e.Seq)
		b = append(b, e.Kind)
		if e.Kind == KindWrite {
			b = binary.AppendUvarint(b, uint64(len(e.Value)))
			b = append(b, e.Value...)
		}
	}
	return b
}

func decodeBlock(data []byte) ([]Entry, error) {
	count, n := binary.Uvarint(data)
	if n <= 0 {
		return nil, errcore.NewCorrupt("sst block", 0, "invalid entry count")
	}
	data = data[n:]
	entries := make([]Entry, 0, count)
	for i := uint64(0); i < count; i++ {
		klen, n := binary.Uvarint(data)
		if n <= 0 || klen > uint64(len(data)-n) {
			return nil, errcore.NewCorrupt("sst block", 0, "invalid key length")
		}
		data = data[n:]
		key := append([]byte(nil), data[:klen]...)
		data = data[klen:]
		if len(data) < 9 {
			return nil, errcore.NewCorrupt("sst block", 0, "truncated entry")
		}
		seq := binary.LittleEndian.Uint64(data[:8])
		kind := data[8]
		data = data[9:]
		if kind != KindWrite && kind != KindDelete {
			return nil, errcore.NewCorrupt("sst block", 0, "invalid entry kind")
		}
		var val []byte
		if kind == KindWrite {
			vlen, n := binary.Uvarint(data)
			if n <= 0 || vlen > uint64(len(data)-n) {
				return nil, errcore.NewCorrupt("sst block", 0, "invalid value length")
			}
			data = data[n:]
			val = append([]byte(nil), data[:vlen]...)
			data = data[vlen:]
		}
		entries = append(entries, Entry{Key: key, Seq: seq, Kind: kind, Value: val})
	}
	if len(data) != 0 {
		return nil, errcore.NewCorrupt("sst block", 0, "trailing bytes in block")
	}
	return entries, nil
}

// Encode serialises sorted entries into a complete SST image.
func Encode(entries []Entry) []byte {
	if !sort.SliceIsSorted(entries, func(i, j int) bool { return entryOrder(entries[i], entries[j]) }) {
		panic("sst: entries are not sorted")
	}
	out := make([]byte, 0, 8+4+len(entries)*16)
	out = append(out, Magic[:]...)
	out = binary.LittleEndian.AppendUint32(out, SupportedVersion)

	var (
		minSeq, maxSeq uint64
		haveSeq        bool
		blockOffs      []int
		blockLens      []uint32
		blockLastKeys  [][]byte
	)
	flush := func(blk []Entry) {
		enc := encodeBlock(blk)
		blockOffs = append(blockOffs, len(out))
		blockLens = append(blockLens, uint32(len(enc)))
		blockLastKeys = append(blockLastKeys, blk[len(blk)-1].Key)
		out = append(out, enc...)
	}
	startIdx := 0
	blockStart := len(out)
	for i, e := range entries {
		if !haveSeq {
			minSeq, maxSeq, haveSeq = e.Seq, e.Seq, true
		} else {
			if e.Seq < minSeq {
				minSeq = e.Seq
			}
			if e.Seq > maxSeq {
				maxSeq = e.Seq
			}
		}
		if i > startIdx && (len(out)-blockStart >= targetBlock || i-startIdx >= 256) {
			flush(entries[startIdx:i])
			startIdx = i
			blockStart = len(out)
		}
	}
	if startIdx < len(entries) {
		flush(entries[startIdx:])
	}

	indexOff := len(out)
	var index []byte
	index = binary.AppendUvarint(index, uint64(len(blockOffs)))
	for i := range blockOffs {
		index = binary.AppendUvarint(index, uint64(len(blockLastKeys[i])))
		index = append(index, blockLastKeys[i]...)
		index = binary.LittleEndian.AppendUint64(index, uint64(blockOffs[i]))
		index = binary.LittleEndian.AppendUint32(index, blockLens[i])
	}
	out = append(out, index...)

	out = binary.LittleEndian.AppendUint64(out, uint64(indexOff))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(index)))
	out = binary.LittleEndian.AppendUint64(out, minSeq)
	out = binary.LittleEndian.AppendUint64(out, maxSeq)
	out = binary.LittleEndian.AppendUint64(out, uint64(len(entries)))
	return binary.LittleEndian.AppendUint32(out, crc32.ChecksumIEEE(out))
}

// Decode parses and validates an SST image. name is used in errors only.
func Decode(name string, data []byte) (*Table, error) {
	if len(data) < len(Magic)+4+footerOffset {
		return nil, errcore.NewCorrupt(name, 0, "file too short")
	}
	if string(data[:8]) != string(Magic[:]) {
		return nil, errcore.NewCorrupt(name, 0, "bad magic")
	}
	version := binary.LittleEndian.Uint32(data[8:12])
	if version > SupportedVersion {
		return nil, &errcore.UnsupportedVersionError{File: name, Version: version, Supported: SupportedVersion}
	}
	if version != SupportedVersion {
		return nil, errcore.NewCorrupt(name, 8, "unknown older version")
	}
	body := data[:len(data)-4]
	wantCRC := binary.LittleEndian.Uint32(data[len(data)-4:])
	if crc32.ChecksumIEEE(body) != wantCRC {
		return nil, errcore.NewCorrupt(name, int64(len(data)-4), "checksum mismatch")
	}
	footer := data[len(data)-footerSize : len(data)-4]
	indexOff := int64(binary.LittleEndian.Uint64(footer[0:8]))
	indexLen := int64(binary.LittleEndian.Uint32(footer[8:12]))
	minSeq := binary.LittleEndian.Uint64(footer[12:20])
	maxSeq := binary.LittleEndian.Uint64(footer[20:28])
	count := binary.LittleEndian.Uint64(footer[28:36])
	if indexOff < int64(len(Magic)+4) || indexLen < 0 || indexOff+indexLen > int64(len(data)-footerSize) {
		return nil, errcore.NewCorrupt(name, indexOff, "bad index bounds")
	}
	index := data[indexOff : indexOff+indexLen]
	nblocks, n := binary.Uvarint(index)
	if n <= 0 {
		return nil, errcore.NewCorrupt(name, indexOff, "bad block count")
	}
	index = index[n:]
	entries := make([]Entry, 0, count)
	for i := uint64(0); i < nblocks; i++ {
		klen, n := binary.Uvarint(index)
		if n <= 0 || klen > uint64(len(index)-n) || uint64(len(index)-n)-klen < 12 {
			return nil, errcore.NewCorrupt(name, indexOff, "bad index entry")
		}
		index = index[n:]
		index = index[klen:]
		off := int64(binary.LittleEndian.Uint64(index[0:8]))
		length := int64(binary.LittleEndian.Uint32(index[8:12]))
		index = index[12:]
		if off < 0 || length < 0 || off+length > int64(len(data)-footerSize) {
			return nil, errcore.NewCorrupt(name, off, "bad block bounds")
		}
		blkEntries, err := decodeBlock(data[off : off+length])
		if err != nil {
			if ce, ok := err.(*errcore.CorruptError); ok {
				ce.File = name
				ce.Offset += off
			}
			return nil, err
		}
		entries = append(entries, blkEntries...)
	}
	if len(index) != 0 {
		return nil, errcore.NewCorrupt(name, indexOff, "trailing index bytes")
	}
	if uint64(len(entries)) != count {
		return nil, errcore.NewCorrupt(name, indexOff, "entry count mismatch")
	}
	return &Table{Entries: entries, MinSeq: minSeq, MaxSeq: maxSeq}, nil
}

// Read loads and validates the SST called name through fs.
func Read(fs fsmem.FS, name string) (*Table, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, &errcore.NotExistError{File: name}
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if size > 0 {
		if _, err := f.ReadAt(buf, 0); err != nil {
			return nil, err
		}
	}
	return Decode(name, buf)
}
