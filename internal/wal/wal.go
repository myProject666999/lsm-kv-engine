// Package wal implements the write-ahead log used for crash recovery.
//
// The on-disk record format is fixed:
//
//	8-byte header: uint32 body length, uint32 CRC32 (IEEE) of the body, little endian
//	body:          uint64 start sequence number (little endian),
//	               uvarint entry count,
//	               per entry: 1-byte type (1 = write, 0 = delete),
//	                          uvarint key length, key bytes,
//	                          for a write: uvarint value length, value bytes
//
// A record is one atomic batch. The i-th entry of a batch has sequence
// start+i, and the next record's start sequence is start+count.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
)

// Op types.
const (
	OpDelete byte = 0
	OpWrite  byte = 1
)

// Op is a single key/value mutation.
type Op struct {
	Type  byte
	Key   []byte
	Value []byte
}

// Record is one complete log record (an atomic batch).
type Record struct {
	Start uint64
	Ops   []Op
	// End is the byte offset just past the record in its file.
	End int64
}

// MaxSeq returns the largest sequence number in the record.
func (r Record) MaxSeq() uint64 {
	if len(r.Ops) == 0 {
		return r.Start
	}
	return r.Start + uint64(len(r.Ops)) - 1
}

// ErrNotExist reports a missing log file.
var ErrNotExist = errcore.ErrNotExist

const headerSize = 8

// EncodeBatch serialises an atomic batch into a complete log record.
func EncodeBatch(start uint64, ops []Op) []byte {
	var body []byte
	body = binary.LittleEndian.AppendUint64(body, start)
	body = binary.AppendUvarint(body, uint64(len(ops)))
	for _, op := range ops {
		body = append(body, op.Type)
		body = binary.AppendUvarint(body, uint64(len(op.Key)))
		body = append(body, op.Key...)
		if op.Type == OpWrite {
			body = binary.AppendUvarint(body, uint64(len(op.Value)))
			body = append(body, op.Value...)
		}
	}
	out := make([]byte, headerSize, headerSize+len(body))
	binary.LittleEndian.PutUint32(out[0:4], uint32(len(body)))
	binary.LittleEndian.PutUint32(out[4:8], crc32.ChecksumIEEE(body))
	return append(out, body...)
}

// decodeBody parses a record body. It validates sequence-independent structure.
func decodeBody(body []byte) (start uint64, ops []Op, err error) {
	if len(body) < 8 {
		return 0, nil, errors.New("body shorter than start sequence")
	}
	start = binary.LittleEndian.Uint64(body[:8])
	rest := body[8:]
	count, n := binary.Uvarint(rest)
	if n <= 0 {
		return 0, nil, errors.New("invalid entry count")
	}
	if count == 0 || count > math.MaxUint32 {
		return 0, nil, errors.New("invalid entry count")
	}
	rest = rest[n:]
	if count > uint64(len(rest)/2+1) {
		return 0, nil, errors.New("entry count exceeds body size")
	}
	ops = make([]Op, 0, count)
	for i := uint64(0); i < count; i++ {
		if len(rest) < 1 {
			return 0, nil, errors.New("truncated entry")
		}
		typ := rest[0]
		rest = rest[1:]
		if typ != OpWrite && typ != OpDelete {
			return 0, nil, errors.New("invalid entry type")
		}
		klen, n := binary.Uvarint(rest)
		if n <= 0 {
			return 0, nil, errors.New("invalid key length")
		}
		rest = rest[n:]
		if klen > uint64(len(rest)) {
			return 0, nil, errors.New("key length exceeds body")
		}
		key := make([]byte, klen)
		copy(key, rest[:klen])
		rest = rest[klen:]
		op := Op{Type: typ, Key: key}
		if typ == OpWrite {
			vlen, n := binary.Uvarint(rest)
			if n <= 0 {
				return 0, nil, errors.New("invalid value length")
			}
			rest = rest[n:]
			if vlen > uint64(len(rest)) {
				return 0, nil, errors.New("value length exceeds body")
			}
			val := make([]byte, vlen)
			copy(val, rest[:vlen])
			rest = rest[vlen:]
			op.Value = val
		}
		ops = append(ops, op)
	}
	if len(rest) != 0 {
		return 0, nil, errors.New("trailing bytes in body")
	}
	return start, ops, nil
}

// Log is an open log file.
type Log struct {
	fs     fsmem.FS
	name   string
	f      fsmem.File
	size   int64
	synced bool
}

// Read parses the log file name. It returns the parsed records and the offset
// of the first incomplete (torn) tail byte, or ok=false when no tail tears.
// The file is left untouched.
func Read(fs fsmem.FS, name string, allowTorn bool) (records []Record, maxSeq uint64, tornAt int64, hasTorn bool, err error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, 0, 0, false, fmt.Errorf("%w: %s", errcore.ErrNotExist, name)
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, 0, 0, false, err
	}
	if size == 0 {
		return nil, 0, 0, false, nil
	}
	buf := make([]byte, size)
	if _, err := f.ReadAt(buf, 0); err != nil && err != io.EOF {
		return nil, 0, 0, false, err
	}

	off := int64(0)
	var prevStart, prevCount uint64
	havePrev := false
	for off < size {
		remaining := size - off
		if remaining < headerSize {
			// Incomplete header: torn tail.
			if !allowTorn {
				return nil, 0, 0, false, errcore.NewCorrupt(name, off, "unexpected torn tail")
			}
			tornAt, hasTorn = off, true
			break
		}
		bodyLen := int64(binary.LittleEndian.Uint32(buf[off : off+4]))
		wantCRC := binary.LittleEndian.Uint32(buf[off+4 : off+8])
		total := headerSize + bodyLen
		if total > remaining {
			if !allowTorn {
				return nil, 0, 0, false, errcore.NewCorrupt(name, off, "record length exceeds file")
			}
			tornAt, hasTorn = off, true
			break
		}
		body := buf[off+headerSize : off+total]
		if crc32.ChecksumIEEE(body) != wantCRC {
			if off+total == size {
				// Checksum failure with no bytes after the record: torn tail.
				if !allowTorn {
					return nil, 0, 0, false, errcore.NewCorrupt(name, off, "checksum mismatch at tail")
				}
				tornAt, hasTorn = off, true
				break
			}
			return nil, 0, 0, false, errcore.NewCorrupt(name, off, "checksum mismatch")
		}
		start, ops, derr := decodeBody(body)
		if derr != nil {
			return nil, 0, 0, false, errcore.NewCorrupt(name, off, derr.Error())
		}
		if havePrev && start != prevStart+prevCount {
			return nil, 0, 0, false, errcore.NewCorrupt(name, off, "non-contiguous sequence numbers")
		}
		rec := Record{Start: start, Ops: ops, End: off + total}
		records = append(records, rec)
		if rec.MaxSeq() > maxSeq {
			maxSeq = rec.MaxSeq()
		}
		prevStart, prevCount = start, uint64(len(ops))
		havePrev = true
		off += total
	}
	return records, maxSeq, tornAt, hasTorn, nil
}

// Open opens (or creates) a log for appending, replaying and truncating a torn
// tail when allowTorn is set. It returns the records read. The truncation is
// applied to the file only when this call returns success.
func Open(fs fsmem.FS, name string, allowTorn bool) (*Log, []Record, uint64, error) {
	records, maxSeq, tornAt, hasTorn, err := Read(fs, name, allowTorn)
	if err != nil {
		if errors.Is(err, errcore.ErrNotExist) {
			// No log yet: create an empty one.
			l, cerr := Create(fs, name)
			if cerr != nil {
				return nil, nil, 0, cerr
			}
			return l, nil, 0, nil
		}
		return nil, nil, 0, err
	}
	f, err := fs.OpenFile(name, os.O_RDWR, 0o644)
	if err != nil {
		return nil, nil, 0, err
	}
	size, err := f.Size()
	if err != nil {
		f.Close()
		return nil, nil, 0, err
	}
	if hasTorn && tornAt < size {
		if err := f.Truncate(tornAt); err != nil {
			f.Close()
			return nil, nil, 0, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, nil, 0, err
		}
		size = tornAt
	}
	l := &Log{fs: fs, name: name, f: f, size: size, synced: true}
	return l, records, maxSeq, nil
}

// Create creates a new log file, truncating any existing one of the same name.
func Create(fs fsmem.FS, name string) (*Log, error) {
	f, err := fs.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &Log{fs: fs, name: name, f: f, size: 0, synced: true}, nil
}

// Name returns the log's file name.
func (l *Log) Name() string { return l.name }

// Size returns the current size in bytes.
func (l *Log) Size() int64 { return l.size }

// Append writes one record. When sync is true it returns only after the file
// has been synced.
func (l *Log) Append(start uint64, ops []Op, sync bool) error {
	data := EncodeBatch(start, ops)
	if _, err := l.f.WriteAt(data, l.size); err != nil {
		return err
	}
	l.size += int64(len(data))
	l.synced = false
	if sync {
		return l.Sync()
	}
	return nil
}

// Sync flushes the log to stable storage.
func (l *Log) Sync() error {
	if l.synced {
		return nil
	}
	if err := l.f.Sync(); err != nil {
		return err
	}
	l.synced = true
	return nil
}

// Close closes the log's file handle.
func (l *Log) Close() error { return l.f.Close() }
