// Package manifest records the versioned set of SST files, the maximum
// sequence number durable on disk, and the set of sequence numbers that fall
// strictly inside an atomic batch (so they cannot be snapshot points).
//
// Layout:
//
//	magic     "LSMMANI\001"                    (8 bytes)
//	version   uint32 little endian             (2)
//	levels    uvarint level count, then per level:
//	            uvarint level number, uvarint file count,
//	            per file: uvarint name length, name,
//	                      uvarint smallest seq, uvarint largest seq
//	lastSeq   uint64 little endian             (version 2+)
//	interior  uvarint count, then each interior sequence (version 2+)
//	crc       uint32 CRC32 (IEEE) over every preceding byte
//
// Version 1 has neither lastSeq nor interior sequences. On read the missing
// lastSeq is taken as the largest sequence among the listed SSTs, and the
// next manifest update writes version 2. A version 1 reader cannot read the
// upgraded manifest; the documentation tells users about this one-way step.
package manifest

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"sort"

	"lsm-kv-engine/internal/errcore"
	"lsm-kv-engine/internal/fsmem"
)

// SupportedVersion is the newest manifest version this build can read.
const SupportedVersion uint32 = 2

// CurrentVersion is the version written by this build.
const CurrentVersion uint32 = 2

// Magic is the 8-byte file magic.
var Magic = [8]byte{'L', 'S', 'M', 'M', 'A', 'N', 'I', 0x01}

// File is one SST referenced by the manifest. Min and Max bound the sequence
// numbers stored in it.
type File struct {
	Name string
	Min  uint64
	Max  uint64
}

// Manifest is the decoded file set.
type Manifest struct {
	Version uint32
	// Levels[0] is the newest level; deeper levels hold older data.
	Levels  [][]File
	LastSeq uint64
	// SnapFloor is the oldest sequence whose full historical view is still
	// retained; snapshots older than it can no longer be served.
	SnapFloor uint64
	// Interior holds sequence numbers that are strictly inside an atomic
	// batch and therefore cannot be snapshot points.
	Interior []uint64
	// Upgraded reports that a version 1 manifest was read.
	Upgraded bool
}

// MaxSeq returns the largest sequence number referenced by any listed SST.
func (m *Manifest) MaxSeq() uint64 {
	var max uint64
	for _, lvl := range m.Levels {
		for _, f := range lvl {
			if f.Max > max {
				max = f.Max
			}
		}
	}
	return max
}

// AllFiles returns every referenced file, in level order.
func (m *Manifest) AllFiles() []File {
	var out []File
	for _, lvl := range m.Levels {
		out = append(out, lvl...)
	}
	return out
}

// Encode serialises the manifest at the given version. Version 1 omits the
// lastSeq and interior-sequence fields.
func Encode(m *Manifest, version uint32) []byte {
	out := make([]byte, 0, 64)
	out = append(out, Magic[:]...)
	out = binary.LittleEndian.AppendUint32(out, version)
	out = binary.AppendUvarint(out, uint64(len(m.Levels)))
	for i, lvl := range m.Levels {
		out = binary.AppendUvarint(out, uint64(i))
		out = binary.AppendUvarint(out, uint64(len(lvl)))
		for _, f := range lvl {
			out = binary.AppendUvarint(out, uint64(len(f.Name)))
			out = append(out, f.Name...)
			out = binary.AppendUvarint(out, f.Min)
			out = binary.AppendUvarint(out, f.Max)
		}
	}
	if version >= 2 {
		out = binary.LittleEndian.AppendUint64(out, m.LastSeq)
		out = binary.LittleEndian.AppendUint64(out, m.SnapFloor)
		out = binary.AppendUvarint(out, uint64(len(m.Interior)))
		for _, s := range m.Interior {
			out = binary.AppendUvarint(out, s)
		}
	}
	return binary.LittleEndian.AppendUint32(out, crc32.ChecksumIEEE(out))
}

// Decode parses and validates a manifest image. name appears in errors only.
func Decode(name string, data []byte) (*Manifest, error) {
	if len(data) < 8+4+4 {
		return nil, errcore.NewCorrupt(name, 0, "manifest too short")
	}
	if string(data[:8]) != string(Magic[:]) {
		return nil, errcore.NewCorrupt(name, 0, "bad magic")
	}
	version := binary.LittleEndian.Uint32(data[8:12])
	if version > SupportedVersion {
		return nil, &errcore.UnsupportedVersionError{File: name, Version: version, Supported: SupportedVersion}
	}
	if version < 1 {
		return nil, errcore.NewCorrupt(name, 8, "unknown older version")
	}
	body := data[:len(data)-4]
	wantCRC := binary.LittleEndian.Uint32(data[len(data)-4:])
	if crc32.ChecksumIEEE(body) != wantCRC {
		return nil, errcore.NewCorrupt(name, int64(len(data)-4), "checksum mismatch")
	}
	p := body[12:]
	m := &Manifest{Version: version}
	nlevels, n := binary.Uvarint(p)
	if n <= 0 || nlevels > 1024 {
		return nil, errcore.NewCorrupt(name, 12, "bad level count")
	}
	p = p[n:]
	m.Levels = make([][]File, 0, nlevels)
	for li := uint64(0); li < nlevels; li++ {
		level, n := binary.Uvarint(p)
		if n <= 0 || level > 1024 {
			return nil, errcore.NewCorrupt(name, 12, "bad level number")
		}
		p = p[n:]
		for uint64(len(m.Levels)) < level+1 {
			m.Levels = append(m.Levels, nil)
		}
		count, n := binary.Uvarint(p)
		if n <= 0 || count > uint64(len(p)) {
			return nil, errcore.NewCorrupt(name, 12, "bad file count")
		}
		p = p[n:]
		files := make([]File, 0, count)
		for i := uint64(0); i < count; i++ {
			nlen, n := binary.Uvarint(p)
			if n <= 0 || nlen > uint64(len(p)-n) {
				return nil, errcore.NewCorrupt(name, 12, "bad file name")
			}
			p = p[n:]
			fname := string(p[:nlen])
			p = p[nlen:]
			lo, n := binary.Uvarint(p)
			if n <= 0 {
				return nil, errcore.NewCorrupt(name, 12, "bad sequence range")
			}
			p = p[n:]
			hi, n := binary.Uvarint(p)
			if n <= 0 {
				return nil, errcore.NewCorrupt(name, 12, "bad sequence range")
			}
			p = p[n:]
			files = append(files, File{Name: fname, Min: lo, Max: hi})
		}
		m.Levels[level] = files
	}
	if version >= 2 {
		if len(p) < 16 {
			return nil, errcore.NewCorrupt(name, 12, "missing last seq / snap floor")
		}
		m.LastSeq = binary.LittleEndian.Uint64(p[:8])
		m.SnapFloor = binary.LittleEndian.Uint64(p[8:16])
		p = p[16:]
		icount, n := binary.Uvarint(p)
		if n <= 0 || icount > uint64(len(p)) {
			return nil, errcore.NewCorrupt(name, 12, "bad interior count")
		}
		p = p[n:]
		if icount > 0 {
			m.Interior = make([]uint64, 0, icount)
		}
		for i := uint64(0); i < icount; i++ {
			s, n := binary.Uvarint(p)
			if n <= 0 {
				return nil, errcore.NewCorrupt(name, 12, "bad interior sequence")
			}
			p = p[n:]
			m.Interior = append(m.Interior, s)
		}
	} else {
		m.LastSeq = m.MaxSeq()
		m.Upgraded = true
	}
	if len(p) != 0 {
		return nil, errcore.NewCorrupt(name, 12, "trailing bytes")
	}
	return m, nil
}

// Read loads the manifest called name through fs.
func Read(fs fsmem.FS, name string) (*Manifest, error) {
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

// Write atomically replaces the manifest: write a temporary file, sync it,
// rename it over the target, then sync the directory.
func Write(fs fsmem.FS, name string, m *Manifest) error {
	data := Encode(m, CurrentVersion)
	tmp := name + ".tmp"
	f, err := fs.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		fs.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		fs.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		fs.Remove(tmp)
		return err
	}
	if err := fs.Rename(tmp, name); err != nil {
		fs.Remove(tmp)
		return err
	}
	return fs.SyncDir(DirOf(name))
}

// DirOf returns the directory part of a path, "." if none.
func DirOf(name string) string {
	for i := len(name) - 1; i >= 0; i-- {
		if name[i] == '/' {
			if i == 0 {
				return "/"
			}
			return name[:i]
		}
	}
	return "."
}

// SortFiles sorts files by Min sequence ascending, then name.
func SortFiles(files []File) {
	sort.Slice(files, func(i, j int) bool {
		if files[i].Min != files[j].Min {
			return files[i].Min < files[j].Min
		}
		return files[i].Name < files[j].Name
	})
}
