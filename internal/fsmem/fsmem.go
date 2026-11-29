// Package fsmem provides an injectable, in-memory implementation of the
// filesystem interface used by the engine, including crash simulation.
//
// A simulated crash keeps only the bytes of every file that have been synced,
// plus an optional unsynced prefix of a given length, and rolls the directory
// back to the state it had at the last directory sync. Creates, renames and
// deletes that were not followed by a directory sync are therefore undone.
package fsmem

import (
	"errors"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
)

// File is the handle interface the engine uses for file access.
type File interface {
	io.Reader
	io.ReaderAt
	io.Writer
	io.WriterAt
	io.Closer
	Sync() error
	// Size returns the current number of bytes in the file.
	Size() (int64, error)
	// Truncate changes the file length.
	Truncate(size int64) error
}

// FS is the injectable filesystem interface. The engine performs all file
// access through it; tests supply MemFS.
type FS interface {
	Open(name string) (File, error)
	OpenFile(name string, flag int, perm os.FileMode) (File, error)
	Create(name string) (File, error)
	Remove(name string) error
	Rename(oldname, newname string) error
	ListDir(name string) ([]string, error)
	MkdirAll(name string, perm os.FileMode) error
	SyncDir(name string) error
}

// node is one file's contents. It is tracked by identity, so a rename moves
// the name-to-node mapping rather than the node itself.
type node struct {
	data   []byte
	synced int
}

// MemFS is a single-directory, in-memory FS with crash simulation.
type MemFS struct {
	mu sync.Mutex
	// entries is the current directory: name -> file node.
	entries map[string]*node
	// nodes is the live set of files, including any whose directory entry was
	// removed since the last directory sync (so a rollback can restore them).
	nodes map[*node]bool
	// committed is the directory as of the last SyncDir.
	committed map[string]*node

	failWrite  map[*node]bool // one-shot failures
	failCreate bool           // fail the first write on the next created file
}

// NewMemFS returns an empty in-memory filesystem.
func NewMemFS() *MemFS {
	return &MemFS{
		entries:   map[string]*node{},
		nodes:     map[*node]bool{},
		committed: map[string]*node{},
		failWrite: map[*node]bool{},
	}
}

var _ FS = (*MemFS)(nil)

// InjectWriteError makes the next write or truncate on name fail.
func (m *MemFS) InjectWriteError(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n := m.entries[base(name)]; n != nil {
		m.failWrite[n] = true
	} else {
		m.failCreate = true
	}
}

var errClosedFile = errors.New("fsmem: file already closed")

type memFile struct {
	fs     *MemFS
	n      *node
	pos    int64
	closed bool
}

func base(name string) string { return path.Clean(name) }

func (m *MemFS) lookup(name string) *node { return m.entries[base(name)] }

func (m *MemFS) newFile(n *node) *memFile { return &memFile{fs: m, n: n} }

func (m *MemFS) Open(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := m.lookup(name)
	if n == nil {
		return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrNotExist}
	}
	return m.newFile(n), nil
}

func (m *MemFS) OpenFile(name string, flag int, perm os.FileMode) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := m.lookup(name)
	if n == nil {
		if flag&os.O_CREATE == 0 {
			return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrNotExist}
		}
		n = &node{}
		m.entries[base(name)] = n
		m.nodes[n] = true
		if m.failCreate {
			m.failCreate = false
			m.failWrite[n] = true
		}
	}
	if flag&os.O_TRUNC != 0 {
		if m.takeFail(n) {
			return nil, &os.PathError{Op: "truncate", Path: name, Err: errors.New("injected truncate error")}
		}
		n.data = nil
		n.synced = 0
	}
	f := m.newFile(n)
	if flag&os.O_APPEND != 0 {
		f.pos = int64(len(n.data))
	}
	return f, nil
}

func (m *MemFS) Create(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n := m.lookup(name); n != nil {
		n.data = nil
		n.synced = 0
		return m.newFile(n), nil
	}
	n := &node{}
	m.entries[base(name)] = n
	m.nodes[n] = true
	if m.failCreate {
		m.failCreate = false
		m.failWrite[n] = true
	}
	return m.newFile(n), nil
}

func (m *MemFS) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.entries[base(name)]; !ok {
		return &os.PathError{Op: "remove", Path: name, Err: os.ErrNotExist}
	}
	// Keep the node in the live set until the next dir sync, so a rollback
	// can restore its entry.
	delete(m.entries, base(name))
	return nil
}

func (m *MemFS) Rename(oldname, newname string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.entries[base(oldname)]
	if !ok {
		return &os.PathError{Op: "rename", Path: oldname, Err: os.ErrNotExist}
	}
	// An overwritten destination is unlinked but kept live until dir sync;
	// its old entry is restored on rollback.
	delete(m.entries, base(oldname))
	m.entries[base(newname)] = n
	return nil
}

func (m *MemFS) ListDir(name string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	names := make([]string, 0, len(m.entries))
	for n := range m.entries {
		names = append(names, n)
	}
	sort.Strings(names)
	return names, nil
}

func (m *MemFS) MkdirAll(name string, perm os.FileMode) error { return nil }

func (m *MemFS) SyncDir(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.committed = make(map[string]*node, len(m.entries))
	for n, nd := range m.entries {
		m.committed[n] = nd
	}
	// Drop nodes that are no longer reachable now that the deletion/rename is
	// durable.
	reachable := map[*node]bool{}
	for _, nd := range m.entries {
		reachable[nd] = true
	}
	for nd := range m.nodes {
		if !reachable[nd] {
			delete(m.nodes, nd)
			delete(m.failWrite, nd)
		}
	}
	return nil
}

// Crash simulates a process crash. Every file keeps its synced bytes plus up
// to unsyncedPrefix additional bytes of unsynced data. The directory is rolled
// back to the state at the last SyncDir.
func (m *MemFS) Crash(unsyncedPrefix int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Roll the directory back; rollback may re-expose nodes that were
	// unlinked since the last sync.
	m.entries = make(map[string]*node, len(m.committed))
	live := map[*node]bool{}
	for n, nd := range m.committed {
		m.entries[n] = nd
		live[nd] = true
	}
	m.nodes = live

	// Truncate every live file to synced + unsynced prefix.
	for nd := range m.nodes {
		keep := nd.synced
		if len(nd.data) > keep {
			extra := len(nd.data) - keep
			if unsyncedPrefix < extra {
				extra = unsyncedPrefix
			}
			keep += extra
		}
		if keep > len(nd.data) {
			keep = len(nd.data)
		}
		nd.data = nd.data[:keep]
		if nd.synced > len(nd.data) {
			nd.synced = len(nd.data)
		}
	}
	m.failWrite = map[*node]bool{}
	m.failCreate = false
	m.committed = make(map[string]*node, len(m.entries))
	for n, nd := range m.entries {
		m.committed[n] = nd
	}
}

func (m *MemFS) takeFail(n *node) bool {
	if m.failWrite[n] {
		delete(m.failWrite, n)
		return true
	}
	return false
}

// Dump returns a copy of all live files' contents, keyed by name.
func (m *MemFS) Dump() map[string][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string][]byte{}
	for name, nd := range m.entries {
		cp := make([]byte, len(nd.data))
		copy(cp, nd.data)
		out[name] = cp
	}
	return out
}

// Files returns the sorted list of current directory entries.
func (m *MemFS) Files() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	names := make([]string, 0, len(m.entries))
	for name := range m.entries {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// HasPrefix reports whether any current file name starts with prefix.
func (m *MemFS) HasPrefix(prefix string) bool {
	for _, n := range m.Files() {
		if strings.HasPrefix(n, prefix) {
			return true
		}
	}
	return false
}

// --- memFile ---

func (f *memFile) Read(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, errClosedFile
	}
	if f.pos >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.n.data[f.pos:])
	f.pos += int64(n)
	return n, nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, errClosedFile
	}
	if off >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.n.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, errClosedFile
	}
	if f.fs.takeFail(f.n) {
		return 0, errors.New("fsmem: injected write error")
	}
	need := f.pos + int64(len(p))
	if need > int64(len(f.n.data)) {
		grown := make([]byte, need)
		copy(grown, f.n.data)
		f.n.data = grown
	}
	copy(f.n.data[f.pos:], p)
	f.pos = need
	return len(p), nil
}

func (f *memFile) WriteAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, errClosedFile
	}
	if f.fs.takeFail(f.n) {
		return 0, errors.New("fsmem: injected write error")
	}
	need := off + int64(len(p))
	if need > int64(len(f.n.data)) {
		grown := make([]byte, need)
		copy(grown, f.n.data)
		f.n.data = grown
	}
	copy(f.n.data[off:], p)
	return len(p), nil
}

func (f *memFile) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return errClosedFile
	}
	f.n.synced = len(f.n.data)
	return nil
}

func (f *memFile) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, errClosedFile
	}
	return int64(len(f.n.data)), nil
}

func (f *memFile) Truncate(size int64) error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return errClosedFile
	}
	if f.fs.takeFail(f.n) {
		return errors.New("fsmem: injected truncate error")
	}
	if size > int64(len(f.n.data)) {
		grown := make([]byte, size)
		copy(grown, f.n.data)
		f.n.data = grown
	} else {
		f.n.data = f.n.data[:size]
	}
	if f.n.synced > len(f.n.data) {
		f.n.synced = len(f.n.data)
	}
	return nil
}

func (f *memFile) Close() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	f.closed = true
	return nil
}
