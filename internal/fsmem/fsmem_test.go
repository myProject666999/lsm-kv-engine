package fsmem

import (
	"os"
	"testing"
)

func TestWriteSyncRead(t *testing.T) {
	fs := NewMemFS()
	f, err := fs.Create("/a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	g, err := fs.Open("/a")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := g.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "hello" {
		t.Fatalf("read %q", buf)
	}
	g.Close()
}

func TestCrashKeepsSyncedBytes(t *testing.T) {
	fs := NewMemFS()
	f, _ := fs.Create("/a")
	f.Write([]byte("synced"))
	f.Sync()
	f.Write([]byte("unsynced"))
	f.Close()
	fs.SyncDir("/")
	fs.Crash(0)
	f, err := fs.Open("/a")
	if err != nil {
		t.Fatal(err)
	}
	sz, _ := f.Size()
	f.Close()
	if sz != 6 {
		t.Fatalf("size after crash = %d, want 6", sz)
	}
}

func TestCrashUnsyncedPrefix(t *testing.T) {
	fs := NewMemFS()
	f, _ := fs.Create("/a")
	f.Write([]byte("synced"))
	f.Sync()
	f.Write([]byte("unsynced"))
	f.Close()
	fs.SyncDir("/")
	fs.Crash(4)
	f, _ = fs.Open("/a")
	sz, _ := f.Size()
	f.Close()
	if sz != 10 {
		t.Fatalf("size after crash(4) = %d, want 10", sz)
	}
}

func TestCrashRollsBackCreateWithoutDirSync(t *testing.T) {
	fs := NewMemFS()
	fs.SyncDir("/") // baseline empty
	f, _ := fs.Create("/new")
	f.Write([]byte("data"))
	f.Sync()
	f.Close()
	// No directory sync: the create must be rolled back.
	fs.Crash(1 << 20)
	if _, err := fs.Open("/new"); err == nil {
		t.Fatal("file created without directory sync survived crash")
	}
}

func TestCrashKeepsCreateWithDirSync(t *testing.T) {
	fs := NewMemFS()
	fs.SyncDir("/")
	f, _ := fs.Create("/new")
	f.Write([]byte("data"))
	f.Sync()
	f.Close()
	fs.SyncDir("/")
	fs.Crash(0)
	f, err := fs.Open("/new")
	if err != nil {
		t.Fatalf("durable file lost: %v", err)
	}
	f.Close()
}

func TestCrashRollsBackDelete(t *testing.T) {
	fs := NewMemFS()
	f, _ := fs.Create("/a")
	f.Write([]byte("x"))
	f.Sync()
	f.Close()
	fs.SyncDir("/")
	fs.Remove("/a")
	// No SyncDir after remove: rollback restores /a.
	fs.Crash(0)
	if _, err := fs.Open("/a"); err != nil {
		t.Fatalf("delete without directory sync survived crash")
	}
}

func TestRenameDurable(t *testing.T) {
	fs := NewMemFS()
	f, _ := fs.Create("/tmp")
	f.Write([]byte("v"))
	f.Sync()
	f.Close()
	fs.Rename("/tmp", "/final")
	fs.SyncDir("/")
	fs.Crash(0)
	if _, err := fs.Open("/final"); err != nil {
		t.Fatalf("renamed file lost: %v", err)
	}
	if _, err := fs.Open("/tmp"); err == nil {
		t.Fatal("old name still present")
	}
}

func TestInjectWriteError(t *testing.T) {
	fs := NewMemFS()
	f, _ := fs.Create("/a")
	f.Sync()
	f.Close()
	fs.InjectWriteError("/a")
	g, _ := fs.OpenFile("/a", os.O_RDWR, 0o644)
	if _, err := g.Write([]byte("x")); err == nil {
		t.Fatal("expected injected write error")
	}
	// The next write succeeds.
	if _, err := g.Write([]byte("y")); err != nil {
		t.Fatalf("second write should succeed: %v", err)
	}
	g.Close()
}

func TestListDir(t *testing.T) {
	fs := NewMemFS()
	for _, n := range []string{"/a", "/b", "/c"} {
		f, _ := fs.Create(n)
		f.Close()
	}
	names, err := fs.ListDir("/")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 3 {
		t.Fatalf("ListDir = %v", names)
	}
}

func TestTruncate(t *testing.T) {
	fs := NewMemFS()
	f, _ := fs.Create("/a")
	f.Write([]byte("123456789"))
	if err := f.Truncate(4); err != nil {
		t.Fatal(err)
	}
	sz, _ := f.Size()
	f.Close()
	if sz != 4 {
		t.Fatalf("size = %d", sz)
	}
}

func TestRenameOverwriteRollback(t *testing.T) {
	fs := NewMemFS()
	a, _ := fs.Create("/a")
	a.Write([]byte("A"))
	a.Sync()
	a.Close()
	b, _ := fs.Create("/b")
	b.Write([]byte("B"))
	b.Sync()
	b.Close()
	fs.SyncDir("/")
	// Rename /a over /b without a directory sync.
	if err := fs.Rename("/a", "/b"); err != nil {
		t.Fatal(err)
	}
	fs.Crash(0)
	out := fs.Dump()
	if string(out["/a"]) != "A" || string(out["/b"]) != "B" {
		t.Fatalf("rollback after overwrite = %v", out)
	}
}

func TestRenameOverwriteDurable(t *testing.T) {
	fs := NewMemFS()
	a, _ := fs.Create("/a")
	a.Write([]byte("A"))
	a.Sync()
	a.Close()
	b, _ := fs.Create("/b")
	b.Write([]byte("B"))
	b.Sync()
	b.Close()
	fs.SyncDir("/")
	fs.Rename("/a", "/b")
	fs.SyncDir("/")
	fs.Crash(0)
	out := fs.Dump()
	if string(out["/b"]) != "A" || out["/a"] != nil {
		t.Fatalf("durable overwrite = %v", out)
	}
}
