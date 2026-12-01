package system

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/cloudflare/tableflip"
)

type testListener struct{}

type errorListener struct {
	err error
}

var tableflipTest struct {
	sync.Once
	upgrader *tableflip.Upgrader
	err      error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if tableflipTest.upgrader != nil {
		tableflipTest.upgrader.Stop()
	}
	os.Exit(code)
}

func (testListener) Listen(network, address string) (net.Listener, error) {
	return net.Listen(network, address)
}

func (l errorListener) Listen(string, string) (net.Listener, error) {
	return nil, l.err
}

func createStaleUnixSocket(t *testing.T, path string) {
	t.Helper()
	addr := &net.UnixAddr{Name: path, Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	listener.SetUnlinkOnClose(false)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestListen_Unix(t *testing.T) {
	upg := testListener{}

	tmpDir := t.TempDir()
	socketPath := filepath.Join(tmpDir, "test.sock")
	address := "unix:" + socketPath

	// 1. Test normal listen
	l, err := Listen(upg, "tcp", address)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	if l.Addr().Network() != "unix" {
		t.Errorf("Expected network 'unix', got %q", l.Addr().Network())
	}
	if l.Addr().String() != socketPath {
		t.Errorf("Expected address %q, got %q", socketPath, l.Addr().String())
	}
	_ = l.Close()
	if _, err := os.Stat(socketPath); err == nil {
		t.Errorf("Expected socket file %q to be removed after close", socketPath)
	}

	createStaleUnixSocket(t, socketPath)

	l2, err := Listen(upg, "tcp", address)
	if err != nil {
		t.Fatalf("Listen with stale socket failed: %v", err)
	}
	_ = l2.Close()
}

func TestListen_UnixPreservesActiveSocket(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "active.sock")
	owner, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()

	if _, err := Listen(testListener{}, "tcp", "unix:"+socketPath); err == nil {
		t.Fatal("expected active socket bind to fail")
	}
	if _, err := os.Lstat(socketPath); err != nil {
		t.Fatalf("active socket was removed: %v", err)
	}

	client, err := net.Dial("unix", socketPath)
	if err != nil {
		t.Fatalf("active socket is no longer reachable: %v", err)
	}
	_ = client.Close()
}

func TestListen_UnixPreservesRegularFile(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "not-a-socket")
	if err := os.WriteFile(socketPath, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}

	if _, err := Listen(testListener{}, "tcp", "unix:"+socketPath); err == nil {
		t.Fatal("expected regular file bind to fail")
	}
	content, err := os.ReadFile(socketPath)
	if err != nil {
		t.Fatalf("regular file was removed: %v", err)
	}
	if string(content) != "keep" {
		t.Fatalf("regular file changed: %q", content)
	}
}

func TestListen_UnixDoesNotCleanAfterOtherError(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "stale.sock")
	createStaleUnixSocket(t, socketPath)

	expectedErr := os.ErrPermission
	_, err := Listen(errorListener{err: expectedErr}, "tcp", "unix:"+socketPath)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
	if _, err := os.Lstat(socketPath); err != nil {
		t.Fatalf("socket was removed after unrelated error: %v", err)
	}
}

func TestListen_RequiresUpgrader(t *testing.T) {
	if _, err := Listen(nil, "tcp", "127.0.0.1:0"); err == nil {
		t.Fatal("expected an error without a listener manager")
	}
}

func TestInitTableflip(t *testing.T) {
	tmpDir := t.TempDir()
	pidFile := filepath.Join(tmpDir, "test.pid")

	tableflipTest.Do(func() {
		tableflipTest.upgrader, tableflipTest.err = InitTableflip(pidFile)
	})
	if tableflipTest.err != nil {
		t.Fatalf("InitTableflip failed: %v", tableflipTest.err)
	}
	upg := tableflipTest.upgrader

	if upg == nil {
		t.Fatal("Expected non-nil upgrader")
	}

	// Verify that Listen now uses the upgrader (it should still work)
	l, err := Listen(upg, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen with upgrader failed: %v", err)
	}
	defer func() { _ = l.Close() }()

	socketPath := filepath.Join(tmpDir, "stale.sock")
	createStaleUnixSocket(t, socketPath)
	unixListener, err := Listen(upg, "tcp", "unix:"+socketPath)
	if err != nil {
		t.Fatalf("Listen with stale socket failed: %v", err)
	}
	_ = unixListener.Close()
}
