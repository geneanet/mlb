package system

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/cloudflare/tableflip"
	"github.com/rs/zerolog/log"
)

// InitTableflip initializes a tableflip upgrader.
func InitTableflip(pidFile string) (*tableflip.Upgrader, error) {
	return tableflip.New(tableflip.Options{
		PIDFile: pidFile,
	})
}

// Listener opens a managed listener.
type Listener interface {
	Listen(network, address string) (net.Listener, error)
}

// Listen returns a net.Listener that is managed by tableflip.
// It will reuse an inherited file descriptor if one exists for the given address.
// If the address starts with "unix:", it will use the "unix" network and the path that follows.
func Listen(upgrader Listener, network, address string) (net.Listener, error) {
	if strings.HasPrefix(address, "unix:") {
		network = "unix"
		address = strings.TrimPrefix(address, "unix:")
	}

	if upgrader == nil {
		return nil, fmt.Errorf("listener manager is not initialized")
	}

	l, err := upgrader.Listen(network, address)
	if err == nil || network != "unix" || !isAddressInUse(err) {
		return l, err
	}

	removed, cleanupErr := removeStaleUnixSocket(address)
	if cleanupErr != nil {
		return nil, fmt.Errorf("clean stale unix socket %q: %w", address, cleanupErr)
	}
	if !removed {
		return nil, err
	}

	log.Warn().Str("address", address).Msg("Removed stale unix socket")
	return upgrader.Listen(network, address)
}

func isAddressInUse(err error) bool {
	return errors.Is(err, syscall.EADDRINUSE) ||
		strings.HasSuffix(err.Error(), syscall.EADDRINUSE.Error())
}

func removeStaleUnixSocket(address string) (bool, error) {
	before, err := os.Lstat(address)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if before.Mode()&os.ModeSocket == 0 {
		return false, nil
	}

	conn, err := net.DialTimeout("unix", address, 100*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		return false, nil
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return false, nil
	}

	after, err := os.Lstat(address)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if !os.SameFile(before, after) {
		return false, nil
	}
	if err := os.Remove(address); err != nil {
		return false, err
	}
	return true, nil
}
