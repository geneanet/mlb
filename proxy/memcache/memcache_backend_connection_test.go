package memcache

import (
	"context"
	"errors"
	"mlb/backend"
	"mlb/testutil"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestMemcacheBackendConnection_ResponseTimeout(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	accepted := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		close(accepted)
		defer conn.Close()
		<-release
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proxy := &MemcacheProxy{
		id:                       "timeout",
		connectTimeout:           time.Second,
		backendResponseTimeout:   50 * time.Millisecond,
		backendInputQueueSize:    1,
		backendInflightQueueSize: 1,
		ctx:                      ctx,
		log:                      zerolog.Nop(),
		beMetricsCache:           make(map[string]*Metrics),
	}
	pool := NewMemcacheBackendConnectionPool(proxy)
	conn, err := NewMemcacheBackendConnection(pool, backend.NewBackend(l.Addr().String(), nil))
	if err != nil {
		t.Fatal(err)
	}

	response := make(chan MemcacheResponse, 1)
	q := NewMemcacheQuery([]byte("get key\r\n"), response, make(chan struct{}), false, false)
	if err := conn.Query(q); err != nil {
		t.Fatal(err)
	}

	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("backend did not accept connection")
	}
	select {
	case resp := <-response:
		if string(resp.item) != "SERVER_ERROR backend failure\r\n" {
			t.Fatalf("unexpected response: %q", resp.item)
		}
		resp.Release()
	case <-time.After(time.Second):
		t.Fatal("timed-out request was not aborted")
	}
	select {
	case <-conn.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("timed-out backend connection remained active")
	}
}

func TestMemcacheBackendConnection_QueryCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proxy := &MemcacheProxy{
		backendResponseTimeout: time.Second,
	}
	conn := &MemcacheBackendConnection{
		pool:          &MemcacheBackendConnectionPool{proxy: proxy},
		inputChan:     make(chan MemcacheQuery, 1),
		inputChanStop: make(chan struct{}),
		ctx:           ctx,
	}
	conn.inputChan <- MemcacheQuery{}
	stop := make(chan struct{})
	close(stop)

	err := conn.Query(NewMemcacheQuery(nil, nil, stop, true, false))
	if err == nil {
		t.Fatal("expected cancelled query to return an error")
	}
}

func TestMemcacheBackendConnection_QueryTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proxy := &MemcacheProxy{
		backendResponseTimeout: 20 * time.Millisecond,
	}
	conn := &MemcacheBackendConnection{
		pool:          &MemcacheBackendConnectionPool{proxy: proxy},
		inputChan:     make(chan MemcacheQuery, 1),
		inputChanStop: make(chan struct{}),
		ctx:           ctx,
	}
	conn.inputChan <- MemcacheQuery{}

	err := conn.Query(NewMemcacheQuery(nil, nil, make(chan struct{}), true, false))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
}

func TestMemcacheBackendConnection_QueryAndAbort(t *testing.T) {
	b1L, _ := net.Listen("tcp", "127.0.0.1:0")
	defer b1L.Close()

	// Server that just hangs
	go func() {
		conn, err := b1L.Accept()
		if err == nil {
			time.Sleep(1 * time.Second)
			_ = conn.Close()
		}
	}()

	b1 := backend.NewBackend(b1L.Addr().String(), nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	proxy := &MemcacheProxy{
		id:                       "test_proxy",
		connectTimeout:           time.Second,
		backendMinConnections:    1,
		backendMaxConnections:    1,
		backendInputQueueSize:    1024,
		backendInflightQueueSize: 512,
		ctx:                      ctx,
		cancel:                   cancel,
		backends:                 backend.NewRegistry(zerolog.Nop(), false),
		log:                      zerolog.Nop(),
		beMetricsCache:           make(map[string]*Metrics),
		fieldsPool: &sync.Pool{
			New: func() any {
				f := make([][]byte, 0, 16)
				return &f
			},
		},
		readyChan: make(chan struct{}),
	}

	pool := NewMemcacheBackendConnectionPool(proxy)
	conn, err := NewMemcacheBackendConnection(pool, b1)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	respChan := make(chan MemcacheResponse, 1)
	stopChan := make(chan struct{})
	q := NewMemcacheQuery([]byte("get key\r\n"), respChan, stopChan, false, false)

	err = conn.Query(q)
	if err != nil {
		t.Fatalf("Unexpected error querying: %v", err)
	}

	testutil.Eventually(t, func() bool {
		return len(conn.inputChan) == 0
	}, 1*time.Second, 1*time.Millisecond)

	// Now abort
	conn.AbortInflightQueries()

	resp := <-respChan
	expectedErr := "SERVER_ERROR backend failure\r\n"
	if string(resp.item) != expectedErr {
		t.Fatalf("Expected protocol error on abort %q, got: %q", expectedErr, string(resp.item))
	}

	// Test cancellation handling
	conn.cancel()
}

func TestMemcacheBackendConnection_ReadFull(t *testing.T) {
	b1L, _ := net.Listen("tcp", "127.0.0.1:0")
	defer b1L.Close()

	go dummyMemcacheServer(b1L, "v1")

	b1 := backend.NewBackend(b1L.Addr().String(), nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	proxy := &MemcacheProxy{
		id:                       "test_proxy",
		connectTimeout:           time.Second,
		backendMinConnections:    1,
		backendMaxConnections:    1,
		backendInputQueueSize:    1024,
		backendInflightQueueSize: 512,
		ctx:                      ctx,
		cancel:                   cancel,
		backends:                 backend.NewRegistry(zerolog.Nop(), false),
		log:                      zerolog.Nop(),
		beMetricsCache:           make(map[string]*Metrics),
		fieldsPool: &sync.Pool{
			New: func() any {
				f := make([][]byte, 0, 16)
				return &f
			},
		},
		readyChan: make(chan struct{}),
	}

	pool := NewMemcacheBackendConnectionPool(proxy)
	conn, err := NewMemcacheBackendConnection(pool, b1)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	respChan := make(chan MemcacheResponse, 1)
	stopChan := make(chan struct{})
	q := NewMemcacheQuery([]byte("get key\r\n"), respChan, stopChan, false, false)

	err = conn.Query(q)
	if err != nil {
		t.Fatalf("Unexpected error querying: %v", err)
	}

	resp := <-respChan
	if string(resp.item) != "VALUE key 0 2\r\nv1\r\nEND\r\n" {
		t.Fatalf("Unexpected response: %s", string(resp.item))
	}

	// Test non-value response (e.g. STORED)
	respChan2 := make(chan MemcacheResponse, 1)
	stopChan2 := make(chan struct{})
	q2 := NewMemcacheQuery([]byte("set key 0 0 2\r\nv1\r\n"), respChan2, stopChan2, false, false)
	_ = conn.Query(q2)

	resp2 := <-respChan2
	if string(resp2.item) != "STORED\r\n" {
		t.Fatalf("Unexpected response: %s", string(resp2.item))
	}
}
