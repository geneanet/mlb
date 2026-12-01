package memcache

import (
	"mlb/backend"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestMemcacheBackendConnection_AbortInflightQueries_WithPending(t *testing.T) {
	proxy := &MemcacheProxy{
		log: zerolog.Nop(),
	}
	mbc := &MemcacheBackendConnection{
		pool:      &MemcacheBackendConnectionPool{proxy: proxy},
		backend:   backend.NewBackend("127.0.0.1:11211", nil),
		inputChan: make(chan MemcacheQuery, 2),
		inFlight:  make(chan MemcacheQuery, 1),
	}

	q1 := NewMemcacheQuery([]byte("get key1\r\n"), make(chan MemcacheResponse, 1), make(chan struct{}), false, false)
	q2 := NewMemcacheQuery([]byte("get key2\r\n"), make(chan MemcacheResponse, 1), make(chan struct{}), false, false)
	q3 := NewMemcacheQuery([]byte("get key3\r\n"), make(chan MemcacheResponse, 1), make(chan struct{}), false, false)
	q4 := NewMemcacheQuery([]byte("get key4\r\n"), make(chan MemcacheResponse, 1), make(chan struct{}), false, false)

	mbc.currentQuery = q1
	mbc.hasCurrentQuery = true
	mbc.inFlight <- q2
	mbc.inputChan <- q3
	mbc.inputChan <- q4

	count := mbc.AbortInflightQueries()
	if count != 4 {
		t.Errorf("Expected 4 aborted queries, got %d", count)
	}

	queries := []MemcacheQuery{q1, q2, q3, q4}
	for i, q := range queries {
		select {
		case resp := <-q.responseChan:
			if string(resp.item) != "SERVER_ERROR backend failure\r\n" {
				t.Errorf("Query %d: expected error response, got %s", i+1, string(resp.item))
			}
		case <-time.After(100 * time.Millisecond):
			t.Errorf("Query %d: timeout waiting for abortion response", i+1)
		}
	}
}
