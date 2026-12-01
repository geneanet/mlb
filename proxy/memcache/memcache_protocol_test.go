package memcache

import (
	"bytes"
	"io"
	"strings"
	"sync"
	"testing"
)

func TestMemcacheProtocolReader_ReadLine(t *testing.T) {
	data := "line1\r\nline2\nline3\r\n"
	r := NewMemcacheProtocolReader(bytes.NewReader([]byte(data)), 10)
	defer r.Release()

	l, err := r.ReadLine()
	if err != nil || string(l) != "line1\r\n" {
		t.Errorf("Expected line1\r\n, got %q (err: %v)", string(l), err)
	}

	l, err = r.ReadLine()
	if err != nil || string(l) != "line2\n" {
		t.Errorf("Expected line2\n, got %q (err: %v)", string(l), err)
	}

	l, err = r.ReadLine()
	if err != nil || string(l) != "line3\r\n" {
		t.Errorf("Expected line3\r\n, got %q (err: %v)", string(l), err)
	}

	_, err = r.ReadLine()
	if err != io.EOF {
		t.Errorf("Expected EOF, got %v", err)
	}
}

func TestMemcacheProtocolReader_ReadFull(t *testing.T) {
	data := "some data here"
	r := NewMemcacheProtocolReader(bytes.NewReader([]byte(data)), 5)
	defer r.Release()

	b, err := r.ReadFull(4)
	if err != nil || string(b) != "some" {
		t.Errorf("Expected 'some', got %q (err: %v)", string(b), err)
	}

	b, err = r.ReadFull(5)
	if err != nil || string(b) != " data" {
		t.Errorf("Expected ' data', got %q (err: %v)", string(b), err)
	}

	// Test growth
	b, err = r.ReadFull(5)
	if err != nil || string(b) != " here" {
		t.Errorf("Expected ' here', got %q (err: %v)", string(b), err)
	}
}

func TestMemcacheProtocolReader_SizeLimit(t *testing.T) {
	t.Run("line", func(t *testing.T) {
		r := NewMemcacheProtocolReader(strings.NewReader("toolong"), 4, 3)
		defer r.Release()

		_, err := r.ReadLine()
		if err == nil || !strings.Contains(err.Error(), "max_item_size") {
			t.Fatalf("expected max_item_size error, got %v", err)
		}
	})

	t.Run("negative payload", func(t *testing.T) {
		r := NewMemcacheProtocolReader(bytes.NewReader(nil), 4, 3)
		defer r.Release()

		_, err := r.ReadFull(-1)
		if err == nil || !strings.Contains(err.Error(), "max_item_size") {
			t.Fatalf("expected max_item_size error, got %v", err)
		}
	})

	t.Run("payload boundary", func(t *testing.T) {
		r := NewMemcacheProtocolReader(bytes.NewReader(make([]byte, 6)), 4, 3)
		defer r.Release()

		if _, err := r.ReadFull(5); err != nil {
			t.Fatalf("maximum payload with terminator rejected: %v", err)
		}
		if _, err := r.ReadFull(6); err == nil || !strings.Contains(err.Error(), "max_item_size") {
			t.Fatalf("expected oversized payload error, got %v", err)
		}
	})
}

func TestMemcacheParseItemSize(t *testing.T) {
	p := &MemcacheProxy{maxItemSize: 3}
	for _, tc := range []struct {
		name  string
		value string
		valid bool
	}{
		{"zero", "0", true},
		{"maximum", "3", true},
		{"negative", "-1", false},
		{"over maximum", "4", false},
		{"overflow", "999999999999999999999999999999999999", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := p.parseItemSize([]byte(tc.value))
			if (err == nil) != tc.valid {
				t.Fatalf("parseItemSize(%q) error = %v, valid = %v", tc.value, err, tc.valid)
			}
		})
	}
}

func TestGetFields(t *testing.T) {
	p := &MemcacheProxy{
		backendMinConnections:    1,
		backendMaxConnections:    1,
		backendInputQueueSize:    1024,
		backendInflightQueueSize: 512,
		beMetricsCache:           make(map[string]*Metrics),
		fieldsPool: &sync.Pool{
			New: func() any {
				f := make([][]byte, 0, 16)
				return &f
			},
		},
		readyChan: make(chan struct{}),
	}
	line := []byte("get key1 key2  key3\r\n")
	fieldsPtr := p.getFields(line)
	fields := *fieldsPtr
	defer p.releaseFields(fieldsPtr)

	expected := []string{"get", "key1", "key2", "key3"}
	if len(fields) != len(expected) {
		t.Fatalf("Expected %d fields, got %d", len(expected), len(fields))
	}

	for i, v := range expected {
		if string(fields[i]) != v {
			t.Errorf("Field %d: expected %q, got %q", i, v, string(fields[i]))
		}
	}
}

func TestReadMemcacheResponseFull(t *testing.T) {
	p := &MemcacheProxy{
		backendMinConnections:    1,
		backendMaxConnections:    1,
		backendInputQueueSize:    1024,
		backendInflightQueueSize: 512,
		beMetricsCache:           make(map[string]*Metrics),
		fieldsPool: &sync.Pool{
			New: func() any {
				f := make([][]byte, 0, 16)
				return &f
			},
		},
		readyChan: make(chan struct{}),
	}
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{"Simple", "STORED\r\n", "STORED\r\n"},
		{"Value", "VALUE k 0 2\r\nv1\r\nEND\r\n", "VALUE k 0 2\r\nv1\r\nEND\r\n"},
		{"ValueMulti", "VALUE k1 0 2\r\nv1\r\nVALUE k2 0 2\r\nv2\r\nEND\r\n", "VALUE k1 0 2\r\nv1\r\nVALUE k2 0 2\r\nv2\r\nEND\r\n"},
		{"Stats", "STAT items 1\r\nSTAT bytes 100\r\nEND\r\n", "STAT items 1\r\nSTAT bytes 100\r\nEND\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewMemcacheProtocolReader(bytes.NewReader([]byte(tt.input)), 1024)
			defer r.Release()
			buf := new(bytes.Buffer)
			q := MemcacheQuery{}
			if tt.name == "Stats" {
				q.MultiLine = true
			}
			err := p.readMemcacheResponseFull(r, buf, q)
			if err != nil {
				t.Fatal(err)
			}
			if buf.String() != tt.expected {
				t.Errorf("Expected %q, got %q", tt.expected, buf.String())
			}
		})
	}
}

func TestReadMemcacheResponseFull_MalformedHeaders(t *testing.T) {
	p := &MemcacheProxy{
		backendMinConnections:    1,
		backendMaxConnections:    1,
		backendInputQueueSize:    1024,
		backendInflightQueueSize: 512,
		beMetricsCache:           make(map[string]*Metrics),
		fieldsPool: &sync.Pool{
			New: func() any {
				f := make([][]byte, 0, 16)
				return &f
			},
		},
		readyChan: make(chan struct{}),
	}

	malformedInputs := []struct {
		name  string
		input string
	}{
		{"TruncatedValue_3Fields", "VALUE key 0\r\ndata\r\nEND\r\n"},
		{"TruncatedValue_2Fields", "VALUE key\r\ndata\r\nEND\r\n"},
		{"TruncatedValue_1Field", "VALUE \r\ndata\r\nEND\r\n"},
		{"TruncatedVA_1Field", "VA \r\ndata\r\n"},
		{"NegativeValueSize", "VALUE key 0 -1\r\n\r\nEND\r\n"},
		{"NegativeVASize", "VA -1\r\n\r\n"},
	}

	for _, tt := range malformedInputs {
		t.Run(tt.name, func(t *testing.T) {
			r := NewMemcacheProtocolReader(bytes.NewReader([]byte(tt.input)), 1024)
			defer r.Release()
			buf := new(bytes.Buffer)
			q := MemcacheQuery{}
			err := p.readMemcacheResponseFull(r, buf, q)
			if err == nil {
				t.Fatalf("expected error for malformed input %q, got nil (buffer: %q)", tt.input, buf.String())
			}
		})
	}
}

func TestReleaseBuffer(t *testing.T) {
	var pool sync.Pool
	// 1. Test too small buffer
	smallBuf := bytes.NewBuffer(make([]byte, 0, 1024))
	releaseBufferToPool(smallBuf, &pool)
	// We can't easily check if it was put in the pool, but we can check if it was reset
	// actually Reset() is called AFTER the check.

	// 2. Test right size buffer
	okBuf := bytes.NewBuffer(make([]byte, 0, 4096))
	okBuf.WriteString("hello")
	releaseBufferToPool(okBuf, &pool)
	if okBuf.Len() != 0 {
		t.Errorf("Expected buffer to be reset, got len %d", okBuf.Len())
	}

	// 3. Test too big buffer
	bigBuf := bytes.NewBuffer(make([]byte, 0, 128*1024))
	bigBuf.WriteString("big")
	releaseBufferToPool(bigBuf, &pool)
	if bigBuf.Len() != 3 {
		t.Errorf("Expected buffer NOT to be reset (not released), got len %d", bigBuf.Len())
	}
}

func TestMemcacheProtocolReader_Release_LargeBuffer(t *testing.T) {
	p := &MemcacheProxy{bufferSize: 1024}
	r := p.newProtocolReader(bytes.NewReader(nil))
	// Grow buffer to be very large
	_, _ = r.ReadFull(128 * 1024) // This will read EOF but should grow the buffer
	r.Release()

	// Acquire a new reader, it shouldn't have the huge buffer if it came from the pool
	r2 := p.newProtocolReader(bytes.NewReader(nil))
	if cap(r2.buffer) > 64*1024 {
		t.Errorf("Expected reader buffer to be dropped, got cap %d", cap(r2.buffer))
	}
	r2.Release()
}

func TestMemcacheProxy_PoolsAreIsolated(t *testing.T) {
	small := &MemcacheProxy{bufferSize: 8 * 1024}
	large := &MemcacheProxy{bufferSize: 16 * 1024}

	smallWriter := small.newProtocolWriter(io.Discard)
	smallWriter.Release()
	largeWriter := large.newProtocolWriter(io.Discard)
	if largeWriter.Size() != 16*1024 {
		t.Fatalf("large writer reused %d-byte buffer, want %d", largeWriter.Size(), 16*1024)
	}
	largeWriter.Release()

	smallReader := small.newProtocolReader(bytes.NewReader(nil))
	smallReader.Release()
	largeReader := large.newProtocolReader(bytes.NewReader(nil))
	if largeReader.br.Size() != 16*1024 {
		t.Fatalf("large reader reused %d-byte buffer, want %d", largeReader.br.Size(), 16*1024)
	}
	largeReader.Release()

	smallBuffer := small.getBuffer()
	small.releaseBuffer(smallBuffer)
	largeBuffer := large.getBuffer()
	if largeBuffer.Cap() != 16*1024 {
		t.Fatalf("large buffer has capacity %d, want %d", largeBuffer.Cap(), 16*1024)
	}
	large.releaseBuffer(largeBuffer)
}
