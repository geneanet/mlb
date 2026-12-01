package memcache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mlb/backend"
	"mlb/config/validation"
	"mlb/metrics"
	"mlb/misc"
	"mlb/module"
	"mlb/system"
	"mlb/util"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/zclconf/go-cty/cty"
)

func init() {
	module.RegisterFactory("proxy", "memcache", newMemcacheProxy, validateMemcacheProxyConfig)
}

var _ backend.BackendListProvider = (*MemcacheProxy)(nil)

// MemcacheProxyConfig defines the HCL configuration for the Memcache proxy.
type MemcacheProxyConfig struct {
	ID                       string    `hcl:"id,label"`
	Source                   string    `hcl:"source"`
	Addresses                []string  `hcl:"addresses,optional"`
	ConnectTimeout           string    `hcl:"connect_timeout,optional"`
	BackendResponseTimeout   string    `hcl:"backend_response_timeout,optional"`
	CloseTimeout             string    `hcl:"close_timeout,optional"`
	BufferSize               cty.Value `hcl:"buffer_size,optional"`
	MaxItemSize              cty.Value `hcl:"max_item_size,optional"`
	ClientQueueSize          int       `hcl:"client_queue_size,optional"`
	BackendInputQueueSize    int       `hcl:"backend_input_queue_size,optional"`
	BackendInflightQueueSize int       `hcl:"backend_inflight_queue_size,optional"`
	BackendMinConnections    int       `hcl:"backend_min_connections,optional"`
	BackendMaxConnections    int       `hcl:"backend_max_connections,optional"`
	BackendTCPKeepAlive      string    `hcl:"backend_tcp_keepalive,optional"`
	MaxFieldsPerCommand      int       `hcl:"max_fields_per_command,optional"`
	FlushBackendWhenAdded    bool      `hcl:"flush_backend_when_added,optional"`
	LogBackendUpdates        bool      `hcl:"log_backend_updates,optional"`
}

// MemcacheProxy implements a Memcache-compatible proxy with consistent hashing support.
// It handles client connections, parses the Memcache protocol, and routes requests
// to backends based on the key using Ketama consistent hashing.
type MemcacheProxy struct {
	listener       system.Listener
	id             string
	source         string
	addresses      []string
	closeTimeout   time.Duration
	connectTimeout time.Duration
	// backendResponseTimeout bounds time spent waiting for one backend response.
	backendResponseTimeout time.Duration

	connectionsWG sync.WaitGroup

	ctx    context.Context
	cancel context.CancelFunc
	log    zerolog.Logger
	wg     *sync.WaitGroup

	backends                 *backend.Registry
	ring                     *memcacheHashRing
	backendUpdatesChan       chan backend.BackendUpdate
	backendUpdatesChanClosed chan struct{}
	backendFlushedChan       chan *backend.Backend
	backendConnectionPool    *MemcacheBackendConnectionPool

	bufferSize               int
	maxItemSize              int
	clientQueueSize          int
	backendInputQueueSize    int
	backendInflightQueueSize int
	backendMinConnections    int
	backendMaxConnections    int
	backendTCPKeepAlive      time.Duration
	flushBackendWhenAdded    bool
	fieldsPool               *sync.Pool
	readerPool               sync.Pool
	writerPool               sync.Pool
	bufferPool               sync.Pool
	beMetricsCache           map[string]*Metrics
	beMetricsMutex           sync.RWMutex
	readyChan                chan struct{}
}

// Metrics holds Prometheus metrics for a specific backend or frontend.
type Metrics struct {
	processed prometheus.Counter
	active    prometheus.Gauge
	bytesIn   prometheus.Counter
	bytesOut  prometheus.Counter
	cnxErrors prometheus.Counter
	requests  prometheus.Counter
}

// validateMemcacheProxyConfig validates the Memcache proxy configuration.
func validateMemcacheProxyConfig(tc *module.Config) hcl.Diagnostics {
	configBody := &MemcacheProxyConfig{}
	diags := gohcl.DecodeBody(tc.Config, tc.Ctx, configBody)
	validation.CheckRequiredString(&diags, configBody.Source, "source")
	for _, address := range configBody.Addresses {
		validation.CheckAddress(&diags, address, "addresses", true)
	}
	validation.CheckDuration(&diags, configBody.ConnectTimeout, "connect_timeout")
	validation.CheckPositiveDuration(&diags, configBody.BackendResponseTimeout, "backend_response_timeout")
	validation.CheckDuration(&diags, configBody.CloseTimeout, "close_timeout")
	validation.CheckDuration(&diags, configBody.BackendTCPKeepAlive, "backend_tcp_keepalive")
	validation.CheckByteSize(&diags, configBody.BufferSize, "buffer_size")
	validation.CheckByteSize(&diags, configBody.MaxItemSize, "max_item_size", 1)
	validation.CheckPositiveInteger(&diags, configBody.ClientQueueSize, "client_queue_size")
	validation.CheckPositiveInteger(&diags, configBody.BackendInputQueueSize, "backend_input_queue_size")
	validation.CheckPositiveInteger(&diags, configBody.BackendInflightQueueSize, "backend_inflight_queue_size")
	validation.CheckPositiveInteger(&diags, configBody.BackendMinConnections, "backend_min_connections")
	validation.CheckPositiveInteger(&diags, configBody.MaxFieldsPerCommand, "max_fields_per_command")
	if configBody.BackendMaxConnections != 0 {
		validation.CheckPositiveInteger(&diags, configBody.BackendMaxConnections, "backend_max_connections", max(1, configBody.BackendMinConnections))
	}
	return diags
}

// parseMemcacheProxyConfig parses the Memcache proxy configuration.
func parseMemcacheProxyConfig(tc *module.Config) *MemcacheProxyConfig {
	config := &MemcacheProxyConfig{}
	if diags := gohcl.DecodeBody(tc.Config, tc.Ctx, config); diags.HasErrors() {
		log.Error().Err(diags).Msg("failed to decode Memcache proxy config")
	}
	config.ID = tc.FullID()
	if config.ConnectTimeout == "" {
		config.ConnectTimeout = "0s"
	}
	if config.CloseTimeout == "" {
		config.CloseTimeout = "0s"
	}
	if config.BackendResponseTimeout == "" {
		config.BackendResponseTimeout = DefaultBackendResponseTimeout.String()
	}
	if config.BackendTCPKeepAlive == "" {
		config.BackendTCPKeepAlive = "5s"
	}

	if config.ClientQueueSize == 0 {
		config.ClientQueueSize = 64
	}
	if config.BackendInputQueueSize == 0 {
		config.BackendInputQueueSize = 1024
	}
	if config.BackendInflightQueueSize == 0 {
		config.BackendInflightQueueSize = 512
	}
	if config.BackendMinConnections == 0 {
		config.BackendMinConnections = 1
	}
	if config.BackendMaxConnections == 0 {
		config.BackendMaxConnections = config.BackendMinConnections
	}
	if config.BackendMaxConnections < config.BackendMinConnections {
		config.BackendMaxConnections = config.BackendMinConnections
	}
	if config.MaxFieldsPerCommand == 0 {
		config.MaxFieldsPerCommand = 16
	}
	return config
}

func newMemcacheProxy(tc *module.Config, wg *sync.WaitGroup, ctx context.Context) (any, error) {
	config := parseMemcacheProxyConfig(tc)

	p := &MemcacheProxy{
		listener:                 tc.Listener,
		id:                       config.ID,
		source:                   config.Source,
		addresses:                config.Addresses,
		clientQueueSize:          config.ClientQueueSize,
		backendInputQueueSize:    config.BackendInputQueueSize,
		backendInflightQueueSize: config.BackendInflightQueueSize,
		backendMinConnections:    config.BackendMinConnections,
		backendMaxConnections:    config.BackendMaxConnections,
		flushBackendWhenAdded:    config.FlushBackendWhenAdded,
		beMetricsCache:           make(map[string]*Metrics),
		log:                      log.With().Str("id", config.ID).Logger(),
		wg:                       wg,
		ring:                     newMemcacheHashRing(),
		backendUpdatesChan:       make(chan backend.BackendUpdate, 100),
		backendUpdatesChanClosed: make(chan struct{}),
		backendFlushedChan:       make(chan *backend.Backend, 100),
		fieldsPool: &sync.Pool{
			New: func() any {
				f := make([][]byte, 0, config.MaxFieldsPerCommand)
				return &f
			},
		},
		backends:  backend.NewRegistry(log.With().Str("id", config.ID).Logger(), config.LogBackendUpdates),
		readyChan: make(chan struct{}),
	}

	var err error
	p.bufferSize, _ = util.FromCtyByteSize(config.BufferSize)
	if p.bufferSize == 0 {
		p.bufferSize = 16384
	}
	p.maxItemSize, err = util.FromCtyByteSize(config.MaxItemSize)
	if err != nil {
		return nil, fmt.Errorf("invalid max_item_size: %w", err)
	}
	if config.MaxItemSize.IsNull() {
		p.maxItemSize = DefaultMaxItemSize
	} else if p.maxItemSize <= 0 {
		return nil, fmt.Errorf("max_item_size must be greater than zero")
	}
	p.connectTimeout, err = time.ParseDuration(config.ConnectTimeout)
	if err != nil {
		return nil, err
	}
	p.backendResponseTimeout, err = time.ParseDuration(config.BackendResponseTimeout)
	if err != nil {
		return nil, err
	}
	p.closeTimeout, err = time.ParseDuration(config.CloseTimeout)
	if err != nil {
		return nil, err
	}
	p.backendTCPKeepAlive, err = time.ParseDuration(config.BackendTCPKeepAlive)
	if err != nil {
		return nil, err
	}

	p.ctx, p.cancel = context.WithCancel(ctx)

	p.backendConnectionPool = NewMemcacheBackendConnectionPool(p)

	wg.Add(1)
	p.log.Info().Msg("Memcache proxy starting")

	// Background worker to handle backend updates and update the hash ring
	go func() {
		defer wg.Done()
		defer p.log.Info().Msg("Memcache proxy stopped")
		defer p.cancel()
		defer close(p.backendUpdatesChanClosed)

		flushing := make(map[string]*backend.Backend)

	mainloop:
		for {
			select {
			case upd := <-p.backendUpdatesChan:
				switch upd.Kind {
				case backend.UpdBackendAdded:
					if p.flushBackendWhenAdded {
						if _, ok := flushing[upd.Backend.Address]; ok {
							flushing[upd.Backend.Address] = upd.Backend.Clone()
							continue
						}
						flushing[upd.Backend.Address] = upd.Backend.Clone()
						go func(b *backend.Backend) {
							p.flushBackend(b)
							select {
							case p.backendFlushedChan <- b:
							case <-p.ctx.Done():
							}
						}(upd.Backend)
						continue
					}
					p.backends.Add(upd.Backend.Clone())
				case backend.UpdBackendModified:
					if p.flushBackendWhenAdded {
						if _, ok := flushing[upd.Backend.Address]; ok {
							flushing[upd.Backend.Address] = upd.Backend.Clone()
							continue
						}
					}
					p.backends.Add(upd.Backend.Clone())
				case backend.UpdBackendRemoved:
					if p.flushBackendWhenAdded {
						delete(flushing, upd.Address)
					}
					p.backends.Remove(upd.Address)
				}
				p.ring.update(p.backends.GetList())
				if p.backendConnectionPool != nil {
					go p.backendConnectionPool.Update()
				}

			case flushed := <-p.backendFlushedChan:
				if pending, ok := flushing[flushed.Address]; ok {
					delete(flushing, flushed.Address)
					p.backends.Add(pending)
					p.ring.update(p.backends.GetList())
					if p.backendConnectionPool != nil {
						go p.backendConnectionPool.Update()
					}
				}

			case <-p.ctx.Done():
				break mainloop
			}
		}
	}()

	return p, nil
}

// Bind initializes the backend update subscription and starts the listeners.
func (p *MemcacheProxy) Bind(modules module.ModulesRegistry) error {
	m, err := module.Get[backend.BackendUpdateProvider](modules, p.source)
	if err != nil {
		return err
	}
	m.ProvideUpdates(p)

	if p.wg != nil {
		p.wg.Add(1)
	}

	go func() {
		module.WaitReady(p.ctx, m)
		select {
		case <-p.ctx.Done():
			if p.wg != nil {
				p.wg.Done()
			}
			return
		default:
		}
		var listenersWG sync.WaitGroup
		// Listening to incoming connections only makes sense after backend providers are available
		for _, v := range p.addresses {
			if err := p.listen(v, &listenersWG); err != nil {
				p.log.Fatal().Err(err).Str("address", v).Msg("Failed to start listener")
			}
		}
		close(p.readyChan)

		go func() {
			if p.wg != nil {
				defer p.wg.Done()
			}
			defer p.cancel()
			listenersWG.Wait()
			p.log.Debug().Msg("All frontend listeners closed, waiting for active connections to close")
			p.connectionsWG.Wait()
		}()
	}()
	return nil
}

// Ready returns a channel that is closed when the proxy is ready.
func (p *MemcacheProxy) Ready() <-chan struct{} {
	return p.readyChan
}

// GetBackendList returns a list of current active backends.
func (p *MemcacheProxy) GetBackendList() []*backend.Backend {
	if p == nil || p.backends == nil {
		return nil
	}
	return p.backends.GetList()
}

// listen starts a TCP listener on the given address and accepts incoming connections.
func (p *MemcacheProxy) listen(address string, wg *sync.WaitGroup) error {
	p.log.Info().Str("address", address).Msg("Opening Frontend")

	feMetrics := &Metrics{
		processed: metrics.FeCnxProcessed.WithLabelValues(address, p.id),
		active:    metrics.FeActCnx.WithLabelValues(address, p.id),
		bytesIn:   metrics.FeBytesIn.WithLabelValues(address, p.id),
		bytesOut:  metrics.FeBytesOut.WithLabelValues(address, p.id),
		cnxErrors: metrics.FeCnxErrors.WithLabelValues(address, p.id),
		requests:  metrics.FeRequests.WithLabelValues(address, p.id),
	}

	// Bind
	listener, err := system.Listen(p.listener, "tcp", address)
	if err != nil {
		return err
	}

	context.AfterFunc(p.ctx, func() {
		_ = listener.Close()
	})

	wg.Add(1)
	go p.acceptLoop(listener, address, wg, feMetrics)

	return nil
}

func (p *MemcacheProxy) acceptLoop(listener net.Listener, address string, wg *sync.WaitGroup, feMetrics *Metrics) {
	defer p.log.Info().Str("address", address).Msg("Frontend closed")
	defer listener.Close()
	defer wg.Done()

	backoff := misc.NewExponentialBackoff(5*time.Millisecond, 1*time.Second, 2.0)

	for {
		conn, err := listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			break
		}
		if err != nil {
			select {
			case <-p.ctx.Done():
				return
			default:
			}

			delay := backoff.Get()
			p.log.Error().Err(err).Str("address", address).Dur("retrying_in", delay).Msg("Error accepting connection")

			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-p.ctx.Done():
				timer.Stop()
				return
			}
			continue
		}
		backoff.Reset()

		p.connectionsWG.Add(1)
		p.log.Debug().Stringer("peer", conn.RemoteAddr()).Msg("Accepting Frontend connection")
		go p.handleConnection(conn, feMetrics)
	}
}

// flushBackend sends a flush_all command to the backend upon connection.
func (p *MemcacheProxy) flushBackend(b *backend.Backend) {
	timeout := p.connectTimeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}

	ctx := p.ctx
	if ctx == nil {
		ctx = context.Background()
	}

	var d net.Dialer
	d.Timeout = timeout
	conn, err := d.DialContext(ctx, "tcp", b.Address)
	if err != nil {
		p.log.Warn().Err(err).Str("peer", b.Address).Msg("Unable to connect to backend for auto-flush")
		return
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		p.log.Warn().Err(err).Str("peer", b.Address).Msg("Failed to set deadline for auto-flush")
		return
	}

	if _, err := conn.Write([]byte("flush_all\r\n")); err != nil {
		p.log.Warn().Err(err).Str("peer", b.Address).Msg("Failed to send flush_all command")
		return
	}

	buf := make([]byte, 8)
	if _, err := conn.Read(buf); err != nil {
		p.log.Warn().Err(err).Str("peer", b.Address).Msg("Failed to read flush_all response")
	} else {
		p.log.Debug().Str("peer", b.Address).Msg("Backend flushed successfully on connect")
	}
}

// ReceiveUpdate receives a backend update and sends it to the background worker.
func (p *MemcacheProxy) ReceiveUpdate(upd backend.BackendUpdate) {
	select {
	case p.backendUpdatesChan <- upd:
	case <-p.backendUpdatesChanClosed:
	}
}

// handleConnection parses the Memcache protocol for a single client connection.
// It supports both the traditional ASCII protocol and the newer Meta Text protocol.
// Commands are routed to backends using Ketama consistent hashing based on the key.
// Storage commands with payloads (set, ms, etc.) are handled by reading the specified
// number of bytes before forwarding.
func (p *MemcacheProxy) handleConnection(connFront net.Conn, feMetrics *Metrics) {
	peerAddress := connFront.RemoteAddr()

	defer p.connectionsWG.Done()

	done := make(chan struct{})
	var closeOnce sync.Once

	closeConn := func() {
		closeOnce.Do(func() {
			p.log.Debug().Stringer("peer", peerAddress).Msg("Closing Frontend connection")
			close(done)
			err := connFront.Close()
			if err != nil && !errors.Is(err, net.ErrClosed) {
				p.log.Error().Err(err).Stringer("peer", peerAddress).Msg("Error while closing frontend connection")
			}
		})
	}
	defer closeConn()

	// If the proxy context is closed, close the connection context after a grace period
	stopGracefulClosing := context.AfterFunc(p.ctx, func() {
		p.log.Debug().Stringer("peer", peerAddress).Msg("Frontend closed, waiting for connection to end.")
		timer := time.NewTimer(p.closeTimeout)
		defer timer.Stop()

		select {
		case <-done:
			// Connection closed normally
			return
		case <-timer.C:
			p.log.Debug().Stringer("peer", peerAddress).Msg("Frontend close timeout reached, closing connection")
			closeConn()
		}
	})
	defer stopGracefulClosing()

	// Error handler
	defer func() {
		if r := recover(); r != nil {
			p.log.Error().Stringer("peer", peerAddress).Interface("error", r).Msg("Error while processing connection")
			// Prometheus
			feMetrics.cnxErrors.Inc()
		}
	}()

	// Prometheus
	feMetrics.processed.Inc()
	feMetrics.active.Inc()
	defer feMetrics.active.Dec()

	// Read response queue and write responses in order
	futureChan := make(chan chan MemcacheResponse, p.clientQueueSize)
	futureChanStop := make(chan struct{})
	defer close(futureChanStop) // Ensure no backend will block trying to send replies if the client connection is closed
	go func() {
		writer := p.newProtocolWriter(connFront)
		defer writer.Release()

		defer func() {
			for {
				select {
				case <-futureChan:
				default:
					return
				}
			}
		}()
		for {
			select {
			case respChan := <-futureChan:
				var response MemcacheResponse
				select {
				case response = <-respChan:
				case <-done:
					return
				}

				p.log.Debug().Uint64("queryId", response.query.id).Msg("Received response")
				n, err := writer.Write(response.item)
				response.Release() // ponytail: return pooled buffer
				if err != nil {
					select {
					case <-done:
						p.log.Debug().Err(err).Stringer("peer", peerAddress).Msg("Error while writing to client (connection closed)")
					default:
						if errors.Is(err, net.ErrClosed) {
							p.log.Debug().Err(err).Stringer("peer", peerAddress).Msg("Error while writing to client (connection closed)")
						} else {
							p.log.Error().Err(err).Stringer("peer", peerAddress).Msg("Unexpected error while writing to client")
						}
					}
					closeConn()
				}
				feMetrics.bytesOut.Add(float64(n))

				// ponytail: flush if no more responses are immediately available
				if len(futureChan) == 0 {
					if err := writer.Flush(); err != nil {
						closeConn()
					}
				}
			case <-done:
				return
			}
		}
	}()

	// Read queries
	reader := p.newProtocolReader(connFront)
	defer reader.Release()

	for {
		line, err := reader.ReadLine()
		if err == io.EOF || errors.Is(err, net.ErrClosed) {
			return
		} else if err != nil {
			p.log.Error().Err(err).Stringer("peer", peerAddress).Msg("Unexpected error while reading from the client")
			return
		}

		fieldsPtr := p.getFields(line)
		fields := *fieldsPtr
		if len(fields) == 0 {
			p.releaseFields(fieldsPtr)
			continue
		}

		feMetrics.requests.Inc()
		feMetrics.bytesIn.Add(float64(len(line)))

		// ponytail: in-place lowercase for the command
		cmd := fields[0]
		for i := 0; i < len(cmd); i++ {
			if cmd[i] >= 'A' && cmd[i] <= 'Z' {
				cmd[i] += 'a' - 'A'
			}
		}

		if bytes.Equal(cmd, []byte("quit")) {
			p.releaseFields(fieldsPtr)
			return
		}

		// Detect and strip noreply/q flags to force backend response while discarding it for the client
		isNoReply := false
		isMultiLine := false

		if bytes.Equal(cmd, []byte("stats")) {
			// ponytail: stats reset returns a single RESET line instead of END-terminated multi-line
			if len(fields) >= 2 && bytes.Equal(fields[1], []byte("reset")) {
				isMultiLine = false
			} else {
				isMultiLine = true
			}
		} else if bytes.Equal(cmd, []byte("ms")) || bytes.Equal(cmd, []byte("md")) || bytes.Equal(cmd, []byte("ma")) || bytes.Equal(cmd, []byte("me")) || bytes.Equal(cmd, []byte("mg")) {
			// Meta commands: look for 'q' flag case-insensitively
			for i := 2; i < len(fields); i++ {
				if len(fields[i]) == 1 && (fields[i][0]|0x20 == 'q') {
					isNoReply = true
					p.log.Debug().Str("cmd", string(cmd)).Msg("Detected quiet flag for Meta command, stripping it")
					fields[i][0] = ' '
				}
			}
		} else {
			// ASCII commands: look for 'noreply' flag case-insensitively as the last field
			if len(fields) > 1 {
				lastField := fields[len(fields)-1]
				if len(lastField) == 7 &&
					(lastField[0]|0x20 == 'n') && (lastField[1]|0x20 == 'o') && (lastField[2]|0x20 == 'r') &&
					(lastField[3]|0x20 == 'e') && (lastField[4]|0x20 == 'p') && (lastField[5]|0x20 == 'l') &&
					(lastField[6]|0x20 == 'y') {

					// Whitelist of commands supporting noreply
					if bytes.Equal(cmd, []byte("set")) || bytes.Equal(cmd, []byte("add")) || bytes.Equal(cmd, []byte("replace")) ||
						bytes.Equal(cmd, []byte("append")) || bytes.Equal(cmd, []byte("prepend")) || bytes.Equal(cmd, []byte("cas")) ||
						bytes.Equal(cmd, []byte("delete")) || bytes.Equal(cmd, []byte("incr")) || bytes.Equal(cmd, []byte("decr")) ||
						bytes.Equal(cmd, []byte("touch")) || bytes.Equal(cmd, []byte("flush_all")) || bytes.Equal(cmd, []byte("verbosity")) {

						isNoReply = true
						p.log.Debug().Str("cmd", string(cmd)).Msg("Detected noreply flag, stripping it")
						for i := range lastField {
							lastField[i] = ' '
						}
					}
				}
			}
		}

		// Create a channel for this specific query's response
		var reqRespChan chan MemcacheResponse
		if !isNoReply {
			reqRespChan = make(chan MemcacheResponse, 1)
			// Enqueue the future for the response writer
			select {
			case futureChan <- reqRespChan:
			case <-done:
				p.releaseFields(fieldsPtr)
				return
			}
		}

		// Create a query that will eventually reply to our reqRespChan
		query := NewMemcacheQuery(nil, reqRespChan, futureChanStop, isNoReply, isMultiLine)

		// Storage commands: <command> <key> <flags> <exptime> <bytes> [noreply]\r\n<data>\r\n
		// Supported: set, add, replace, append, prepend, cas
		if bytes.Equal(cmd, []byte("set")) || bytes.Equal(cmd, []byte("add")) || bytes.Equal(cmd, []byte("replace")) || bytes.Equal(cmd, []byte("append")) || bytes.Equal(cmd, []byte("prepend")) || bytes.Equal(cmd, []byte("cas")) {
			if len(fields) < 5 {
				_ = query.Reply([]byte("CLIENT_ERROR bad command line format\r\n"))
				query.Release()
				p.releaseFields(fieldsPtr)
				continue
			}
			// Parse the expected data size (fields[4])
			size, err := p.parseItemSize(fields[4])
			if err != nil {
				_ = query.Reply([]byte("CLIENT_ERROR bad command line format\r\n"))
				query.Release()
				p.releaseFields(fieldsPtr)
				continue
			}

			// ponytail: extract key and copy line BEFORE ReadFull, because ReadFull might reallocate reader.buffer
			// making fields and line pointers dangling.
			key := bytes.Clone(fields[1])
			buf := p.getBuffer()
			buf.Write(line)

			// Read the data payload + trailing \r\n
			payload, err := reader.ReadFull(size + 2)
			if err != nil {
				query.Release()
				p.releaseFields(fieldsPtr)
				p.releaseBuffer(buf)
				return
			}
			feMetrics.bytesIn.Add(float64(len(payload)))

			// Forward the full command (header + payload) to the appropriate backend
			buf.Write(payload)
			query.item = buf.Bytes()
			query.buffer = buf
			query.bufferPool = &p.bufferPool
			p.forwardSingle(query, key)
			p.releaseFields(fieldsPtr)
			continue
		}

		// Meta Set command: ms <key> <datalen> [flags]... \r\n<data>\r\n
		// The 'ms' command is part of the Memcache Meta Text protocol.
		// ponytail: ms uses field[2] for size, unlike standard storage commands.
		if bytes.Equal(cmd, []byte("ms")) {
			if len(fields) < 3 {
				_ = query.Reply([]byte("CLIENT_ERROR bad command line format\r\n"))
				query.Release()
				p.releaseFields(fieldsPtr)
				continue
			}
			// Parse the expected data size (fields[2])
			size, err := p.parseItemSize(fields[2])
			if err != nil {
				_ = query.Reply([]byte("CLIENT_ERROR bad command line format\r\n"))
				query.Release()
				p.releaseFields(fieldsPtr)
				continue
			}

			// ponytail: extract key and copy line BEFORE ReadFull
			key := bytes.Clone(fields[1])
			buf := p.getBuffer()
			buf.Write(line)

			// Read the data payload + trailing \r\n
			payload, err := reader.ReadFull(size + 2)
			if err != nil {
				query.Release()
				p.releaseFields(fieldsPtr)
				p.releaseBuffer(buf)
				return
			}
			feMetrics.bytesIn.Add(float64(len(payload)))

			// Forward to backend based on key
			buf.Write(payload)
			query.item = buf.Bytes()
			query.buffer = buf
			query.bufferPool = &p.bufferPool
			p.forwardSingle(query, key)
			p.releaseFields(fieldsPtr)
			continue
		}

		// Retrieval commands: get/gets <key>*\r\n
		if bytes.Equal(cmd, []byte("get")) || bytes.Equal(cmd, []byte("gets")) {
			if len(fields) < 2 {
				_ = query.Reply([]byte("CLIENT_ERROR bad command line format\r\n"))
				p.releaseFields(fieldsPtr)
				continue
			}
			p.handleMultiGet(query, string(cmd), fields[1:])
			p.releaseFields(fieldsPtr)
			continue
		}

		// Retrieval commands with exptime: gat/gats <exptime> <key>*\r\n
		if bytes.Equal(cmd, []byte("gat")) || bytes.Equal(cmd, []byte("gats")) {
			if len(fields) < 3 {
				_ = query.Reply([]byte("CLIENT_ERROR bad command line format\r\n"))
				p.releaseFields(fieldsPtr)
				continue
			}
			p.handleMultiGet(query, string(cmd)+" "+string(fields[1]), fields[2:])
			p.releaseFields(fieldsPtr)
			continue
		}

		// Flush all command: broadcast to all active backends in the cluster
		if bytes.Equal(cmd, []byte("flush_all")) {
			p.handleFlushAll(query, line)
			p.releaseFields(fieldsPtr)
			continue
		}

		// Other commands with a key (standard and meta)
		// Supported: delete, incr, decr, touch, mg (Meta Get), md (Meta Delete), ma (Meta Arithmetic), me (Meta Debug)
		if len(fields) > 1 && (bytes.Equal(cmd, []byte("delete")) || bytes.Equal(cmd, []byte("incr")) || bytes.Equal(cmd, []byte("decr")) || bytes.Equal(cmd, []byte("touch")) || bytes.Equal(cmd, []byte("mg")) || bytes.Equal(cmd, []byte("md")) || bytes.Equal(cmd, []byte("ma")) || bytes.Equal(cmd, []byte("me"))) {
			// Commands with a key are routed using the hash ring.
			// ponytail: using pooled buffer instead of bytes.Clone
			buf := p.getBuffer()
			buf.Write(line)
			query.item = buf.Bytes()
			query.buffer = buf
			query.bufferPool = &p.bufferPool
			p.forwardSingle(query, fields[1])
		} else {
			// Commands without a key or unknown commands (e.g., stats, version, mn)
			// are forwarded to a random backend.
			// ponytail: using pooled buffer instead of bytes.Clone
			buf := p.getBuffer()
			buf.Write(line)
			query.item = buf.Bytes()
			query.buffer = buf
			query.bufferPool = &p.bufferPool
			p.forwardSingle(query, nil)
		}
		p.releaseFields(fieldsPtr)
	}
}

func (p *MemcacheProxy) parseItemSize(field []byte) (int, error) {
	size, err := util.ParseSize(field)
	if err != nil {
		return 0, err
	}
	maxItemSize := p.maxItemSize
	if maxItemSize <= 0 {
		maxItemSize = DefaultMaxItemSize
	}
	if size < 0 {
		return 0, fmt.Errorf("negative memcache item size")
	}
	if size > maxItemSize {
		return 0, fmt.Errorf("memcache item exceeds max_item_size (%d bytes)", maxItemSize)
	}
	return size, nil
}

// forwardSingle routes a single command to a backend based on the key.
func (p *MemcacheProxy) forwardSingle(q MemcacheQuery, key []byte) {
	var b *backend.Backend
	if key != nil {
		b = p.ring.getBackend(key)
	} else {
		b = p.backends.GetRandom()
	}

	if b == nil {
		_ = q.Reply([]byte("SERVER_ERROR no backend available\r\n"))
		q.Release()
		return
	}

	conn := p.backendConnectionPool.Get(b.Address)
	if conn == nil {
		_ = q.Reply([]byte("SERVER_ERROR backend failure\r\n"))
		q.Release()
		return
	}

	err := conn.Query(q)
	if err != nil {
		_ = q.Reply([]byte("SERVER_ERROR backend failure\r\n"))
		q.Release()
		return
	}
}

// handleMultiGet routes a multi-get command by splitting it into multiple queries
// sent to the appropriate backends based on their keys.
func (p *MemcacheProxy) handleMultiGet(q MemcacheQuery, cmd string, keys [][]byte) {
	groups := make(map[*backend.Backend][][]byte)
	for _, k := range keys {
		b := p.ring.getBackend(k)
		if b != nil {
			// ponytail: clone keys because the original 'fields' slice points to recycled reader buffer
			groups[b] = append(groups[b], bytes.Clone(k))
		}
	}

	if len(groups) == 0 {
		_ = q.Reply([]byte("SERVER_ERROR no backend available\r\n"))
		return
	}

	type req struct {
		respChan chan MemcacheResponse
		stopChan chan struct{}
	}

	requests := make([]req, 0, len(groups))
	var wg sync.WaitGroup
	var backendErr error

	resultsChan := make(chan MemcacheResponse, len(groups))
	for b, bKeys := range groups {
		conn := p.backendConnectionPool.Get(b.Address)
		if conn == nil {
			p.log.Warn().Str("backend", b.Address).Msg("Unable to get backend connection for multi-get")
			if backendErr == nil {
				backendErr = fmt.Errorf("backend %s unavailable", b.Address)
			}
			continue
		}

		payload := []byte(cmd)
		for _, k := range bKeys {
			payload = append(payload, ' ')
			payload = append(payload, k...)
		}
		payload = append(payload, []byte("\r\n")...)

		respChan := make(chan MemcacheResponse, 1)
		respStopChan := make(chan struct{})
		bq := NewMemcacheQuery(payload, respChan, respStopChan, false, false)

		if err := conn.Query(bq); err != nil {
			close(respStopChan)
			p.log.Warn().Str("backend", b.Address).Err(err).Msg("Failed to query backend for multi-get")
			if backendErr == nil {
				backendErr = err
			}
			continue
		}

		requests = append(requests, req{respChan: respChan, stopChan: respStopChan})

		// ponytail: aggregate responses in parallel to avoid sequential head-of-line blocking
		wg.Add(1)
		go func(rc chan MemcacheResponse, sc chan struct{}) {
			defer wg.Done()
			select {
			case resp := <-rc:
				resultsChan <- resp
			case <-sc:
				// multi-get aborted
			case <-q.responseChanStop:
				// client disconnected
			}
		}(respChan, respStopChan)
	}

	if len(requests) == 0 {
		p.log.Warn().Int("groups", len(groups)).Msg("All backends failed for multi-get")
		_ = q.Reply([]byte("SERVER_ERROR backend failure\r\n"))
		return
	}

	if len(requests) < len(groups) {
		p.log.Warn().Int("requested_backends", len(groups)).Int("active_backends", len(requests)).Msg("Partial failure in multi-get: some backends could not be reached")
	}

	// ponytail: ensure all backend queries are either completed or aborted before returning.
	// This prevents phantom responses from leaking into futureChan.
	defer func() {
		for i := range requests {
			if requests[i].stopChan != nil {
				close(requests[i].stopChan)
			}
		}
		wg.Wait()
		close(resultsChan)
		// drain resultsChan to release buffers
		for resp := range resultsChan {
			resp.Release()
		}
	}()

	var combinedResponse bytes.Buffer
	for i := 0; i < len(requests); i++ {
		select {
		case resp := <-resultsChan:
			// find and close the corresponding stopChan
			for j := range requests {
				if requests[j].respChan == resp.query.responseChan {
					if requests[j].stopChan != nil {
						close(requests[j].stopChan)
						requests[j].stopChan = nil
					}
					break
				}
			}

			if resp.item != nil {
				// ponytail: fail the whole multi-get if any backend returns an error
				if bytes.HasPrefix(resp.item, []byte("ERROR")) || bytes.HasPrefix(resp.item, []byte("SERVER_ERROR")) || bytes.HasPrefix(resp.item, []byte("CLIENT_ERROR")) {
					if backendErr == nil {
						backendErr = errors.New(string(bytes.TrimRight(resp.item, "\r\n")))
					}
				} else if bytes.HasPrefix(resp.item, []byte("VALUE ")) || bytes.HasPrefix(resp.item, []byte("STAT ")) || bytes.HasPrefix(resp.item, []byte("ITEM ")) || bytes.HasPrefix(resp.item, []byte("VA ")) || bytes.HasPrefix(resp.item, []byte("HD ")) {
					// Strip the END\r\n from intermediate responses to combine them properly
					if bytes.HasSuffix(resp.item, []byte("END\r\n")) {
						combinedResponse.Write(resp.item[:len(resp.item)-5])
					} else {
						combinedResponse.Write(resp.item)
					}
				}
			}
			resp.Release() // ponytail: release only after writing to combinedResponse
		case <-q.responseChanStop:
			return
		}
	}

	if backendErr != nil {
		_ = q.Reply([]byte("SERVER_ERROR backend failure\r\n"))
		return
	}

	combinedResponse.Write([]byte("END\r\n"))
	_ = q.Reply(combinedResponse.Bytes())
}

// handleFlushAll broadcasts a flush_all command to all active backends in the cluster.
func (p *MemcacheProxy) handleFlushAll(q MemcacheQuery, line []byte) {
	backends := p.backends.GetList()
	if len(backends) == 0 {
		_ = q.Reply([]byte("SERVER_ERROR no backend available\r\n"))
		q.Release()
		return
	}

	type req struct {
		respChan chan MemcacheResponse
		stopChan chan struct{}
	}

	payload := bytes.Clone(line)
	requests := make([]req, 0, len(backends))
	var wg sync.WaitGroup
	var hasError bool
	var backendErr error

	resultsChan := make(chan MemcacheResponse, len(backends))
	for _, b := range backends {
		conn := p.backendConnectionPool.Get(b.Address)
		if conn == nil {
			hasError = true
			continue
		}

		respChan := make(chan MemcacheResponse, 1)
		respStopChan := make(chan struct{})
		bq := NewMemcacheQuery(payload, respChan, respStopChan, false, false)

		if err := conn.Query(bq); err != nil {
			close(respStopChan)
			hasError = true
			if backendErr == nil {
				backendErr = err
			}
			continue
		}

		requests = append(requests, req{respChan: respChan, stopChan: respStopChan})

		wg.Add(1)
		go func(rc chan MemcacheResponse, sc chan struct{}) {
			defer wg.Done()
			select {
			case resp := <-rc:
				resultsChan <- resp
			case <-sc:
			case <-q.responseChanStop:
			}
		}(respChan, respStopChan)
	}

	defer func() {
		for i := range requests {
			if requests[i].stopChan != nil {
				close(requests[i].stopChan)
			}
		}
		wg.Wait()
		close(resultsChan)
		for resp := range resultsChan {
			resp.Release()
		}
	}()

	for i := 0; i < len(requests); i++ {
		select {
		case resp := <-resultsChan:
			for j := range requests {
				if requests[j].respChan == resp.query.responseChan {
					if requests[j].stopChan != nil {
						close(requests[j].stopChan)
						requests[j].stopChan = nil
					}
					break
				}
			}

			if resp.item != nil {
				if bytes.HasPrefix(resp.item, []byte("ERROR")) || bytes.HasPrefix(resp.item, []byte("SERVER_ERROR")) || bytes.HasPrefix(resp.item, []byte("CLIENT_ERROR")) {
					if backendErr == nil {
						backendErr = errors.New(string(bytes.TrimRight(resp.item, "\r\n")))
					}
				}
			}
			resp.Release()
		case <-q.responseChanStop:
			return
		}
	}

	if len(requests) == 0 || hasError {
		if backendErr != nil {
			_ = q.Reply([]byte(fmt.Sprintf("SERVER_ERROR backend failure: %v\r\n", backendErr)))
		} else {
			_ = q.Reply([]byte("SERVER_ERROR backend failure\r\n"))
		}
		return
	}

	if backendErr != nil {
		_ = q.Reply([]byte(fmt.Sprintf("SERVER_ERROR backend failure: %v\r\n", backendErr)))
		return
	}

	_ = q.Reply([]byte("OK\r\n"))
}

func (p *MemcacheProxy) getBackendMetrics(backendAddress string) *Metrics {
	p.beMetricsMutex.Lock()
	defer p.beMetricsMutex.Unlock()

	beM, exists := p.beMetricsCache[backendAddress]
	if !exists {
		beM = &Metrics{
			processed: metrics.BeCnxProcessed.WithLabelValues(backendAddress, p.id),
			active:    metrics.BeActCnx.WithLabelValues(backendAddress, p.id),
			bytesIn:   metrics.BeBytesIn.WithLabelValues(backendAddress, p.id),
			bytesOut:  metrics.BeBytesOut.WithLabelValues(backendAddress, p.id),
			requests:  metrics.BeRequests.WithLabelValues(backendAddress, p.id),
		}
		p.beMetricsCache[backendAddress] = beM
	}
	return beM
}
