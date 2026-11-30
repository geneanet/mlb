package redis

import (
	"bufio"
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
	module.RegisterFactory("proxy", "redis", newRedisProxy, validateRedisProxyConfig)
}

var _ backend.BackendListProvider = (*RedisProxy)(nil)

// RedisProxy implements a Redis protocol proxy.
type RedisProxy struct {
	listener                 system.Listener
	id                       string
	addresses                []string
	source                   string
	closeTimeout             time.Duration
	connectTimeout           time.Duration
	backendWaitTimeout       time.Duration
	backendTCPKeepAlive      time.Duration
	connectionsWG            sync.WaitGroup
	ctx                      context.Context
	cancel                   context.CancelFunc
	log                      zerolog.Logger
	wg                       *sync.WaitGroup
	backendUpdatesChan       chan backend.BackendUpdate
	backendUpdatesChanClosed chan struct{}
	backends                 *backend.Registry
	bufferSize               int
	maxReusedBufferSize      int
	maxMessageSize           int
	readerPool               sync.Pool
	writerPool               sync.Pool
	bufferPool               sync.Pool
	backendConnectionPool    *RedisBackendConnectionPool
	preconnect               int
	idleTimeout              time.Duration
	idleCleanupPeriod        time.Duration
	healthcheck              bool
	healthcheckTimeout       time.Duration
	resetTimeout             time.Duration
	closeOnBackendRemoval    bool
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

// RedisProxyConfig defines the HCL configuration for the Redis proxy.
type RedisProxyConfig struct {
	ID                    string    `hcl:"id,label"`
	Source                string    `hcl:"source"`
	Addresses             []string  `hcl:"addresses,optional"`
	ConnectTimeout        string    `hcl:"connect_timeout,optional"`
	CloseTimeout          string    `hcl:"close_timeout,optional"`
	BackendWaitTimeout    string    `hcl:"backend_wait_timeout,optional"`
	BackendTCPKeepAlive   string    `hcl:"backend_tcp_keepalive,optional"`
	BufferSize            cty.Value `hcl:"buffer_size,optional"`
	MaxReusedBufferSize   cty.Value `hcl:"max_reused_buffer_size,optional"`
	MaxMessageSize        cty.Value `hcl:"max_message_size,optional"`
	Preconnect            int       `hcl:"preconnect,optional"`
	IdleTimeout           string    `hcl:"idle_timeout,optional"`
	IdleCleanupPeriod     string    `hcl:"idle_cleanup_period,optional"`
	Healthcheck           bool      `hcl:"healthcheck,optional"`
	HealthcheckTimeout    string    `hcl:"healthcheck_timeout,optional"`
	ResetTimeout          string    `hcl:"reset_timeout,optional"`
	LogBackendUpdates     bool      `hcl:"log_backend_updates,optional"`
	CloseOnBackendRemoval bool      `hcl:"close_on_backend_removal,optional"`
	bufferSize            int
	maxReusedBufferSize   int
}

// validateRedisProxyConfig validates the Redis proxy configuration.
func validateRedisProxyConfig(tc *module.Config) hcl.Diagnostics {
	configBody := &RedisProxyConfig{}
	diags := gohcl.DecodeBody(tc.Config, tc.Ctx, configBody)

	validation.CheckRequiredString(&diags, configBody.Source, "source")
	for _, address := range configBody.Addresses {
		validation.CheckAddress(&diags, address, "addresses", true)
	}
	validation.CheckPositiveInteger(&diags, configBody.Preconnect, "preconnect")
	validation.CheckDuration(&diags, configBody.ConnectTimeout, "connect_timeout")
	validation.CheckDuration(&diags, configBody.CloseTimeout, "close_timeout")
	validation.CheckDuration(&diags, configBody.BackendWaitTimeout, "backend_wait_timeout")
	validation.CheckDuration(&diags, configBody.BackendTCPKeepAlive, "backend_tcp_keepalive")
	validation.CheckDuration(&diags, configBody.IdleTimeout, "idle_timeout")
	validation.CheckPositiveDuration(&diags, configBody.IdleCleanupPeriod, "idle_cleanup_period")
	validation.CheckPositiveDuration(&diags, configBody.HealthcheckTimeout, "healthcheck_timeout")
	validation.CheckPositiveDuration(&diags, configBody.ResetTimeout, "reset_timeout")
	validation.CheckByteSize(&diags, configBody.BufferSize, "buffer_size")
	validation.CheckByteSize(&diags, configBody.MaxMessageSize, "max_message_size", 1)

	bs, _ := util.FromCtyByteSize(configBody.BufferSize)
	mbs, _ := util.FromCtyByteSize(configBody.MaxReusedBufferSize)
	minReused := 0
	if mbs != 0 {
		minReused = bs
		if bs == 0 {
			minReused = DefaultBufferSize
		}
	}
	validation.CheckByteSize(&diags, configBody.MaxReusedBufferSize, "max_reused_buffer_size", minReused)

	return diags
}

// parseRedisProxyConfig parses the Redis proxy configuration.
func parseRedisProxyConfig(tc *module.Config) *RedisProxyConfig {
	config := &RedisProxyConfig{}
	if diags := gohcl.DecodeBody(tc.Config, tc.Ctx, config); diags.HasErrors() {
		log.Error().Err(diags).Msg("failed to decode Redis proxy config")
	}
	config.ID = tc.FullID()
	if config.ConnectTimeout == "" {
		config.ConnectTimeout = "5s"
	}
	if config.CloseTimeout == "" {
		config.CloseTimeout = "30s"
	}
	if config.BackendWaitTimeout == "" {
		config.BackendWaitTimeout = "0s"
	}
	if config.BackendTCPKeepAlive == "" {
		config.BackendTCPKeepAlive = "5s"
	}

	bs, _ := util.FromCtyByteSize(config.BufferSize)
	if bs == 0 {
		bs = DefaultBufferSize
	}
	config.bufferSize = bs

	mbs, _ := util.FromCtyByteSize(config.MaxReusedBufferSize)
	if mbs == 0 {
		mbs = DefaultMaxReusedBufferSize
	}
	if mbs < bs {
		mbs = bs
	}
	config.maxReusedBufferSize = mbs

	if config.IdleTimeout == "" {
		config.IdleTimeout = "5m"
	}
	if config.IdleCleanupPeriod == "" {
		config.IdleCleanupPeriod = "10s"
	}
	if config.HealthcheckTimeout == "" {
		config.HealthcheckTimeout = "1s"
	}
	if config.ResetTimeout == "" {
		config.ResetTimeout = "2s"
	}
	return config
}

func newRedisProxy(tc *module.Config, wg *sync.WaitGroup, ctx context.Context) (any, error) {
	config := parseRedisProxyConfig(tc)

	maxMessageSize, err := util.FromCtyByteSize(config.MaxMessageSize)
	if err != nil {
		return nil, fmt.Errorf("invalid max_message_size: %w", err)
	}
	if config.MaxMessageSize.IsNull() {
		maxMessageSize = DefaultMaxMessageSize
	} else if maxMessageSize <= 0 {
		return nil, fmt.Errorf("max_message_size must be greater than zero")
	}

	p := &RedisProxy{
		listener:                 tc.Listener,
		id:                       config.ID,
		addresses:                config.Addresses,
		log:                      log.With().Str("id", config.ID).Logger(),
		bufferSize:               config.bufferSize,
		maxReusedBufferSize:      config.maxReusedBufferSize,
		maxMessageSize:           maxMessageSize,
		source:                   config.Source,
		preconnect:               config.Preconnect,
		healthcheck:              config.Healthcheck,
		closeOnBackendRemoval:    config.CloseOnBackendRemoval,
		wg:                       wg,
		backendUpdatesChan:       make(chan backend.BackendUpdate, 100),
		backendUpdatesChanClosed: make(chan struct{}),
		beMetricsCache:           make(map[string]*Metrics),
		backends:                 backend.NewRegistry(log.With().Str("id", config.ID).Logger(), config.LogBackendUpdates),
		readyChan:                make(chan struct{}),
	}

	p.connectTimeout, err = time.ParseDuration(config.ConnectTimeout)
	if err != nil {
		return nil, err
	}
	p.closeTimeout, err = time.ParseDuration(config.CloseTimeout)
	if err != nil {
		return nil, err
	}
	p.backendWaitTimeout, err = time.ParseDuration(config.BackendWaitTimeout)
	if err != nil {
		return nil, err
	}
	p.backendTCPKeepAlive, err = time.ParseDuration(config.BackendTCPKeepAlive)
	if err != nil {
		return nil, err
	}
	p.idleTimeout, err = time.ParseDuration(config.IdleTimeout)
	if err != nil {
		return nil, err
	}
	p.idleCleanupPeriod, err = time.ParseDuration(config.IdleCleanupPeriod)
	if err != nil {
		return nil, err
	}
	p.healthcheckTimeout, err = time.ParseDuration(config.HealthcheckTimeout)
	if err != nil {
		return nil, err
	}
	p.resetTimeout, err = time.ParseDuration(config.ResetTimeout)
	if err != nil {
		return nil, err
	}

	p.ctx, p.cancel = context.WithCancel(ctx)

	p.beMetricsCache = make(map[string]*Metrics)
	p.backendConnectionPool = NewRedisBackendConnectionPool(p)

	wg.Add(1)
	p.log.Info().Msg("Redis proxy starting")

	go func() {
		defer wg.Done()
		defer p.log.Info().Msg("Redis proxy stopped")
		defer p.cancel()
		defer close(p.backendUpdatesChanClosed)

	mainloop:
		for {
			select {
			case upd := <-p.backendUpdatesChan: // Backend changed
				switch upd.Kind {
				case backend.UpdBackendAdded:
					p.backends.Add(upd.Backend.Clone())
				case backend.UpdBackendModified:
					p.backends.Update(upd.Backend.Clone())
				case backend.UpdBackendRemoved:
					p.backends.Remove(upd.Address)
				}
				go p.backendConnectionPool.Update()

			case <-p.ctx.Done(): // Context cancelled
				break mainloop
			}
		}
	}()

	return p, nil
}

func (p *RedisProxy) listen(address string, wg *sync.WaitGroup) error {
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
		p.log.Debug().Str("address", address).Msg("Closing Frontend listener")
		_ = listener.Close()
	})

	wg.Add(1)
	go p.acceptLoop(listener, address, wg, feMetrics)

	return nil
}

func (p *RedisProxy) acceptLoop(listener net.Listener, address string, wg *sync.WaitGroup, feMetrics *Metrics) {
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
		go p.handleConnection(conn, feMetrics)
	}
}

func (p *RedisProxy) newProtocolReader(r io.Reader) *RedisProtocolReader {
	if p == nil {
		return NewRedisProtocolReader(r, DefaultBufferSize)
	}
	bufSize := p.bufferSize
	if bufSize <= 0 {
		bufSize = DefaultBufferSize
	}
	maxReused := p.maxReusedBufferSize
	if maxReused <= 0 {
		maxReused = DefaultMaxReusedBufferSize
	}
	maxMessageSize := p.maxMessageSize
	if maxMessageSize <= 0 {
		maxMessageSize = DefaultMaxMessageSize
	}

	if v := p.readerPool.Get(); v != nil {
		pr := v.(*RedisProtocolReader)
		pr.br.Reset(r)
		pr.buffer = nil
		pr.bufferSize = bufSize
		pr.maxReusedBufferSize = maxReused
		pr.maxMessageSize = maxMessageSize
		pr.stack = pr.stackBuf[:0]
		return pr
	}

	pr := &RedisProtocolReader{
		br:                  bufio.NewReaderSize(r, bufSize),
		bufferSize:          bufSize,
		maxReusedBufferSize: maxReused,
		maxMessageSize:      maxMessageSize,
		pool:                &p.readerPool,
		bufPool:             &p.bufferPool,
	}
	pr.stack = pr.stackBuf[:0]
	return pr
}

func (p *RedisProxy) newProtocolWriter(w io.Writer) *RedisProtocolWriter {
	if p == nil {
		return NewRedisProtocolWriter(w, DefaultBufferSize)
	}
	bufSize := p.bufferSize
	if bufSize <= 0 {
		bufSize = DefaultBufferSize
	}

	if v := p.writerPool.Get(); v != nil {
		pw := v.(*RedisProtocolWriter)
		pw.Reset(w)
		return pw
	}

	return &RedisProtocolWriter{
		Writer: bufio.NewWriterSize(w, bufSize),
		pool:   &p.writerPool,
	}
}

func (p *RedisProxy) releaseBuffer(b []byte) {
	if p == nil {
		ReleaseBuffer(b)
		return
	}
	releaseBufferToPool(b, p.maxReusedBufferSize, &p.bufferPool)
}

func (p *RedisProxy) pipe(input net.Conn, output net.Conn, done chan struct{}, stop chan struct{}, backendConnection *RedisBackendConnection, inMetrics *Metrics, outMetrics *Metrics) {
	// Signal completion
	defer close(done)

	// Recover from unexpected panics to prevent proxy crashes
	defer func() {
		if r := recover(); r != nil {
			p.log.Error().Stringer("input", input.RemoteAddr()).Stringer("output", output.RemoteAddr()).Interface("error", r).Msg("Error while processing pipe")
		}
	}()

	reader := p.newProtocolReader(input)
	defer reader.Release()
	writer := p.newProtocolWriter(output)
	defer writer.Release()

	for {
		item, readErr := reader.ReadMessage(true)
		if readErr != nil {
			// Only network errors can be caused by stopping the other pipe.
			var netErr net.Error
			if errors.As(readErr, &netErr) {
				select {
				case <-stop:
					p.releaseBuffer(item)
					return
				default:
				}
			}

			if !errors.Is(readErr, io.EOF) && !errors.Is(readErr, net.ErrClosed) {
				backendConnection.fail(fmt.Errorf("error reading Redis message from pipe: %w", readErr))
			}
			p.releaseBuffer(item)
			return
		}
		inMetrics.requests.Inc()
		inMetrics.bytesIn.Add(float64(len(item)))

		nbytes, writeErr := writer.Write(item)
		if writeErr == nil {
			writeErr = writer.Flush()
		}
		if writeErr != nil {
			if output == backendConnection.conn {
				backendConnection.fail(fmt.Errorf("error writing Redis message to backend: %w", writeErr))
			}
			select {
			case <-stop:
				// Silence write errors when we are stopping
				p.releaseBuffer(item)
				return
			default:
			}

			if !errors.Is(writeErr, net.ErrClosed) {
				p.log.Error().Stringer("input", input.RemoteAddr()).Stringer("output", output.RemoteAddr()).Err(writeErr).Msg("Error writing Redis message to pipe")
			}
			p.releaseBuffer(item)
			return
		}
		outMetrics.bytesOut.Add(float64(nbytes))

		p.releaseBuffer(item)
	}
}

func (p *RedisProxy) handleConnection(connFront net.Conn, feMetrics *Metrics) {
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
			p.log.Warn().Stringer("peer", peerAddress).Msg("Frontend close timeout reached, closing connection")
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

	// Get Backend Connection (pinned for the duration of frontend connection)
	p.log.Debug().Stringer("peer", peerAddress).Msg("Getting backend connection from pool")
	backendConnection, err := p.backendConnectionPool.Get(p.ctx)
	if err != nil {
		p.log.Error().Err(err).Stringer("peer", peerAddress).Msg("No backend found")
		feMetrics.cnxErrors.Inc()
		return
	}
	p.log.Debug().Stringer("peer", peerAddress).Str("backend", backendConnection.backend.Address).Msg("Using backend connection")
	defer backendConnection.ResetAndRelease()
	beMetrics := backendConnection.metrics

	// Pipe the connections both ways
	doneFrontBack := make(chan struct{})
	doneBackFront := make(chan struct{})
	stopPipes := make(chan struct{})

	go p.pipe(connFront, backendConnection.conn, doneFrontBack, stopPipes, backendConnection, feMetrics, beMetrics)
	go p.pipe(backendConnection.conn, connFront, doneBackFront, stopPipes, backendConnection, beMetrics, feMetrics)

	// Wait for one pipe to end, the context to be cancelled, or the backend to be removed
	var backendCtxDone <-chan struct{}
	if p.closeOnBackendRemoval && backendConnection.backend.Ctx != nil {
		backendCtxDone = backendConnection.backend.Ctx.Done()
	}

	select {
	case <-doneFrontBack:
	case <-doneBackFront:
	case <-done:
	case <-backendCtxDone:
		p.log.Debug().Stringer("peer", peerAddress).Msg("Backend removed, closing frontend connection")
	}

	// Safely stop pipes before returning the backend connection to the pool.
	// We close the stop channel and the frontend connection, and set a deadline
	// on the backend connection to unblock any pending Read or Write calls in the pipes.
	close(stopPipes)
	closeConn()
	_ = backendConnection.conn.SetDeadline(time.Now())

	// Wait for pipes to finish
	<-doneFrontBack
	<-doneBackFront

	// Reset deadline for future use
	_ = backendConnection.conn.SetDeadline(time.Time{})
}

func (p *RedisProxy) getBackendMetrics(backendAddress string) *Metrics {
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

func (p *RedisProxy) ReceiveUpdate(upd backend.BackendUpdate) {
	select {
	case p.backendUpdatesChan <- upd:
	case <-p.backendUpdatesChanClosed:
	}
}

func (p *RedisProxy) Bind(modules module.ModulesRegistry) error {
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
func (p *RedisProxy) Ready() <-chan struct{} {
	return p.readyChan
}

// GetBackendList returns a list of current active backends.
func (p *RedisProxy) GetBackendList() []*backend.Backend {
	if p == nil || p.backends == nil {
		return nil
	}
	return p.backends.GetList()
}
