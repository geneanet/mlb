package tcp

import (
	"context"
	"errors"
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
	module.RegisterFactory("proxy", "tcp", newTCPProxy, validateTCPProxyConfig)
}

// ProxyTCP implements a TCP level proxy.
type ProxyTCP struct {
	listener              system.Listener
	id                    string
	addresses             []string
	sources               []string
	backendProviders      []backend.BackendProvider
	closeTimeout          time.Duration
	halfCloseTimeout      time.Duration
	connectTimeout        time.Duration
	clientTimeout         time.Duration
	serverTimeout         time.Duration
	timeoutMargin         time.Duration
	connectionsWG         sync.WaitGroup
	ctx                   context.Context
	cancel                context.CancelFunc
	log                   zerolog.Logger
	wg                    *sync.WaitGroup
	bufferSize            int
	bufferPool            sync.Pool
	beMetricsCache        map[string]*Metrics
	beMetricsMutex        sync.RWMutex
	closeOnBackendRemoval bool
	backendTCPKeepAlive   time.Duration
	readyChan             chan struct{}
}

// Metrics holds Prometheus metrics for a specific backend.
type Metrics struct {
	processed prometheus.Counter
	active    prometheus.Gauge
	bytesIn   prometheus.Counter
	bytesOut  prometheus.Counter
	cnxErrors prometheus.Counter
}

// TCPProxyConfig defines the HCL configuration for the TCP proxy.
type TCPProxyConfig struct {
	ID                    string    `hcl:"id,label"`
	Sources               []string  `hcl:"sources,optional"`
	Source                string    `hcl:"source,optional"`
	BackupSource          string    `hcl:"backup_source,optional"`
	Addresses             []string  `hcl:"addresses,optional"`
	ConnectTimeout        string    `hcl:"connect_timeout,optional"`
	ClientTimeout         string    `hcl:"client_timeout,optional"`
	ServerTimeout         string    `hcl:"server_timeout,optional"`
	CloseTimeout          string    `hcl:"close_timeout,optional"`
	HalfCloseTimeout      string    `hcl:"half_close_timeout,optional"`
	TimeoutMargin         string    `hcl:"timeout_margin,optional"`
	BufferSize            cty.Value `hcl:"buffer_size,optional"`
	CloseOnBackendRemoval bool      `hcl:"close_on_backend_removal,optional"`
	BackendTCPKeepAlive   string    `hcl:"backend_tcp_keepalive,optional"`
}

// validateTCPProxyConfig validates the TCP proxy configuration.
func validateTCPProxyConfig(tc *module.Config) hcl.Diagnostics {
	configBody := &TCPProxyConfig{}
	diags := gohcl.DecodeBody(tc.Config, tc.Ctx, configBody)

	if len(configBody.Sources) == 0 && configBody.Source == "" {
		diags = append(diags, &hcl.Diagnostic{
			Severity: hcl.DiagError,
			Summary:  "Missing source configuration",
			Detail:   "Either 'sources' or 'source' must be defined.",
		})
	}
	for _, source := range configBody.Sources {
		validation.CheckRequiredString(&diags, source, "sources")
	}
	if configBody.Source != "" {
		validation.CheckRequiredString(&diags, configBody.Source, "source")
	}
	if configBody.BackupSource != "" {
		validation.CheckRequiredString(&diags, configBody.BackupSource, "backup_source")
	}
	for _, address := range configBody.Addresses {
		validation.CheckAddress(&diags, address, "addresses", true)
	}

	validation.CheckDuration(&diags, configBody.ConnectTimeout, "connect_timeout")
	validation.CheckDuration(&diags, configBody.ClientTimeout, "client_timeout")
	validation.CheckDuration(&diags, configBody.ServerTimeout, "server_timeout")
	validation.CheckDuration(&diags, configBody.CloseTimeout, "close_timeout")
	validation.CheckDuration(&diags, configBody.HalfCloseTimeout, "half_close_timeout")
	validation.CheckDuration(&diags, configBody.TimeoutMargin, "timeout_margin")
	validation.CheckDuration(&diags, configBody.BackendTCPKeepAlive, "backend_tcp_keepalive")
	validation.CheckByteSize(&diags, configBody.BufferSize, "buffer_size")

	return diags
}

// parseTCPProxyConfig parses the TCP proxy configuration.
func parseTCPProxyConfig(tc *module.Config) *TCPProxyConfig {
	config := &TCPProxyConfig{}
	if diags := gohcl.DecodeBody(tc.Config, tc.Ctx, config); diags.HasErrors() {
		log.Error().Err(diags).Msg("failed to decode TCP proxy config")
	}
	config.ID = tc.FullID()

	// Handle backward compatibility for source and backup_source
	if len(config.Sources) == 0 && config.Source != "" {
		config.Sources = []string{config.Source}
		if config.BackupSource != "" {
			config.Sources = append(config.Sources, config.BackupSource)
		}
	}

	if config.ConnectTimeout == "" {
		config.ConnectTimeout = "0s"
	}
	if config.ClientTimeout == "" {
		config.ClientTimeout = "0s"
	}
	if config.ServerTimeout == "" {
		config.ServerTimeout = "0s"
	}
	if config.CloseTimeout == "" {
		config.CloseTimeout = "0s"
	}
	if config.HalfCloseTimeout == "" {
		config.HalfCloseTimeout = "5s"
	}
	if config.BackendTCPKeepAlive == "" {
		config.BackendTCPKeepAlive = "5s"
	}
	if config.TimeoutMargin == "" {
		config.TimeoutMargin = "1s"
	}
	return config
}

func newTCPProxy(tc *module.Config, wg *sync.WaitGroup, ctx context.Context) (any, error) {
	config := parseTCPProxyConfig(tc)

	p := &ProxyTCP{
		listener:              tc.Listener,
		id:                    config.ID,
		addresses:             config.Addresses,
		log:                   log.With().Str("id", config.ID).Logger(),
		sources:               config.Sources,
		wg:                    wg,
		beMetricsCache:        make(map[string]*Metrics),
		closeOnBackendRemoval: config.CloseOnBackendRemoval,
		readyChan:             make(chan struct{}),
	}

	var err error

	p.bufferSize, _ = util.FromCtyByteSize(config.BufferSize)
	if p.bufferSize == 0 {
		p.bufferSize = 32768
	}

	p.connectTimeout, err = time.ParseDuration(config.ConnectTimeout)
	if err != nil {
		return nil, err
	}
	p.backendTCPKeepAlive, err = time.ParseDuration(config.BackendTCPKeepAlive)
	if err != nil {
		return nil, err
	}
	p.clientTimeout, err = time.ParseDuration(config.ClientTimeout)
	if err != nil {
		return nil, err
	}
	p.serverTimeout, err = time.ParseDuration(config.ServerTimeout)
	if err != nil {
		return nil, err
	}
	p.closeTimeout, err = time.ParseDuration(config.CloseTimeout)
	if err != nil {
		return nil, err
	}
	p.halfCloseTimeout, err = time.ParseDuration(config.HalfCloseTimeout)
	if err != nil {
		return nil, err
	}
	p.timeoutMargin, err = time.ParseDuration(config.TimeoutMargin)
	if err != nil {
		return nil, err
	}

	p.ctx, p.cancel = context.WithCancel(ctx)

	p.bufferPool = sync.Pool{
		New: func() any {
			return &bufferWrapper{buf: make([]byte, p.bufferSize)}
		},
	}

	return p, nil
}

func (p *ProxyTCP) listen(address string, wg *sync.WaitGroup) error {
	p.log.Info().Str("address", address).Msg("Opening Frontend")

	feMetrics := &Metrics{
		processed: metrics.FeCnxProcessed.WithLabelValues(address, p.id),
		active:    metrics.FeActCnx.WithLabelValues(address, p.id),
		bytesIn:   metrics.FeBytesIn.WithLabelValues(address, p.id),
		bytesOut:  metrics.FeBytesOut.WithLabelValues(address, p.id),
		cnxErrors: metrics.FeCnxErrors.WithLabelValues(address, p.id),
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

func (p *ProxyTCP) acceptLoop(listener net.Listener, address string, wg *sync.WaitGroup, feMetrics *Metrics) {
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

type bufferWrapper struct {
	buf []byte
}

func closeWrite(conn net.Conn) bool {
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite() == nil
	}
	return false
}

func (p *ProxyTCP) pipe(input net.Conn, output net.Conn, done chan struct{}, inputTimeout time.Duration, outputTimeout time.Duration, inCounter prometheus.Counter, outCounter prometheus.Counter) (halfClosed bool) {
	// Signal completion
	if done != nil {
		defer close(done)
	}

	// Recover from unexpected panics to prevent proxy crashes
	defer func() {
		if r := recover(); r != nil {
			p.log.Error().Stringer("input", input.RemoteAddr()).Stringer("output", output.RemoteAddr()).Interface("error", r).Msg("Error while processing pipe")
		}
	}()

	wrapper := p.bufferPool.Get().(*bufferWrapper)
	buffer := wrapper.buf
	defer p.bufferPool.Put(wrapper)

	var nextReadDeadline, nextWriteDeadline time.Time

	for {
		if inputTimeout != 0 {
			now := time.Now()
			if nextReadDeadline.IsZero() || now.Add(inputTimeout).After(nextReadDeadline) {
				nextReadDeadline = now.Add(inputTimeout + p.timeoutMargin)
				_ = input.SetReadDeadline(nextReadDeadline)
			}
		}
		nbytes, readErr := input.Read(buffer)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, net.ErrClosed) {
			p.log.Error().Stringer("input", input.RemoteAddr()).Stringer("output", output.RemoteAddr()).Err(readErr).Msg("Error reading from pipe")
			return false
		}

		if nbytes > 0 {
			inCounter.Add(float64(nbytes))
			if outputTimeout != 0 {
				now := time.Now()
				if nextWriteDeadline.IsZero() || now.Add(outputTimeout).After(nextWriteDeadline) {
					nextWriteDeadline = now.Add(outputTimeout + p.timeoutMargin)
					_ = output.SetWriteDeadline(nextWriteDeadline)
				}
			}
			nbytes, writeErr := output.Write(buffer[:nbytes])
			if nbytes > 0 {
				outCounter.Add(float64(nbytes))
			}
			if writeErr != nil {
				if !errors.Is(writeErr, net.ErrClosed) {
					p.log.Error().Stringer("input", input.RemoteAddr()).Stringer("output", output.RemoteAddr()).Err(writeErr).Msg("Error writing to pipe")
				}
				return false
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return closeWrite(output)
			}
			return false
		}
	}
}

func (p *ProxyTCP) getBackendMetrics(backendAddress string) *Metrics {
	p.beMetricsMutex.Lock()
	defer p.beMetricsMutex.Unlock()

	beM, exists := p.beMetricsCache[backendAddress]
	if !exists {
		beM = &Metrics{
			processed: metrics.BeCnxProcessed.WithLabelValues(backendAddress, p.id),
			active:    metrics.BeActCnx.WithLabelValues(backendAddress, p.id),
			bytesIn:   metrics.BeBytesIn.WithLabelValues(backendAddress, p.id),
			bytesOut:  metrics.BeBytesOut.WithLabelValues(backendAddress, p.id),
		}
		p.beMetricsCache[backendAddress] = beM
	}
	return beM
}

func (p *ProxyTCP) handleConnection(connFront net.Conn, feMetrics *Metrics) {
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

	// If the proxy context is closed, close the connection after a grace period
	stopGracefulClosing := context.AfterFunc(p.ctx, func() {
		p.log.Debug().Stringer("peer", peerAddress).Msg("Frontend closed, waiting for connection to end.")
		timer := time.NewTimer(p.closeTimeout)
		defer timer.Stop()

		select {
		case <-done:
			// Connection closed normally
			return
		case <-timer.C:
			p.log.Warn().Stringer("peer", peerAddress).Msg("Timeout reached, force closing connection.")
			closeConn()
		}
	})
	defer stopGracefulClosing()

	// Prometheus
	feMetrics.processed.Inc()
	feMetrics.active.Inc()
	defer feMetrics.active.Dec()

	// Error handler
	defer func() {
		if r := recover(); r != nil {
			p.log.Error().Stringer("peer", peerAddress).Interface("error", r).Msg("Error while processing connection")
			// Prometheus
			feMetrics.cnxErrors.Inc()
		}
	}()

	// Try to get a backend from any provider without waiting
	var backend *backend.Backend
	var release func()
	for _, provider := range p.backendProviders {
		backend, release = provider.GetBackend(false)
		if backend != nil {
			break
		}
	}

	// If still no backend try waiting for the first provider
	if backend == nil {
		if len(p.backendProviders) > 0 {
			// We only wait on the first provider for simplicity.
			// Upgrade path: wait on multiple providers or implement a more complex fallback strategy.
			backend, release = p.backendProviders[0].GetBackend(true)
		} else {
			p.log.Error().Stringer("peer", peerAddress).Msg("no backend provider configured")
			feMetrics.cnxErrors.Inc()
			return
		}
	}

	if backend == nil {
		p.log.Error().Stringer("peer", peerAddress).Msg("no backend found")
		feMetrics.cnxErrors.Inc()
		return
	}
	defer release()

	backendAddress := backend.Address

	if p.closeOnBackendRemoval && backend.Ctx != nil {
		stopReset := context.AfterFunc(backend.Ctx, func() {
			select {
			case <-done:
				// Connection already closed
			default:
				p.log.Debug().Stringer("peer", peerAddress).Msg("Backend removed from balancer, closing connection")
				closeConn()
			}
		})
		defer stopReset()
	}

	beMetrics := p.getBackendMetrics(backendAddress)

	// Prometheus
	beMetrics.processed.Inc()

	// Open backend connection
	p.log.Debug().Str("peer", backendAddress).Msg("Opening Backend connection")
	dialer := &net.Dialer{
		Timeout:   p.connectTimeout,
		KeepAlive: p.backendTCPKeepAlive,
	}
	connBack, err := dialer.DialContext(p.ctx, "tcp", backendAddress)
	if err != nil {
		p.log.Error().Err(err).Stringer("peer", peerAddress).Str("backend", backendAddress).Msg("Error connecting to backend")
		feMetrics.cnxErrors.Inc()
		return
	}

	// Prometheus
	beMetrics.active.Inc()
	defer beMetrics.active.Dec()

	defer connBack.Close()
	defer p.log.Debug().Str("peer", backendAddress).Msg("Closing Backend connection")

	// Pipe the connections both ways
	doneFrontBack := make(chan bool, 1)
	doneBackFront := make(chan bool, 1)

	go func() {
		doneFrontBack <- p.pipe(connFront, connBack, nil, p.clientTimeout, p.serverTimeout, feMetrics.bytesIn, beMetrics.bytesOut)
	}()
	go func() {
		doneBackFront <- p.pipe(connBack, connFront, nil, p.serverTimeout, p.clientTimeout, beMetrics.bytesIn, feMetrics.bytesOut)
	}()

	// Wait for one pipe to end or the connection to be force-closed.
	// On a clean EOF where CloseWrite succeeded, wait for the opposite direction
	// so TCP half-close protocols can finish sending their response.
	var firstDone, secondDone chan bool
	var halfClosed bool
	select {
	case halfClosed = <-doneFrontBack:
		firstDone, secondDone = doneFrontBack, doneBackFront
	case halfClosed = <-doneBackFront:
		firstDone, secondDone = doneBackFront, doneFrontBack
	case <-done:
	}

	if halfClosed && secondDone != nil {
		if p.halfCloseTimeout > 0 {
			timer := time.NewTimer(p.halfCloseTimeout)
			select {
			case <-secondDone:
				secondDone = nil
			case <-timer.C:
				p.log.Debug().Stringer("peer", peerAddress).Msg("Half-close timeout reached, closing connection")
			case <-done:
			}
			timer.Stop()
		} else {
			select {
			case <-secondDone:
				secondDone = nil
			case <-done:
			}
		}
	}

	// Ensure both ends are closed so any remaining pipe will exit
	_ = connFront.Close()
	_ = connBack.Close()

	// Wait for any remaining pipe to finish
	if firstDone == nil {
		<-doneFrontBack
		<-doneBackFront
	} else if secondDone != nil {
		<-secondDone
	}
}

// Bind resolves the configured backend providers and starts the listeners once
// all providers are ready. It must run after every configured module is in the
// registry.
func (p *ProxyTCP) Bind(modules module.ModulesRegistry) error {
	var sources []any
	for _, source := range p.sources {
		m, ok := modules[source]
		if ok {
			sources = append(sources, m)
		}

		provider, err := module.Get[backend.BackendProvider](modules, source)
		if err != nil {
			return err
		}
		p.backendProviders = append(p.backendProviders, provider)
	}

	if p.wg != nil {
		p.wg.Add(1)
	}

	go func() {
		module.WaitReady(p.ctx, sources...)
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
func (p *ProxyTCP) Ready() <-chan struct{} {
	return p.readyChan
}
