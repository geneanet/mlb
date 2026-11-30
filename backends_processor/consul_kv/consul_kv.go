package consul_kv

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mlb/backend"
	"mlb/config/validation"
	"mlb/misc"
	"mlb/module"
	"net/http"
	"sync"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/zclconf/go-cty/cty"
)

func init() {
	module.RegisterFactory("backends_processor", "consul_kv", newConsulKV, validateConsulKVConfig)
}

// ConsulKV implements a backend processor that fetches metadata from Consul KV.
type ConsulKV struct {
	id              string
	url             string
	token           string
	defaultPeriod   time.Duration
	maxPeriod       time.Duration
	backoffFactor   float64
	timeout         time.Duration
	backends        *backend.Registry
	defaultValues   map[string]cty.Value
	ctx             context.Context
	cancel          context.CancelFunc
	log             zerolog.Logger
	updChan         chan backend.BackendUpdate
	updChanStop     chan struct{}
	source          string
	evalCtx         *hcl.EvalContext
	watchers        map[string]map[string]*consulKVWatcher
	initialWatchers map[string]bool
	initialChecked  map[string]bool
	upstreamReady   bool
	httpClient      *http.Client
}

// ConsulKVConfig defines the HCL configuration for the Consul KV processor.
type ConsulKVConfig struct {
	ID                string                `hcl:"id,label"`
	Source            string                `hcl:"source"`
	URL               string                `hcl:"url"`
	Token             string                `hcl:"token,optional"`
	Period            string                `hcl:"period,optional"`
	MaxPeriod         string                `hcl:"max_period,optional"`
	BackoffFactor     float64               `hcl:"backoff_factor,optional"`
	Timeout           string                `hcl:"timeout,optional"`
	LogBackendUpdates bool                  `hcl:"log_backend_updates,optional"`
	Values            []ConsulKVValueConfig `hcl:"value,block"`
}

// ConsulKVValueConfig defines a single Consul KV watch.
type ConsulKVValueConfig struct {
	ID        string         `hcl:"id,label"`
	ConsulKey hcl.Expression `hcl:"consul_key"`
	Default   string         `hcl:"default"`
}

// validateConsulKVConfig validates the Consul KV configuration.
func validateConsulKVConfig(tc *module.Config) hcl.Diagnostics {
	configBody := &ConsulKVConfig{}
	diags := gohcl.DecodeBody(tc.Config, tc.Ctx, configBody)

	validation.CheckRequiredString(&diags, configBody.Source, "source")
	validation.CheckURL(&diags, configBody.URL, "url")
	for _, value := range configBody.Values {
		validation.CheckRequiredString(&diags, value.ID, "value id")
	}
	if configBody.BackoffFactor != 0 {
		validation.CheckPositiveFloat(&diags, configBody.BackoffFactor, "backoff_factor", 1)
	}
	validation.CheckPositiveDuration(&diags, configBody.Period, "period")
	validation.CheckPositiveDuration(&diags, configBody.MaxPeriod, "max_period")
	validation.CheckPositiveDuration(&diags, configBody.Timeout, "timeout")

	return diags
}

func parseConsulKVConfig(tc *module.Config) *ConsulKVConfig {
	config := &ConsulKVConfig{}
	if diags := gohcl.DecodeBody(tc.Config, tc.Ctx, config); diags.HasErrors() {
		log.Error().Err(diags).Msg("failed to decode consul kv backend processor config")
	}
	config.ID = tc.FullID()
	if config.Period == "" {
		config.Period = "500ms"
	}
	if config.MaxPeriod == "" {
		config.MaxPeriod = "2s"
	}
	if config.BackoffFactor == 0 {
		config.BackoffFactor = 1.5
	}
	if config.Timeout == "" {
		config.Timeout = "60s"
	}
	return config
}

func newConsulKV(tc *module.Config, wg *sync.WaitGroup, ctx context.Context) (any, error) {
	config := parseConsulKVConfig(tc)

	c := &ConsulKV{
		id:              config.ID,
		url:             config.URL,
		token:           config.Token,
		backoffFactor:   config.BackoffFactor,
		log:             log.With().Str("id", config.ID).Logger(),
		updChan:         make(chan backend.BackendUpdate, 100),
		updChanStop:     make(chan struct{}),
		source:          config.Source,
		backends:        backend.NewRegistry(log.With().Str("id", config.ID).Logger(), config.LogBackendUpdates),
		defaultValues:   make(map[string]cty.Value),
		evalCtx:         tc.Ctx,
		watchers:        make(map[string]map[string]*consulKVWatcher),
		initialWatchers: make(map[string]bool),
		initialChecked:  make(map[string]bool),
		httpClient:      misc.NewConsulHTTPClient(),
	}

	var err error

	c.defaultPeriod, err = time.ParseDuration(config.Period)
	if err != nil {
		return nil, err
	}
	c.maxPeriod, err = time.ParseDuration(config.MaxPeriod)
	if err != nil {
		return nil, err
	}
	c.timeout, err = time.ParseDuration(config.Timeout)
	if err != nil {
		return nil, err
	}

	// Default values
	for _, v := range config.Values {
		c.defaultValues[v.ID] = cty.StringVal(v.Default)
	}

	c.ctx, c.cancel = context.WithCancel(ctx)

	wg.Add(1)
	c.log.Info().Msg("Consul KV watcher starting")

	go func() {
		defer wg.Done()
		defer c.log.Info().Msg("Consul KV watcher stopped")
		defer c.cancel()
		defer close(c.updChanStop)
		defer c.httpClient.CloseIdleConnections()

		watcherChan := make(chan *consulKVWatcherMessage)

		// checkReadiness checks if the processor can signal its readiness.
		// It requires the upstream source to be ready AND all watchers initially
		// started to have completed their first fetch.
		checkReadiness := func() {
			if !c.upstreamReady {
				return
			}
			for key := range c.initialWatchers {
				if !c.initialChecked[key] {
					return
				}
			}
			c.backends.MarkReady()
		}

	mainloop:
		for {
			select {
			case msg := <-watcherChan:
				watchersForAddr, ok := c.watchers[msg.backend.Address]
				if !ok || watchersForAddr[msg.id] != msg.watcher || c.backends.Get(msg.backend.Address) != msg.backend {
					continue
				}
				// Update metadata
				value := msg.value
				if value.IsNull() {
					value = c.defaultValues[msg.id]
				}
				msg.backend.Meta.Set("consul_kv", msg.id, value)

				// Mark this specific watcher as having its first fetch completed
				c.initialChecked[msg.backend.Address+":"+msg.id] = true

				// Send the update
				c.backends.Publish(backend.BackendUpdate{
					Kind:    backend.UpdBackendModified,
					Address: msg.backend.Address,
					Backend: msg.backend,
				})
				checkReadiness()
			case upd := <-c.updChan: // Backends changed
				switch upd.Kind {
				case backend.UpdBackendAdded, backend.UpdBackendModified:
					if upd.Backend == nil {
						continue
					}
					// Add/Update the backend while preserving the consul_kv bucket
					c.backends.Update(upd.Backend.Clone(), "consul_kv")

					// Set default values if they are missing
					b := c.backends.Get(upd.Address)
					for _, v := range config.Values {
						if _, ok := b.Meta.Get("consul_kv", v.ID); !ok {
							b.Meta.Set("consul_kv", v.ID, cty.StringVal(v.Default))
						}
					}

					watchersForAddr, ok := c.watchers[upd.Address]
					if !ok {
						watchersForAddr = make(map[string]*consulKVWatcher)
						c.watchers[upd.Address] = watchersForAddr
					}

					// Track which value IDs are currently active
					activeValues := make(map[string]struct{}, len(config.Values))

					// Check or start a watcher for every requested value
					for _, v := range config.Values {
						var consulKey string
						known, diags := upd.Backend.ResolveExpression(v.ConsulKey, c.evalCtx, &consulKey)
						if diags.HasErrors() {
							c.log.Error().Msg(diags.Error())
						}
						if known {
							activeValues[v.ID] = struct{}{}
							if existing, exists := watchersForAddr[v.ID]; exists {
								if existing.key == consulKey {
									// Key evaluation has not changed: preserve existing watcher and its polling state/index
									continue
								}
								// Key evaluation changed: cancel old watcher before replacing
								existing.cancel()
								delete(c.initialWatchers, upd.Address+":"+v.ID)
								delete(c.initialChecked, upd.Address+":"+v.ID)
							}

							// Track watchers started before the source is ready as "initial"
							if !c.upstreamReady && upd.Kind == backend.UpdBackendAdded {
								c.initialWatchers[upd.Address+":"+v.ID] = true
							}
							w := newConsulKVWatcher(c.backends.Get(upd.Address), v.ID, c.url, c.token, consulKey, c.defaultPeriod, c.maxPeriod, c.backoffFactor, c.timeout, watcherChan, c.ctx, c.log, c.httpClient)
							watchersForAddr[v.ID] = w
						}
					}

					// Cancel any watchers for values that are no longer known or configured
					for valID, w := range watchersForAddr {
						if _, active := activeValues[valID]; !active {
							w.cancel()
							delete(c.initialWatchers, upd.Address+":"+valID)
							delete(c.initialChecked, upd.Address+":"+valID)
							delete(watchersForAddr, valID)
						}
					}

					// Send the update
					c.backends.Publish(backend.BackendUpdate{
						Kind:    upd.Kind,
						Address: upd.Address,
						Backend: c.backends.Get(upd.Address),
					})
					checkReadiness()
				case backend.UpdBackendRemoved:
					// If we actually have the backend
					if c.backends.Has(upd.Address) {
						// Cancel every watcher we may have for the backend
						if watchersForAddr, ok := c.watchers[upd.Address]; ok {
							for _, w := range watchersForAddr {
								w.cancel()
								delete(c.initialWatchers, upd.Address+":"+w.id)
								delete(c.initialChecked, upd.Address+":"+w.id)
							}
							delete(c.watchers, upd.Address)
						}

						// Remove the backend
						c.backends.Remove(upd.Address)

						// Send the update
						c.backends.Publish(backend.BackendUpdate{
							Kind:    backend.UpdBackendRemoved,
							Address: upd.Address,
						})
					}
					checkReadiness()
				case backend.UpdReady:
					c.upstreamReady = true
					checkReadiness()
				}
			case <-c.ctx.Done(): // Context cancelled
				break mainloop
			}
		}
	}()

	return c, nil
}

// ProvideUpdates registers a subscriber and sends initial updates for all currently matched backends.
func (c *ConsulKV) ProvideUpdates(s backend.BackendUpdateSubscriber) {
	c.backends.ProvideUpdates(s)
}

// Ready returns a channel that is closed when the watcher is ready.
func (c *ConsulKV) Ready() <-chan struct{} {
	return c.backends.Ready()
}

// ReceiveUpdate implements the backend.BackendUpdateSubscriber interface.
func (c *ConsulKV) ReceiveUpdate(upd backend.BackendUpdate) {
	select {
	case c.updChan <- upd:
	case <-c.updChanStop:
	}
}

// GetBackendList returns the current list of backends with their Consul KV metadata.
func (c *ConsulKV) GetBackendList() []*backend.Backend {
	return c.backends.GetList()
}

// Bind cross-links the processor with its source backend provider.
func (c *ConsulKV) Bind(modules module.ModulesRegistry) error {
	m, err := module.Get[backend.BackendUpdateProvider](modules, c.source)
	if err != nil {
		return err
	}
	m.ProvideUpdates(c)
	return nil
}

// Watcher

// consulKVWatcherMessage is used to communicate value changes from a watcher to the main loop.
type consulKVWatcherMessage struct {
	watcher *consulKVWatcher
	backend *backend.Backend
	id      string
	value   cty.Value
}

// consulKVWatcher polls a specific key in Consul for a backend and value ID.
type consulKVWatcher struct {
	backend    *backend.Backend
	id         string
	url        string
	token      string
	key        string
	timeout    time.Duration
	channel    chan *consulKVWatcherMessage
	ctx        context.Context
	cancel     context.CancelFunc
	ticker     *misc.ExponentialBackoffTicker
	httpClient *http.Client
	log        zerolog.Logger
	index      string
	done       chan struct{}
}

// consulKVValue represents the structure of a Consul KV response.
type consulKVValue struct {
	Key   string
	Value string
}

// newConsulKVWatcher creates and starts a new consulKVWatcher.
func newConsulKVWatcher(backend *backend.Backend, id string, url string, token string, key string, defaultPeriod time.Duration, maxPeriod time.Duration, backoffFactor float64, timeout time.Duration, channel chan *consulKVWatcherMessage, ctx context.Context, log zerolog.Logger, httpClient ...*http.Client) *consulKVWatcher {
	var client *http.Client
	if len(httpClient) > 0 {
		client = httpClient[0]
	}
	w := &consulKVWatcher{
		backend:    backend,
		id:         id,
		url:        url,
		token:      token,
		key:        key,
		timeout:    timeout,
		channel:    channel,
		httpClient: client,
		log:        log.With().Str("backend", backend.Address).Str("key", key).Logger(),
		done:       make(chan struct{}),
	}

	w.ctx, w.cancel = context.WithCancel(ctx)

	w.log.Info().Msg("Polling Consul")

	w.ticker = misc.NewExponentialBackoffTicker(defaultPeriod, maxPeriod, backoffFactor)

	go func() {
		defer close(w.done)
		defer w.log.Info().Msg("Consul polling stopped")
		defer w.cancel()
		defer w.ticker.Stop()

		oldValue := cty.UnknownVal(cty.String)

		for {
			value, err := w.fetch()

			if errors.Is(err, context.Canceled) {
				return
			} else if err != nil {
				w.log.Error().Err(err).Msg("Error while fetching data")
				if period, updated := w.ticker.ApplyBackoff(); updated {
					w.log.Warn().Dur("period", period).Msg("Updating fetch period")
				}
			} else {
				if period, updated := w.ticker.Reset(); updated {
					w.log.Warn().Dur("period", period).Msg("Updating fetch period")
				}

				// Value has changed
				if !oldValue.RawEquals(value) {
					var valStr string
					if value.IsKnown() && !value.IsNull() {
						valStr = value.AsString()
					}
					w.log.Info().Str("value", valStr).Msg("Value changed")

					select {
					case w.channel <- &consulKVWatcherMessage{
						watcher: w,
						backend: w.backend,
						id:      w.id,
						value:   value,
					}:
					case <-w.ctx.Done():
						return
					}
				}

				oldValue = value
			}

			select {
			case <-w.ticker.C: // Wait next iteration
			case <-w.ctx.Done(): // Context cancelled
				return
			}
		}

	}()

	return w
}

// fetch performs a long-polling request to Consul to get the current value of the key.
func (w *consulKVWatcher) fetch() (retValue cty.Value, retError error) {
	// Error handler
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(error); ok {
				retError = e
			} else {
				retError = fmt.Errorf("%v", r)
			}
		}
	}()

	w.log.Debug().Msg("Fetching key")

	ctx, cancel := context.WithTimeout(w.ctx, w.timeout)
	defer cancel()

	reqURL := fmt.Sprintf("%s/v1/kv/%s?index=%s&wait=%dms", w.url, w.key, w.index, misc.ConsulWait(w.timeout).Milliseconds())
	rq, err := http.NewRequestWithContext(ctx, "GET", reqURL, nil)
	if err != nil {
		return cty.UnknownVal(cty.String), err
	}

	if w.token != "" {
		rq.Header.Set("X-Consul-Token", w.token)
	}

	client := w.httpClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(rq)
	if err != nil {
		return cty.UnknownVal(cty.String), err
	}
	defer resp.Body.Close()

	w.log.Debug().Int("status", resp.StatusCode).Msg("Key value fetched")

	if resp.StatusCode == 404 {
		if idx := resp.Header.Get("X-Consul-Index"); idx != "" {
			w.index = idx
		}
		return cty.NullVal(cty.String), nil
	} else if resp.StatusCode != 200 {
		return cty.UnknownVal(cty.String), fmt.Errorf("unexpected status code %s", resp.Status)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return cty.UnknownVal(cty.String), err
	}

	data := []consulKVValue{}
	err = json.Unmarshal(body, &data)
	if err != nil {
		return cty.UnknownVal(cty.String), err
	}
	if len(data) == 0 {
		return cty.UnknownVal(cty.String), errors.New("empty response from consul kv")
	}

	dataDecoded, err := base64.StdEncoding.DecodeString(data[0].Value)
	if err != nil {
		return cty.UnknownVal(cty.String), err
	}

	dataStr := string(dataDecoded)

	w.log.Debug().Str("value", dataStr).Msg("Key fetched")

	w.index = resp.Header.Get("X-Consul-Index")

	return cty.StringVal(dataStr), nil
}
