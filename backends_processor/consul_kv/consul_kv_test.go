package consul_kv

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"mlb/backend"
	"mlb/module"
	"mlb/testutil"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/zclconf/go-cty/cty"
)

// waitSub is a helper function that waits for a testutil.DummySubscriber's WaitGroup with a timeout.
func waitSub(t *testing.T, sub *testutil.DummySubscriber, name string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		sub.Wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatalf("Timeout waiting for sub in %s", name)
	}
}

func TestConsulKV_MissingKeyDefault(t *testing.T) {
	type response struct {
		status int
		value  string
	}
	responses := make(chan response)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case resp := <-responses:
			if resp.status != http.StatusOK {
				w.WriteHeader(resp.status)
				return
			}
			_ = json.NewEncoder(w).Encode([]consulKVValue{{
				Key:   "weight",
				Value: base64.StdEncoding.EncodeToString([]byte(resp.value)),
			}})
		case <-r.Context().Done():
		}
	}))
	defer ts.Close()

	block := testutil.ParseHCL(t, fmt.Sprintf(`
backends_processor "consul_kv" "test" {
	source = "foo"
	url = %q
	period = "5ms"
	value "weight" {
		consul_key = "weight"
		default = "42"
	}
}`, ts.URL))
	cfg, diags := module.DecodeConfigBlock(block, &hcl.EvalContext{}, "backends_processor")
	if diags.HasErrors() {
		t.Fatal(diags)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	mod, err := newConsulKV(cfg, &wg, ctx)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	c := mod.(*ConsulKV)
	defer func() {
		cancel()
		wg.Wait()
		for _, watchers := range c.watchers {
			for _, w := range watchers {
				select {
				case <-w.done:
				case <-time.After(time.Second):
					t.Error("watcher did not stop")
				}
			}
		}
	}()
	b := backend.NewBackend("127.0.0.1:6379", nil)
	c.ReceiveUpdate(backend.BackendUpdate{Kind: backend.UpdBackendAdded, Address: b.Address, Backend: b})
	c.ReceiveUpdate(backend.BackendUpdate{Kind: backend.UpdReady})

	for i, step := range []struct {
		response
		want string
	}{
		{response{http.StatusNotFound, ""}, "42"},
		{response{http.StatusOK, "7"}, "7"},
		{response{http.StatusNotFound, ""}, "42"},
		{response{http.StatusOK, ""}, ""},
		{response{http.StatusNotFound, ""}, "42"},
	} {
		select {
		case responses <- step.response:
		case <-time.After(time.Second):
			t.Fatalf("step %d: watcher did not request the key", i)
		}
		if i == 0 {
			select {
			case <-c.Ready():
			case <-time.After(time.Second):
				t.Fatal("initial missing key prevented readiness")
			}
		}
		testutil.Eventually(t, func() bool {
			list := c.GetBackendList()
			if len(list) != 1 {
				return false
			}
			value, ok := list[0].Meta.Get("consul_kv", "weight")
			return ok && value.RawEquals(cty.StringVal(step.want))
		}, time.Second, time.Millisecond)
	}
}

// TestConsulKV_Basic tests the main functionality of the ConsulKV processor,
// including initial data fetching, reacting to Consul value changes, and handling backend updates.
func TestConsulKV_Basic(t *testing.T) {
	// Create mock consul server
	var mu sync.Mutex
	callCount := 0
	var consulIndex = "1"
	var consulValue = "default"
	var statusToReturn = 200

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		callCount++
		idx := consulIndex
		val := consulValue
		status := statusToReturn
		mu.Unlock()

		if status == 404 {
			w.WriteHeader(404)
			return
		} else if status != 200 {
			w.WriteHeader(status)
			return
		}

		w.Header().Set("X-Consul-Index", idx)

		res := []consulKVValue{
			{
				Key:   "foo/bar",
				Value: base64.StdEncoding.EncodeToString([]byte(val)),
			},
		}
		b, _ := json.Marshal(res)
		_, _ = w.Write(b)
	}))
	defer ts.Close()

	src := fmt.Sprintf(`
backends_processor "consul_kv" "test" {
	source = "foo"
	url = "%s"
	period = "10ms"
	max_period = "50ms"
	value "weight" {
		consul_key = "foo/${backend.address}"
		default = "1"
	}
	value "invalid" {
		consul_key = missing_var
		default = "0"
	}
}
`, ts.URL)

	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}

	cfg, diags := module.DecodeConfigBlock(block, ctx, "backends_processor")
	if diags.HasErrors() {
		t.Fatalf("Unexpected errors: %s", diags.Error())
	}

	diags = module.ValidateConfig(cfg, "backends_processor")
	if diags.HasErrors() {
		t.Fatalf("Unexpected errors: %s", diags.Error())
	}

	wg := &sync.WaitGroup{}
	ctxBG, cancel := context.WithCancel(context.Background())
	defer cancel()

	mod, err := module.New(cfg, wg, ctxBG, "backends_processor")
	if err != nil {
		t.Fatalf("Unexpected error: %s", err)
	}
	consulMod := mod.(*ConsulKV)

	dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
	modules := make(module.ModulesRegistry)
	modules.AddModule("foo", dp)
	_ = consulMod.Bind(modules)

	sub := &testutil.DummySubscriber{Wg: sync.WaitGroup{}}
	consulMod.ProvideUpdates(sub)

	// Test Ready functionality: should be ready after dp is ready
	sub.Wg.Add(1)
	dp.Backends.MarkReady()
	select {
	case <-consulMod.Ready():
		// OK
	case <-time.After(100 * time.Millisecond):
		t.Errorf("Timeout waiting for consul_kv readiness")
	}
	waitSub(t, sub, "Ready update")

	// Add a backend
	b1 := backend.NewBackend("127.0.0.1:8080", nil)

	// We expect 1 add/modify from the add, and 1 from watcher updating
	sub.Wg.Add(2)

	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendAdded, Address: b1.Address, Backend: b1})

	waitSub(t, sub, "Wait for backend add and first watch update")

	if len(consulMod.GetBackendList()) != 1 {
		t.Errorf("Expected 1 backend")
	}

	bList := consulMod.GetBackendList()
	b1Mod := bList[0]

	valMeta, ok := b1Mod.Meta.Get("consul_kv", "weight")
	if !ok {
		t.Errorf("Expected consul_kv weight meta")
	} else {
		if valMeta.AsString() != "default" {
			t.Errorf("Expected 'default', got %s", valMeta.AsString())
		}
	}

	// Change value in consul
	sub.Wg.Add(1)
	mu.Lock()
	consulValue = "newval"
	consulIndex = "2"
	mu.Unlock()

	waitSub(t, sub, "Wait for watcher to pick up newval")
	valMeta, ok = b1Mod.Meta.Get("consul_kv", "weight")
	if !ok || valMeta.AsString() != "newval" {
		t.Errorf("Expected 'newval', got %v", valMeta)
	}

	// Test Update backend (should NOT recreate watchers when key hasn't changed)
	sub.Wg.Add(1)
	b1Updated := b1Mod.Clone()
	// Add some other metadata to verify it's updated
	b1Updated.Meta.Set("other", "foo", cty.StringVal("bar"))
	// Set a value in consul_kv bucket to see if it's preserved
	b1Mod.Meta.Set("consul_kv", "test", cty.StringVal("preserved"))

	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendModified, Address: b1Updated.Address, Backend: b1Updated})
	waitSub(t, sub, "Wait for backend update to propagate")

	valMeta, ok = b1Mod.Meta.Get("other", "foo")
	if !ok || valMeta.AsString() != "bar" {
		t.Errorf("Expected 'bar', got %v", valMeta)
	}
	valMeta, ok = b1Mod.Meta.Get("consul_kv", "test")
	if !ok || valMeta.AsString() != "preserved" {
		t.Errorf("Expected 'preserved', got %v (metadata loss!)", valMeta)
	}

	// Then watcher picks up again
	sub.Wg.Add(1)
	mu.Lock()
	consulValue = "newval2"
	consulIndex = "3"
	mu.Unlock()
	waitSub(t, sub, "Wait for recreated watcher to pick up newval2")

	// Test 404 from consul
	sub.Wg.Add(1)
	mu.Lock()
	statusToReturn = 404
	consulIndex = "4"
	mu.Unlock()
	waitSub(t, sub, "Wait for 404 from watcher")
	valMeta, ok = b1Mod.Meta.Get("consul_kv", "weight")
	if !ok || valMeta.AsString() != "1" {
		t.Errorf("Expected default '1' after key deletion, got %v", valMeta)
	}

	// Test 500 error from consul to trigger backoff
	mu.Lock()
	statusToReturn = 500
	lastCallCount := callCount
	mu.Unlock()
	testutil.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return callCount > lastCallCount+1
	}, 1*time.Second, 10*time.Millisecond) // Let it fail a few times

	mu.Lock()
	statusToReturn = 200
	consulValue = "after_error"
	mu.Unlock()
	sub.Wg.Add(1)
	waitSub(t, sub, "Wait for value after error")

	// Test Remove
	sub.Wg.Add(1)
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendRemoved, Address: b1.Address})
	waitSub(t, sub, "Wait for remove")

	if len(consulMod.GetBackendList()) != 0 {
		t.Errorf("Expected 0 backends after remove")
	}

	// Remove non-existent
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendRemoved, Address: "127.0.0.1:9999"})
}

// TestConsulKV_ProvideUpdatesExisting verifies that new subscribers receive
// updates for backends already present in the ConsulKV processor.
func TestConsulKV_ProvideUpdatesExisting(t *testing.T) {
	src := `
backends_processor "consul_kv" "test" {
	source = "foo"
	url = "http://localhost"
}
`
	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}
	cfg, _ := module.DecodeConfigBlock(block, ctx, "backends_processor")

	wg := &sync.WaitGroup{}
	ctxBG, cancel := context.WithCancel(context.Background())
	defer cancel()

	mod, err := module.New(cfg, wg, ctxBG, "backends_processor")
	if err != nil {
		t.Fatalf("Unexpected error: %s", err)
	}
	consulMod := mod.(*ConsulKV)

	dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
	modules := make(module.ModulesRegistry)
	modules.AddModule("foo", dp)
	_ = consulMod.Bind(modules)

	b1 := backend.NewBackend("127.0.0.1:8080", nil)
	sub1 := &testutil.DummySubscriber{Wg: sync.WaitGroup{}}
	consulMod.ProvideUpdates(sub1)
	sub1.Wg.Add(1)
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendAdded, Address: b1.Address, Backend: b1})
	waitSub(t, sub1, "Wait for first add")

	sub2 := &testutil.DummySubscriber{Wg: sync.WaitGroup{}}
	sub2.Wg.Add(1)
	consulMod.ProvideUpdates(sub2)
	waitSub(t, sub2, "Wait for sub2 existing update")
}

// TestConsulKV_Defaults verifies that default values are correctly applied
// when not specified in the configuration.
func TestConsulKV_Defaults(t *testing.T) {
	src := `
backends_processor "consul_kv" "test_defaults" {
	source = "foo"
	url = "http://localhost"
}
`
	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}
	cfg, _ := module.DecodeConfigBlock(block, ctx, "backends_processor")

	wg := &sync.WaitGroup{}
	ctxBG, cancel := context.WithCancel(context.Background())
	defer cancel()

	mod, err := module.New(cfg, wg, ctxBG, "backends_processor")
	if err != nil {
		t.Fatalf("Unexpected error: %s", err)
	}
	consulMod := mod.(*ConsulKV)

	if consulMod.defaultPeriod != 500*time.Millisecond {
		t.Errorf("Expected 500ms, got %v", consulMod.defaultPeriod)
	}
	if consulMod.maxPeriod != 2*time.Second {
		t.Errorf("Expected 2s, got %v", consulMod.maxPeriod)
	}
	if consulMod.backoffFactor != 1.5 {
		t.Errorf("Expected 1.5, got %v", consulMod.backoffFactor)
	}
}

// TestConsulKV_InvalidPeriod verifies that an invalid period configuration returns an error.
func TestConsulKV_InvalidPeriod(t *testing.T) {
	src := `
backends_processor "consul_kv" "test" {
	source = "foo"
	url = "http://localhost"
	period = "invalid"
}
`
	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}
	cfg, _ := module.DecodeConfigBlock(block, ctx, "backends_processor")
	wg := &sync.WaitGroup{}
	_, err := module.New(cfg, wg, context.Background(), "backends_processor")
	if err == nil {
		t.Errorf("Expected error due to invalid period")
	}
}

// TestConsulKV_InvalidMaxPeriod verifies that an invalid max_period configuration returns an error.
func TestConsulKV_InvalidMaxPeriod(t *testing.T) {
	src := `
backends_processor "consul_kv" "test" {
	source = "foo"
	url = "http://localhost"
	period = "10ms"
	max_period = "invalid"
}
`
	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}
	cfg, _ := module.DecodeConfigBlock(block, ctx, "backends_processor")
	wg := &sync.WaitGroup{}
	_, err := module.New(cfg, wg, context.Background(), "backends_processor")
	if err == nil {
		t.Errorf("Expected error due to invalid max_period")
	}
}

// TestConsulKV_ReceiveUpdateClosed verifies that the processor handles updates
// gracefully after it has been shut down.
func TestConsulKV_ReceiveUpdateClosed(t *testing.T) {
	src := `
backends_processor "consul_kv" "test" {
	source = "foo"
	url = "http://localhost"
}
`
	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}
	cfg, _ := module.DecodeConfigBlock(block, ctx, "backends_processor")

	wg := &sync.WaitGroup{}
	ctxBG, cancel := context.WithCancel(context.Background())

	mod, err := module.New(cfg, wg, ctxBG, "backends_processor")
	if err != nil {
		t.Fatalf("Unexpected error: %s", err)
	}
	consulMod := mod.(*ConsulKV)

	cancel()
	wg.Wait()

	// Should hit <-c.updChanStop directly instead of blocking on the main loop
	consulMod.ReceiveUpdate(backend.BackendUpdate{Kind: backend.UpdBackendRemoved, Address: "foo"})
}

// TestConsulKV_FetchErrors tests various HTTP and JSON parsing error scenarios
// in the Consul KV watcher.
func TestConsulKV_FetchErrors(t *testing.T) {
	var mu sync.Mutex
	var responseBody string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		body := responseBody
		mu.Unlock()
		w.Header().Set("X-Consul-Index", "1")
		_, _ = w.Write([]byte(body))
	}))
	defer ts.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Case 1: Invalid JSON response
	mu.Lock()
	responseBody = `invalid json`
	mu.Unlock()
	w := newConsulKVWatcher(backend.NewBackend("foo", nil), "id", ts.URL, "", "key", 10*time.Millisecond, 50*time.Millisecond, 1.5, time.Second, make(chan *consulKVWatcherMessage, 10), ctx, log.Logger)
	_, err := w.fetch()
	if err == nil {
		t.Errorf("Expected error for invalid json")
	}

	// Case 2: Invalid base64 in JSON response
	mu.Lock()
	responseBody = `[{"Key":"foo","Value":"@@@"}]`
	mu.Unlock()
	_, err = w.fetch()
	if err == nil {
		t.Errorf("Expected error for invalid base64")
	}

	// Case 3: Invalid URL scheme
	w = newConsulKVWatcher(backend.NewBackend("foo", nil), "id", "httpxx://invalid", "", "key", 10*time.Millisecond, 50*time.Millisecond, 1.5, time.Second, make(chan *consulKVWatcherMessage, 10), ctx, log.Logger)
	_, err = w.fetch()
	if err == nil {
		t.Errorf("Expected error for invalid scheme")
	}

	// Case 4: Empty JSON array response (should not panic index out of range)
	mu.Lock()
	responseBody = `[]`
	mu.Unlock()
	w = newConsulKVWatcher(backend.NewBackend("foo", nil), "id", ts.URL, "", "key", 10*time.Millisecond, 50*time.Millisecond, 1.5, time.Second, make(chan *consulKVWatcherMessage, 10), ctx, log.Logger)
	_, err = w.fetch()
	if err == nil {
		t.Errorf("Expected error for empty JSON array response")
	}
}

// TestConsulKV_WatcherCoverage tests edge cases in the Consul KV watcher's execution loop,
// such as context cancellation during fetch or sleep.
func TestConsulKV_WatcherCoverage(t *testing.T) {
	// Case 1: Cancel context during an active HTTP fetch.
	var callCount1 atomic.Int64
	ts1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount1.Add(1)
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(200)
	}))
	defer ts1.Close()

	ctx1, cancel1 := context.WithCancel(context.Background())
	ch := make(chan *consulKVWatcherMessage, 10)
	newConsulKVWatcher(backend.NewBackend("foo1", nil), "id", ts1.URL, "", "key", 10*time.Millisecond, 50*time.Millisecond, 1.5, time.Second, ch, ctx1, log.Logger)

	// Ensure request starts
	testutil.Eventually(t, func() bool {
		return callCount1.Load() > 0
	}, 1*time.Second, 10*time.Millisecond)

	cancel1() // Force context cancellation natively mid-flight

	// Case 2: Cancel context while the watcher is sleeping between requests.
	var callCount2 atomic.Int64
	ts2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount2.Add(1)
		w.Header().Set("X-Consul-Index", "1")
		_, _ = w.Write([]byte(`[{"Key":"foo","Value":"YmFy"}]`))
	}))
	defer ts2.Close()

	ctx2, cancel2 := context.WithCancel(context.Background())
	newConsulKVWatcher(backend.NewBackend("foo2", nil), "id", ts2.URL, "", "key", 500*time.Millisecond, 1*time.Second, 1.5, time.Second, ch, ctx2, log.Logger)

	// Give it time to execute its first request and fall into sleep
	testutil.Eventually(t, func() bool {
		return callCount2.Load() > 0
	}, 1*time.Second, 10*time.Millisecond)

	cancel2()
}

// TestConsulKV_ParseConfigError verifies that parseConfig handles HCL decoding errors.
func TestConsulKV_ParseConfigError(t *testing.T) {
	// Invalid config (backoff_factor should be a number, not a string)
	src := `
backends_processor "consul_kv" "test" {
	source = "foo"
	url = "http://localhost"
	backoff_factor = "invalid"
}
`
	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}

	cfg := &module.Config{
		Category: "backends_processor",
		Type:     "consul_kv",
		Name:     "test",
		Config:   block.Body,
		Ctx:      ctx,
	}

	// This will trigger log.Error() and still return a config object
	config := parseConsulKVConfig(cfg)
	if config == nil {
		t.Fatal("expected config not to be nil even on error")
	}
}

// TestConsulKV_Watcher_CancelBlockedOnChannel verifies that cancelling the context unblocks
// the watcher even if the output channel is unbuffered and unread.
func TestConsulKV_Watcher_CancelBlockedOnChannel(t *testing.T) {
	var fetched atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Consul-Index", "1")
		_, _ = w.Write([]byte(`[{"Key":"foo","Value":"YmFy"}]`))
		fetched.Store(true)
	}))
	defer ts.Close()

	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan *consulKVWatcherMessage)

	w := newConsulKVWatcher(backend.NewBackend("foo", nil), "id", ts.URL, "", "key", 10*time.Millisecond, 50*time.Millisecond, 1.5, time.Second, ch, ctx, log.Logger)

	// Wait until the watcher has fetched the key from the server
	testutil.Eventually(t, func() bool {
		return fetched.Load()
	}, 1*time.Second, 10*time.Millisecond)

	// Cancel context
	cancel()

	// Watcher goroutine MUST exit cleanly
	testutil.Eventually(t, func() bool {
		select {
		case <-w.done:
			return true
		default:
			return false
		}
	}, 1*time.Second, 10*time.Millisecond)
}

func TestConsulKV_DoesNotMutateUpstreamBackend(t *testing.T) {
	upstreamBackend := backend.NewBackend("1.2.3.4:80", backend.NewMetaMap(map[string]backend.MetaBucket{
		"consul": {
			"tags": cty.SetValEmpty(cty.String),
		},
	}))

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Consul-Index", "1")
		resp := []consulKVValue{{Key: "foo/1.2.3.4:80", Value: base64.StdEncoding.EncodeToString([]byte("bar"))}}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer ts.Close()

	src := fmt.Sprintf(`
backends_processor "consul_kv" "test" {
	source = "foo"
	url = "%s"
	period = "10ms"
	value "weight" {
		consul_key = "foo/${backend.address}"
		default = "100"
	}
}
`, ts.URL)

	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}

	cfg, diags := module.DecodeConfigBlock(block, ctx, "backends_processor")
	if diags.HasErrors() {
		t.Fatalf("Unexpected errors: %s", diags.Error())
	}

	wg := &sync.WaitGroup{}
	ctxBG, cancel := context.WithCancel(context.Background())
	defer cancel()

	mod, err := module.New(cfg, wg, ctxBG, "backends_processor")
	if err != nil {
		t.Fatalf("Unexpected error: %s", err)
	}
	consulMod := mod.(*ConsulKV)

	dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
	modules := make(module.ModulesRegistry)
	modules.AddModule("foo", dp)
	_ = consulMod.Bind(modules)

	sub := &testutil.DummySubscriber{Wg: sync.WaitGroup{}}
	consulMod.ProvideUpdates(sub)

	// We expect 1 update from backend addition, and 1 from watcher updating
	sub.Wg.Add(2)
	dp.SendUpdate(backend.BackendUpdate{
		Kind:    backend.UpdBackendAdded,
		Address: upstreamBackend.Address,
		Backend: upstreamBackend,
	})

	waitSub(t, sub, "ReceiveUpdate")

	if _, ok := upstreamBackend.Meta.Get("consul_kv", "weight"); ok {
		t.Errorf("upstream backend was mutated by consul_kv processor! It should not have consul_kv metadata")
	}

	cancel()
	wg.Wait()
}

// TestConsulKV_Token verifies that the token configuration option
// causes the Consul KV processor to send the X-Consul-Token HTTP header.
func TestConsulKV_Token(t *testing.T) {
	t.Run("token configured", func(t *testing.T) {
		var receivedToken atomic.Value
		var callCount atomic.Int64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			callCount.Add(1)
			receivedToken.Store(r.Header.Get("X-Consul-Token"))
			w.Header().Set("X-Consul-Index", "1")
			val := base64.StdEncoding.EncodeToString([]byte("10"))
			resp := []consulKVValue{{Key: "foo", Value: val}}
			_ = json.NewEncoder(w).Encode(resp)
		}))
		defer ts.Close()

		src := `
backends_processor "consul_kv" "test_token" {
	source = "foo"
	url = "` + ts.URL + `"
	token = "my-secret-kv-token"
	period = "10ms"
	max_period = "20ms"

	value "weight" {
		consul_key = "foo"
		default = "1"
	}
}
`
		block := testutil.ParseHCL(t, src)
		ctx := &hcl.EvalContext{}
		cfg, diags := module.DecodeConfigBlock(block, ctx, "backends_processor")
		if diags.HasErrors() {
			t.Fatalf("Unexpected errors decoding config: %s", diags.Error())
		}

		diags = module.ValidateConfig(cfg, "backends_processor")
		if diags.HasErrors() {
			t.Fatalf("Unexpected errors validating config: %s", diags.Error())
		}

		wg := &sync.WaitGroup{}
		ctxBG, cancel := context.WithCancel(context.Background())
		defer cancel()

		mod, err := module.New(cfg, wg, ctxBG, "backends_processor")
		if err != nil {
			t.Fatalf("Unexpected error creating module: %s", err)
		}
		consulMod := mod.(*ConsulKV)

		dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
		modules := make(module.ModulesRegistry)
		modules.AddModule("foo", dp)
		_ = consulMod.Bind(modules)

		sub := &testutil.DummySubscriber{Wg: sync.WaitGroup{}}
		consulMod.ProvideUpdates(sub)

		sub.Wg.Add(2)
		b := backend.NewBackend("127.0.0.1:8080", backend.NewMetaMap(nil))
		dp.SendUpdate(backend.BackendUpdate{
			Kind:    backend.UpdBackendAdded,
			Address: b.Address,
			Backend: b,
		})

		waitSub(t, sub, "ReceiveUpdate")

		testutil.Eventually(t, func() bool {
			return callCount.Load() > 0
		}, 1*time.Second, 10*time.Millisecond)

		cancel()
		wg.Wait()

		val, _ := receivedToken.Load().(string)
		if val != "my-secret-kv-token" {
			t.Errorf("Expected header X-Consul-Token 'my-secret-kv-token', got '%s'", val)
		}
	})

	t.Run("token omitted", func(t *testing.T) {
		var receivedToken atomic.Value
		var callCount atomic.Int64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			callCount.Add(1)
			receivedToken.Store(r.Header.Get("X-Consul-Token"))
			w.Header().Set("X-Consul-Index", "1")
			val := base64.StdEncoding.EncodeToString([]byte("10"))
			resp := []consulKVValue{{Key: "foo", Value: val}}
			_ = json.NewEncoder(w).Encode(resp)
		}))
		defer ts.Close()

		src := `
backends_processor "consul_kv" "test_no_token" {
	source = "foo"
	url = "` + ts.URL + `"
	period = "10ms"
	max_period = "20ms"

	value "weight" {
		consul_key = "foo"
		default = "1"
	}
}
`
		block := testutil.ParseHCL(t, src)
		ctx := &hcl.EvalContext{}
		cfg, diags := module.DecodeConfigBlock(block, ctx, "backends_processor")
		if diags.HasErrors() {
			t.Fatalf("Unexpected errors decoding config: %s", diags.Error())
		}

		wg := &sync.WaitGroup{}
		ctxBG, cancel := context.WithCancel(context.Background())
		defer cancel()

		mod, err := module.New(cfg, wg, ctxBG, "backends_processor")
		if err != nil {
			t.Fatalf("Unexpected error creating module: %s", err)
		}
		consulMod := mod.(*ConsulKV)

		dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
		modules := make(module.ModulesRegistry)
		modules.AddModule("foo", dp)
		_ = consulMod.Bind(modules)

		sub := &testutil.DummySubscriber{Wg: sync.WaitGroup{}}
		consulMod.ProvideUpdates(sub)

		sub.Wg.Add(2)
		b := backend.NewBackend("127.0.0.1:8080", backend.NewMetaMap(nil))
		dp.SendUpdate(backend.BackendUpdate{
			Kind:    backend.UpdBackendAdded,
			Address: b.Address,
			Backend: b,
		})

		waitSub(t, sub, "ReceiveUpdate")

		testutil.Eventually(t, func() bool {
			return callCount.Load() > 0
		}, 1*time.Second, 10*time.Millisecond)

		cancel()
		wg.Wait()

		val, _ := receivedToken.Load().(string)
		if val != "" {
			t.Errorf("Expected header X-Consul-Token to be empty, got '%s'", val)
		}
	})
}

// TestConsulKV_WatcherNotRecreatedOnUnrelatedMeta verifies that:
// 1. An UpdBackendModified event with unrelated metadata does NOT cancel and recreate existing watchers (index remains initialized, no new index="" request).
// 2. An UpdBackendModified event that changes the resolved consul_key DOES cancel the old watcher and start a new one for the new key.
func TestConsulKV_WatcherNotRecreatedOnUnrelatedMeta(t *testing.T) {
	var emptyIndexRequests atomic.Int32
	var requestsForKey sync.Map // key path -> count of index="" requests

	// Channel to keep blocking queries pending
	unblockLongPoll := make(chan struct{})
	defer close(unblockLongPoll)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idx := r.URL.Query().Get("index")
		if idx == "" {
			emptyIndexRequests.Add(1)
			val, _ := requestsForKey.LoadOrStore(r.URL.Path, new(atomic.Int32))
			val.(*atomic.Int32).Add(1)

			w.Header().Set("X-Consul-Index", "10")
			res := []consulKVValue{
				{
					Key:   r.URL.Path,
					Value: base64.StdEncoding.EncodeToString([]byte("val")),
				},
			}
			b, _ := json.Marshal(res)
			_, _ = w.Write(b)
			return
		}

		// Blocking query: wait for cancellation or test completion
		select {
		case <-r.Context().Done():
		case <-unblockLongPoll:
			w.Header().Set("X-Consul-Index", "11")
			res := []consulKVValue{
				{
					Key:   r.URL.Path,
					Value: base64.StdEncoding.EncodeToString([]byte("val")),
				},
			}
			b, _ := json.Marshal(res)
			_, _ = w.Write(b)
		}
	}))
	defer ts.Close()

	src := fmt.Sprintf(`
backends_processor "consul_kv" "test_recreate" {
	source = "foo"
	url = "%s"
	period = "50ms"
	max_period = "200ms"
	value "static_key" {
		consul_key = "services/${backend.address}"
		default = "default"
	}
	value "dynamic_key" {
		consul_key = "clusters/${backend.meta.mycluster.tag}"
		default = "default"
	}
}
`, ts.URL)

	block := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}

	cfg, diags := module.DecodeConfigBlock(block, ctx, "backends_processor")
	if diags.HasErrors() {
		t.Fatalf("Unexpected errors: %s", diags.Error())
	}

	wg := &sync.WaitGroup{}
	ctxBG, cancel := context.WithCancel(context.Background())
	defer cancel()

	mod, err := module.New(cfg, wg, ctxBG, "backends_processor")
	if err != nil {
		t.Fatalf("Unexpected error: %s", err)
	}
	consulMod := mod.(*ConsulKV)

	dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
	modules := make(module.ModulesRegistry)
	modules.AddModule("foo", dp)
	_ = consulMod.Bind(modules)

	sub := &testutil.DummySubscriber{Wg: sync.WaitGroup{}}
	consulMod.ProvideUpdates(sub)

	sub.Wg.Add(1)
	dp.Backends.MarkReady()
	waitSub(t, sub, "Wait for initial UpdReady")

	// Initial backend addition with mycluster.tag = "blue"
	b := backend.NewBackend("10.0.0.1:8080", nil)
	b.Meta.Set("mycluster", "tag", cty.StringVal("blue"))

	// We expect 1 update for add, plus 2 updates when the 2 initial watchers fetch data
	sub.Wg.Add(3)
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendAdded, Address: b.Address, Backend: b})
	waitSub(t, sub, "Wait for backend add and initial fetches")

	// Both initial watchers should have fetched with index="" exactly once
	testutil.Eventually(t, func() bool {
		return emptyIndexRequests.Load() == 2
	}, 1*time.Second, 10*time.Millisecond)

	// Case 1: Send UpdBackendModified with UNRELATED metadata (mycluster.tag and address unchanged)
	bUnrelated := b.Clone()
	bUnrelated.Meta.Set("healthcheck", "status", cty.StringVal("passing"))

	sub.Wg.Add(1)
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendModified, Address: bUnrelated.Address, Backend: bUnrelated})
	waitSub(t, sub, "Wait for unrelated metadata update")

	// Give a brief moment to ensure no new watcher starts
	time.Sleep(50 * time.Millisecond)

	// Verify that NO new watcher was created (emptyIndexRequests must still be 2)
	if got := emptyIndexRequests.Load(); got != 2 {
		t.Errorf("watchers were recreated on unrelated metadata update: expected 2 index=\"\" requests, got %d", got)
	}

	// Case 2: Send UpdBackendModified where dynamic_key's resolved key changes (tag: blue -> green)
	bKeyChange := bUnrelated.Clone()
	bKeyChange.Meta.Set("mycluster", "tag", cty.StringVal("green"))

	// Expect 1 update for backend modification + 1 update when the new dynamic watcher fetches "clusters/green"
	sub.Wg.Add(2)
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendModified, Address: bKeyChange.Address, Backend: bKeyChange})
	waitSub(t, sub, "Wait for key change update and new watcher fetch")

	// Verify that ONLY ONE new watcher was created (for clusters/green, bringing total emptyIndexRequests to 3)
	if got := emptyIndexRequests.Load(); got != 3 {
		t.Errorf("expected 3 total index=\"\" requests after key change, got %d", got)
	}

	// Verify static_key was NOT refetched
	if staticVal, ok := requestsForKey.Load("/v1/kv/services/10.0.0.1:8080"); !ok || staticVal.(*atomic.Int32).Load() != 1 {
		t.Errorf("static_key watcher should not have been recreated")
	}

	// Verify clusters/green was fetched
	if greenVal, ok := requestsForKey.Load("/v1/kv/clusters/green"); !ok || greenVal.(*atomic.Int32).Load() != 1 {
		t.Errorf("expected new watcher to fetch clusters/green")
	}
}

// TestConsulKV_FetchTimeout verifies that a Consul endpoint that never answers
// makes the watcher fetch fail at the configured timeout, and that the wait hint stays below it.
func TestConsulKV_FetchTimeout(t *testing.T) {
	waitHint := make(chan string, 1)
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case waitHint <- r.URL.Query().Get("wait"):
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer ts.Close()
	defer close(release)

	w := &consulKVWatcher{url: ts.URL, key: "key", timeout: 100 * time.Millisecond, ctx: context.Background()}

	start := time.Now()
	_, err := w.fetch()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("fetch took %v, expected about 100ms", elapsed)
	}
	if got := <-waitHint; got != "87ms" {
		t.Errorf("expected wait=87ms, got %q", got)
	}
}

func TestConsulKV_ReadyAfterRemovingUncheckedBackend(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer func() {
		close(release)
		ts.Close()
	}()

	src := `
backends_processor "consul_kv" "test_ready_remove" {
	source  = "foo"
	url     = "` + ts.URL + `"
	timeout = "5s"
	value "weight" {
		consul_key = "services/${backend.address}"
		default    = "1"
	}
}
`
	block := testutil.ParseHCL(t, src)
	cfg, diags := module.DecodeConfigBlock(block, nil, "backends_processor")
	if diags.HasErrors() {
		t.Fatalf("unexpected decode error: %v", diags)
	}

	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		wg.Wait()
	}()

	mod, err := module.New(cfg, &wg, ctx, "backends_processor")
	if err != nil {
		t.Fatalf("failed to create module: %v", err)
	}
	ckv := mod.(*ConsulKV)

	dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
	reg := make(module.ModulesRegistry)
	reg.AddModule("foo", dp)
	if err := ckv.Bind(reg); err != nil {
		t.Fatalf("Bind failed: %v", err)
	}

	b := backend.NewBackend("127.0.0.1:8080", nil)
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendAdded, Address: b.Address, Backend: b})
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdReady})

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Consul KV watcher request")
	}

	select {
	case <-ckv.Ready():
		t.Fatal("expected ConsulKV not to be ready before initial watcher completes")
	default:
	}

	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendRemoved, Address: b.Address})

	select {
	case <-ckv.Ready():
	case <-time.After(2 * time.Second):
		t.Fatal("expected ConsulKV to become ready after removing unchecked initial backend")
	}
}

func TestConsulKV_NoGhostUpdateAfterRemoval(t *testing.T) {
	inFlight := make(chan struct{}, 1)
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case inFlight <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("X-Consul-Index", "2")
		val := base64.StdEncoding.EncodeToString([]byte("42"))
		_ = json.NewEncoder(w).Encode([]consulKVValue{{Key: "k", Value: val}})
	}))
	defer ts.Close()

	src := `
backends_processor "consul_kv" "test_no_ghost" {
	source = "foo"
	url    = "` + ts.URL + `"
	value "weight" {
		consul_key = "k"
		default    = "1"
	}
}
`
	block := testutil.ParseHCL(t, src)
	cfg, diags := module.DecodeConfigBlock(block, nil, "backends_processor")
	if diags.HasErrors() {
		t.Fatalf("unexpected decode error: %v", diags)
	}

	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		wg.Wait()
	}()

	mod, err := module.New(cfg, &wg, ctx, "backends_processor")
	if err != nil {
		t.Fatalf("failed to create module: %v", err)
	}
	ckv := mod.(*ConsulKV)

	dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
	reg := make(module.ModulesRegistry)
	reg.AddModule("foo", dp)
	_ = ckv.Bind(reg)

	var removedSeen atomic.Bool
	var ghostSeen atomic.Bool
	ckv.ProvideUpdates(updateFuncSubscriber(func(u backend.BackendUpdate) {
		if u.Kind == backend.UpdBackendRemoved {
			removedSeen.Store(true)
		} else if removedSeen.Load() && u.Kind == backend.UpdBackendModified {
			ghostSeen.Store(true)
		}
	}))

	b := backend.NewBackend("127.0.0.1:8081", nil)
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendAdded, Address: b.Address, Backend: b})

	select {
	case <-inFlight:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watcher request")
	}

	// Remove backend and simultaneously release the in-flight HTTP response
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendRemoved, Address: b.Address})
	close(release)

	testutil.Eventually(t, func() bool {
		return removedSeen.Load()
	}, 2*time.Second, 10*time.Millisecond)

	testutil.Consistently(t, func() bool {
		return !ghostSeen.Load()
	}, 150*time.Millisecond, 10*time.Millisecond)
}

type updateFuncSubscriber func(backend.BackendUpdate)

func (f updateFuncSubscriber) ReceiveUpdate(u backend.BackendUpdate) { f(u) }

func TestConsulKV_404UpdatesConsulIndex(t *testing.T) {
	var seenIndices []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenIndices = append(seenIndices, r.URL.Query().Get("index"))
		w.Header().Set("X-Consul-Index", "42")
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()

	w := &consulKVWatcher{url: ts.URL, key: "missing", timeout: time.Second, ctx: context.Background()}

	val, err := w.fetch()
	if err != nil {
		t.Fatalf("unexpected error on first 404 fetch: %v", err)
	}
	if !val.IsNull() {
		t.Fatalf("expected null value on 404, got %v", val)
	}

	_, err = w.fetch()
	if err != nil {
		t.Fatalf("unexpected error on second 404 fetch: %v", err)
	}

	if len(seenIndices) != 2 || seenIndices[0] != "" || seenIndices[1] != "42" {
		t.Fatalf("expected indices [\"\" \"42\"], got %q", seenIndices)
	}
}




