package redis

import (
	"context"
	"fmt"
	"mlb/backend"
	"mlb/misc"
	"mlb/module"
	"mlb/testutil"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

func TestRedisCheckerConfig(t *testing.T) {
	hclBlock := testutil.ParseHCL(t, `
		backends_processor "redis" "test" {
			source = "inventory.static.test"
			period = "500ms"
			max_period = "2s"
			connect_timeout = "2s"
		}
	`)
	ctx := &hcl.EvalContext{}
	config, diags := module.DecodeConfigBlock(hclBlock, ctx, "backends_processor")
	if diags.HasErrors() {
		t.Fatalf("unexpected errors: %s", diags.Error())
	}
	if config.Type != "redis" {
		t.Errorf("expected type redis, got %s", config.Type)
	}
}

func TestRedisChecker_ValidateConfig(t *testing.T) {
	hclBlock := testutil.ParseHCL(t, `
		backends_processor "redis" "test" {
			source = "inventory.static.test"
			period = "invalid"
		}
	`)
	ctx := &hcl.EvalContext{}
	config, _ := module.DecodeConfigBlock(hclBlock, ctx, "backends_processor")
	diags := module.ValidateConfig(config, "backends_processor")
	if !diags.HasErrors() {
		t.Error("expected error for invalid period")
	}

	hclBlock = testutil.ParseHCL(t, `
		backends_processor "redis" "test" {
			source = "inventory.static.test"
			max_period = "invalid"
		}
	`)
	config, _ = module.DecodeConfigBlock(hclBlock, ctx, "backends_processor")
	diags = module.ValidateConfig(config, "backends_processor")
	if !diags.HasErrors() {
		t.Error("expected error for invalid max_period")
	}

	hclBlock = testutil.ParseHCL(t, `
		backends_processor "redis" "test" {
			source = "inventory.static.test"
			connect_timeout = "invalid"
		}
	`)
	config, _ = module.DecodeConfigBlock(hclBlock, ctx, "backends_processor")
	diags = module.ValidateConfig(config, "backends_processor")
	if !diags.HasErrors() {
		t.Error("expected error for invalid connect_timeout")
	}
}

type mockSubscriber struct{}

func (s *mockSubscriber) ReceiveUpdate(upd backend.BackendUpdate) {}

func TestRedisChecker_Integration(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()
	redisAddr := ln.Addr().String()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 4096)
				for {
					n, err := c.Read(buf)
					if err != nil {
						return
					}
					smsg := string(buf[:n])
					upcmd := strings.ToUpper(smsg)
					// Handle pipelined initialization
					if strings.Contains(upcmd, "HELLO") {
						_, _ = c.Write([]byte("-ERR unknown command 'hello'\r\n"))
					}
					// Respond to each CLIENT command found in the message
					for i := 0; i < strings.Count(upcmd, "CLIENT"); i++ {
						_, _ = c.Write([]byte("+OK\r\n"))
					}
					if strings.Contains(upcmd, "INFO") {
						info := "# Replication\r\nrole:master\r\nconnected_slaves:0\r\n"
						_, _ = fmt.Fprintf(c, "$%d\r\n%s\r\n", len(info), info)
					}
					if strings.Contains(upcmd, "ROLE") {
						_, _ = c.Write([]byte("*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n"))
					}
					if strings.Contains(upcmd, "PING") {
						_, _ = c.Write([]byte("+PONG\r\n"))
					}
				}
			}(conn)
		}
	}()

	src := `
backends_processor "redis" "test" {
	source = "foo"
	period = "100ms"
}
`
	hclBlock := testutil.ParseHCL(t, src)
	ctx := &hcl.EvalContext{}
	config, _ := module.DecodeConfigBlock(hclBlock, ctx, "backends_processor")

	wg := &sync.WaitGroup{}
	bgCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mod, err := module.New(config, wg, bgCtx, "backends_processor")
	if err != nil {
		t.Fatalf("Unexpected error: %s", err)
	}
	redisChecker := mod.(*RedisChecker)

	dp := &testutil.DummyProvider{ID: "foo", Backends: backend.NewRegistry(zerolog.Nop(), false)}
	modules := make(module.ModulesRegistry)
	modules.AddModule("foo", dp)
	_ = redisChecker.Bind(modules)

	// Add backend
	b := backend.NewBackend(redisAddr, nil)

	dp.Backends.MarkReady()
	dp.SendUpdate(backend.BackendUpdate{
		Kind:    backend.UpdBackendAdded,
		Address: redisAddr,
		Backend: b,
	})

	select {
	case <-redisChecker.Ready():
		// OK
	case <-time.After(1 * time.Second):
		t.Errorf("Timeout waiting for redis readiness")
	}

	// Wait for check
	testutil.Eventually(t, func() bool {
		list := redisChecker.GetBackendList()
		if len(list) != 1 {
			return false
		}
		status, ok := list[0].Meta.Get("redis", "status")
		if !ok || !status.IsKnown() {
			return false
		}
		if status.IsNull() {
			return false
		}
		return status.AsString() == "ok"
	}, 2*time.Second, 50*time.Millisecond)

	list := redisChecker.GetBackendList()
	if len(list) != 1 {
		t.Errorf("expected 1 backend, got %d", len(list))
	}

	// Modify backend
	redisChecker.ReceiveUpdate(backend.BackendUpdate{
		Kind:    backend.UpdBackendModified,
		Address: redisAddr,
		Backend: b,
	})

	// GetBackendList & ProvideUpdates
	redisChecker.GetBackendList()
	redisChecker.ProvideUpdates(&mockSubscriber{})

	// Remove backend
	redisChecker.ReceiveUpdate(backend.BackendUpdate{
		Kind:    backend.UpdBackendRemoved,
		Address: redisAddr,
	})

	// Lifecycle tests
	statusChan := make(chan *backend.Backend, 1)
	check := NewRedisCheck(b.Clone(), "", time.Millisecond, time.Millisecond, 1.0, 100*time.Millisecond, time.Second, 1.5, 3, time.Second, time.Second, time.Second, statusChan)
	_ = check.StartPolling()
	_ = check.StartPolling() // already running
	select {
	case <-statusChan:
	case <-time.After(2 * time.Second):
		t.Fatal("health check did not publish an update")
	}
	check.StopPolling()
	check.StopPolling() // already stopped
	testutil.Eventually(t, func() bool {
		check.runningMu.Lock()
		defer check.runningMu.Unlock()
		return !check.running
	}, time.Second, time.Millisecond, "health check did not stop")

	cancel()
	wg.Wait()
}

func TestRedisChecker_ModuleMethods(t *testing.T) {
	registry := backend.NewRegistry(zerolog.Nop(), false)
	c := &RedisChecker{
		id:       "test-id",
		source:   "test-source",
		backends: registry,
		updChan:  make(chan backend.BackendUpdate, 1),
	}

	if len(c.GetBackendList()) != 0 {
		t.Errorf("expected empty backend list")
	}

	prov := &testutil.DummyProvider{Backends: registry}
	prov.ProvideUpdates(c)

	modules := make(module.ModulesRegistry)
	provider := &testutil.DummyProvider{ID: "test-source", Backends: registry}
	modules.AddModule("test-source", provider)
	_ = c.Bind(modules)
}

func TestParseResponse(t *testing.T) {
	t.Run("parseRoleResponse", func(t *testing.T) {
		// Master with 2 slaves
		roleMaster := []interface{}{
			"master",
			int64(12345),
			[]interface{}{
				[]interface{}{"127.0.0.1", "6380", "12345"},
				[]interface{}{"127.0.0.1", "6381", "12345"},
			},
		}
		role, readonly, slaves, err := parseRoleResponse(roleMaster)
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if role.AsString() != "master" {
			t.Errorf("expected master, got %s", role.AsString())
		}
		if !readonly.IsKnown() || readonly.IsNull() || readonly.True() {
			t.Error("expected readonly false")
		}
		s, _ := slaves.AsBigFloat().Int64()
		if s != 2 {
			t.Errorf("expected 2 slaves, got %d", s)
		}

		// Slave
		roleSlave := []interface{}{
			"slave",
			"127.0.0.1",
			int64(6379),
			"connected",
			int64(12345),
		}
		role, readonly, slaves, err = parseRoleResponse(roleSlave)
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if role.AsString() != "slave" {
			t.Errorf("expected slave, got %s", role.AsString())
		}
		if !readonly.IsKnown() || readonly.IsNull() || !readonly.True() {
			t.Error("expected readonly true")
		}
		s, _ = slaves.AsBigFloat().Int64()
		if s != 0 {
			t.Errorf("expected 0 slaves, got %d", s)
		}
	})

	t.Run("parseInfoResponse", func(t *testing.T) {
		// Master with 1 slave
		infoMaster := "# Replication\nrole:master\nconnected_slaves:1\nslave0:ip=127.0.0.1,port=6380,state=online,offset=123,lag=0\n"
		role, readonly, slaves, mls, msip := parseInfoResponse(infoMaster)
		_ = msip // Ignore unused msip
		if role.AsString() != "master" {
			t.Errorf("expected master, got %s", role.AsString())
		}
		if !readonly.IsKnown() || readonly.IsNull() || readonly.True() {
			t.Error("expected readonly false")
		}
		s, _ := slaves.AsBigFloat().Int64()
		if s != 1 {
			t.Errorf("expected 1 slave, got %d", s)
		}
		if mls.AsString() != "unknown" {
			t.Errorf("expected unknown master_link_status for master, got %s", mls.AsString())
		}

		// Slave
		infoSlave := "# Replication\nrole:slave\nmaster_host:127.0.0.1\nmaster_port:6379\nmaster_link_status:up\nmaster_sync_in_progress:0\nconnected_slaves:0\n"
		role, readonly, slaves, mls, msip = parseInfoResponse(infoSlave)
		if role.AsString() != "slave" {
			t.Errorf("expected slave, got %s", role.AsString())
		}
		if !readonly.IsKnown() || readonly.IsNull() || !readonly.True() {
			t.Error("expected readonly true")
		}
		s, _ = slaves.AsBigFloat().Int64()
		if s != 0 {
			t.Errorf("expected 0 slaves, got %d", s)
		}
		if mls.AsString() != "up" {
			t.Errorf("expected up master_link_status, got %s", mls.AsString())
		}
		if !msip.IsKnown() || msip.IsNull() || msip.True() {
			t.Error("expected master_sync_in_progress false")
		}

		// Syncing slave
		infoSyncing := "# Replication\nrole:slave\nmaster_link_status:down\nmaster_sync_in_progress:1\n"
		_, _, _, mls, msip = parseInfoResponse(infoSyncing)
		if mls.AsString() != "down" {
			t.Errorf("expected down master_link_status, got %s", mls.AsString())
		}
		if !msip.IsKnown() || msip.IsNull() || !msip.True() {
			t.Error("expected master_sync_in_progress true")
		}
	})
}

type mockRedisClient struct {
	redis.Cmdable
	roleFunc func(ctx context.Context) *redis.Cmd
	infoFunc func(ctx context.Context, section ...string) *redis.StringCmd
}

func (m *mockRedisClient) Do(ctx context.Context, args ...interface{}) *redis.Cmd {
	if len(args) > 0 && args[0] == "ROLE" {
		return m.roleFunc(ctx)
	}
	return nil
}

func (m *mockRedisClient) Info(ctx context.Context, section ...string) *redis.StringCmd {
	return m.infoFunc(ctx, section...)
}

func (m *mockRedisClient) Close() error {
	return nil
}

func TestRedisCheck_UpdateStatus(t *testing.T) {
	b := backend.NewBackend("127.0.0.1:6379", nil)
	statusChan := make(chan *backend.Backend, 1)
	check := NewRedisCheck(b, "", time.Second, 5*time.Second, 1.5, 100*time.Millisecond, time.Second, 1.5, 3, time.Second, time.Second, time.Second, statusChan)
	check.ctx = context.Background()
	check.ticker = misc.NewExponentialBackoffTicker(time.Second, 5*time.Second, 1.5)

	mock := &mockRedisClient{}
	check.client = mock

	t.Run("master role", func(t *testing.T) {
		mock.roleFunc = func(ctx context.Context) *redis.Cmd {
			cmd := redis.NewCmd(ctx)
			cmd.SetVal([]interface{}{"master", int64(123), []interface{}{}})
			return cmd
		}
		mock.infoFunc = func(ctx context.Context, section ...string) *redis.StringCmd {
			cmd := redis.NewStringCmd(ctx)
			cmd.SetVal("# Replication\nrole:master\nconnected_slaves:0\n")
			return cmd
		}

		check.updateStatus()

		select {
		case updated := <-statusChan:
			if updated != b {
				t.Fatal("expected backend on statusChan")
			}
		case <-time.After(100 * time.Millisecond):
			t.Fatal("timeout waiting for status update")
		}

		status, _ := b.Meta.Get("redis", "status")
		if status.AsString() != "ok" {
			t.Errorf("expected status ok, got %s", status.AsString())
		}
		role, _ := b.Meta.Get("redis", "role")
		if role.AsString() != "master" {
			t.Errorf("expected role master, got %s", role.AsString())
		}
		slaves, _ := b.Meta.Get("redis", "connected_slaves")
		if slaves.IsNull() {
			t.Error("expected connected_slaves to be set")
		}
		mls, _ := b.Meta.Get("redis", "master_link_status")
		if mls.AsString() != "unknown" {
			t.Errorf("expected master_link_status unknown, got %s", mls.AsString())
		}
	})

	t.Run("slave role fallback info", func(t *testing.T) {
		mock.roleFunc = func(ctx context.Context) *redis.Cmd {
			cmd := redis.NewCmd(ctx)
			cmd.SetErr(fmt.Errorf("ROLE not supported"))
			return cmd
		}
		mock.infoFunc = func(ctx context.Context, section ...string) *redis.StringCmd {
			cmd := redis.NewStringCmd(ctx)
			cmd.SetVal("# Replication\nrole:slave\nconnected_slaves:0\nmaster_link_status:up\nmaster_sync_in_progress:0\n")
			return cmd
		}

		check.updateStatus()

		select {
		case <-statusChan:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("timeout waiting for status update")
		}

		role, _ := b.Meta.Get("redis", "role")
		if role.AsString() != "slave" {
			t.Errorf("expected role slave, got %s", role.AsString())
		}
		readonly, _ := b.Meta.Get("redis", "readonly")
		if !readonly.True() {
			t.Error("expected readonly true")
		}
		mls, _ := b.Meta.Get("redis", "master_link_status")
		if mls.AsString() != "up" {
			t.Errorf("expected master_link_status up, got %s", mls.AsString())
		}
		msip, _ := b.Meta.Get("redis", "master_sync_in_progress")
		if msip.True() {
			t.Error("expected master_sync_in_progress false")
		}
	})

	t.Run("retry success", func(t *testing.T) {
		attempt := 0
		mock.infoFunc = func(ctx context.Context, section ...string) *redis.StringCmd {
			attempt++
			cmd := redis.NewStringCmd(ctx)
			if attempt < 3 {
				cmd.SetErr(fmt.Errorf("connection error"))
				return cmd
			}
			cmd.SetVal("# Replication\nrole:master\n")
			return cmd
		}
		mock.roleFunc = func(ctx context.Context) *redis.Cmd {
			cmd := redis.NewCmd(ctx)
			cmd.SetErr(fmt.Errorf("ROLE not supported"))
			return cmd
		}

		check.updateStatus()

		select {
		case <-statusChan:
		case <-time.After(1 * time.Second): // Needs to be long enough for retries
			t.Fatal("timeout waiting for status update")
		}

		status, _ := b.Meta.Get("redis", "status")
		if status.AsString() != "ok" {
			t.Errorf("expected status ok, got %s", status.AsString())
		}
		if attempt != 3 {
			t.Errorf("expected 3 attempts, got %d", attempt)
		}
	})

	t.Run("retry fail", func(t *testing.T) {
		attempt := 0
		mock.infoFunc = func(ctx context.Context, section ...string) *redis.StringCmd {
			attempt++
			cmd := redis.NewStringCmd(ctx)
			cmd.SetErr(fmt.Errorf("connection error"))
			return cmd
		}

		check.updateStatus()

		select {
		case <-statusChan:
		case <-time.After(1 * time.Second): // Needs to be long enough for retries
			t.Fatal("timeout waiting for status update")
		}

		status, _ := b.Meta.Get("redis", "status")
		if status.AsString() != "err" {
			t.Errorf("expected status err, got %s", status.AsString())
		}
		if attempt != 3 {
			t.Errorf("expected 3 attempts, got %d", attempt)
		}
	})
}

func TestRedisReadyAfterRemovingUncheckedBackend(t *testing.T) {
	// Start a TCP listener that accepts connections and never replies,
	// so the initial health check stays pending until the backend is removed.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	accepted := make(chan struct{}, 1)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			select {
			case accepted <- struct{}{}:
			default:
			}
			defer conn.Close()
		}
	}()

	hclSrc := `
backends_processor "redis" "test" {
	source          = "dummy"
	period          = "10s"
	max_period      = "10s"
	connect_timeout = "5s"
	read_timeout    = "5s"
	write_timeout   = "5s"
}
`
	block := testutil.ParseHCL(t, hclSrc)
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
	rc := mod.(*RedisChecker)

	dp := &testutil.DummyProvider{ID: "dummy", Backends: backend.NewRegistry(zerolog.Nop(), false)}
	reg := make(module.ModulesRegistry)
	reg.AddModule("dummy", dp)
	if err := rc.Bind(reg); err != nil {
		t.Fatalf("Bind failed: %v", err)
	}

	b := backend.NewBackend(ln.Addr().String(), nil)
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendAdded, Address: b.Address, Backend: b})
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdReady})

	select {
	case <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Redis check to connect")
	}

	// Still not ready while initial check is in flight
	select {
	case <-rc.Ready():
		t.Fatal("expected RedisChecker not to be ready before initial check completes")
	default:
	}

	// Removing the pending initial backend must trigger readiness
	dp.SendUpdate(backend.BackendUpdate{Kind: backend.UpdBackendRemoved, Address: b.Address})

	select {
	case <-rc.Ready():
	case <-time.After(2 * time.Second):
		t.Fatal("expected RedisChecker to become ready after removing unchecked initial backend")
	}
}

