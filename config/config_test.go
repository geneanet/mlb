// Package config_test handles the loading and parsing of the MLB configuration file.
package config_test

import (
	"fmt"
	"io"
	_ "mlb/backends_inventory/consul"
	_ "mlb/backends_inventory/static"
	_ "mlb/backends_processor/consul_kv"
	_ "mlb/backends_processor/mysql"
	_ "mlb/backends_processor/redis"
	_ "mlb/backends_processor/simple_filter"
	_ "mlb/balancer/wlc"
	_ "mlb/balancer/wrr"
	"mlb/config"
	"mlb/config/validation"
	"mlb/metrics"
	"mlb/module"
	_ "mlb/proxy/memcache"
	_ "mlb/proxy/redis"
	_ "mlb/proxy/tcp"
	"mlb/system"
	"mlb/testutil"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/zclconf/go-cty/cty"
)

func TestConfigurationValidation(t *testing.T) {
	for _, tc := range []struct {
		category string
		kind     string
		body     string
		attr     string
		bad      string
		good     string
	}{
		{"backends_inventory", "consul", `service = "test"`, "url", `"localhost:8500"`, `"https://localhost:8500"`},
		{"backends_inventory", "consul", `url = "http://localhost:8500"`, "service", `" "`, `"test"`},
		{"backends_inventory", "consul", "url = \"http://localhost:8500\"\nservice = \"test\"", "backoff_factor", "0.5", "0"},
		{"backends_inventory", "static", "", "hosts", `["localhost"]`, `["localhost:6379"]`},
		{"backends_processor", "consul_kv", `url = "http://localhost:8500"`, "source", `""`, `"test"`},
		{"backends_processor", "mysql", `source = "test"`, "retry_backoff_factor", "-1", "1.5"},
		{"backends_processor", "redis", `source = "test"`, "backoff_factor", "0.5", "1"},
		{"backends_processor", "simple_filter", "source = \"test\"\ncondition = true", "limit", "-1", "0"},
		{"backends_processor", "simple_filter", "source = \"test\"\ncondition = true", "sort_order", `"ascending"`, `"DESC"`},
		{"balancer", "wrr", "source = \"test\"\nweight = 1", "timeout", `"-1s"`, `"0s"`},
		{"balancer", "wlc", "source = \"test\"\nweight = 1", "timeout", `"-1s"`, `"0s"`},
		{"proxy", "tcp", `source = "test"`, "addresses", `["localhost"]`, `["unix:/tmp/mlb.sock", "[::1]:0"]`},
		{"proxy", "tcp", `source = "test"`, "client_timeout", `"-1s"`, `"0s"`},
		{"proxy", "tcp", `source = "test"`, "buffer_size", `"18446744073709551617"`, `"16kb"`},
		{"proxy", "redis", `source = "test"`, "preconnect", "-1", "0"},
		{"proxy", "redis", `source = "test"`, "healthcheck_timeout", `"0s"`, `"1ms"`},
		{"proxy", "redis", `source = "test"`, "reset_timeout", `"0s"`, `"1ms"`},
		{"proxy", "redis", `source = "test"`, "max_reused_buffer_size", `"8kb"`, `"16kb"`},
		{"proxy", "memcache", `source = "test"`, "client_queue_size", "-1", "0"},
		{"proxy", "memcache", `source = "test"`, "backend_input_queue_size", "-1", "0"},
		{"proxy", "memcache", `source = "test"`, "backend_inflight_queue_size", "-1", "0"},
		{"proxy", "memcache", `source = "test"`, "max_fields_per_command", "-1", "0"},
		{"proxy", "memcache", `source = "test"`, "backend_min_connections", "-1", "0"},
		{"proxy", "memcache", "source = \"test\"\nbackend_min_connections = 3", "backend_max_connections", "2", "0"},
		{"proxy", "memcache", `source = "test"`, "backend_max_connections", "-1", "1"},
		{"system", "", "", "gomaxprocs", "-1", "0"},
		{"system", "", "", "pid_file", `"/tmp/pid\u0000"`, `""`},
		{"metrics", "", `shutdown_timeout = "1s"`, "address", `"unix:"`, `":0"`},
		{"metrics", "", `address = ":0"`, "shutdown_timeout", `"0s"`, `"1s"`},
	} {
		for _, valid := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%s/%s/%t", tc.category, tc.kind, tc.attr, valid), func(t *testing.T) {
				value := tc.bad
				if valid {
					value = tc.good
				}
				header := tc.category
				if tc.kind != "" {
					header += fmt.Sprintf(" %q \"test\"", tc.kind)
				}
				block := testutil.ParseHCL(t, fmt.Sprintf("%s {\n%s\n%s = %s\n}", header, tc.body, tc.attr, value))
				var diags hcl.Diagnostics
				switch tc.category {
				case "system":
					_, diags = system.DecodeConfigBlock(block, nil)
				case "metrics":
					_, diags = metrics.DecodeConfigBlock(block, nil)
				default:
					_, diags = module.DecodeConfigBlock(block, &hcl.EvalContext{}, tc.category)
				}
				if diags.HasErrors() == valid {
					t.Fatalf("valid=%v, diagnostics=%v", valid, diags)
				}
			})
		}
	}
}

func TestEmptyConfigurationIDs(t *testing.T) {
	for _, tc := range []struct {
		category string
		config   string
	}{
		{"backends_inventory", `backends_inventory "static" "" { hosts = [] }`},
		{"backends_processor", `backends_processor "consul_kv" "test" {
			source = "test"
			url = "http://localhost:8500"
			value "" {
				consul_key = "key"
				default = ""
			}
		}`},
	} {
		block := testutil.ParseHCL(t, tc.config)
		if _, diags := module.DecodeConfigBlock(block, &hcl.EvalContext{}, tc.category); !diags.HasErrors() {
			t.Errorf("%s: empty ID was accepted", tc.category)
		}
	}
}

func TestPositivePollingIntervals(t *testing.T) {
	for _, mod := range []struct {
		category string
		name     string
		body     string
		attrs    []string
	}{
		{"backends_inventory", "consul", `url = "http://localhost:8500"
service = "test"`, []string{"period", "max_period"}},
		{"backends_processor", "consul_kv", `source = "test"
url = "http://localhost:8500"`, []string{"period", "max_period"}},
		{"backends_processor", "mysql", `source = "test"
connect_timeout = "0s"
read_timeout = "0s"
write_timeout = "0s"
conn_max_lifetime = "0s"`, []string{"period", "max_period", "retry_period", "retry_max_period"}},
		{"backends_processor", "redis", `source = "test"
connect_timeout = "0s"
read_timeout = "0s"
write_timeout = "0s"`, []string{"period", "max_period", "retry_period", "retry_max_period"}},
		{"proxy", "redis", `source = "test"
idle_timeout = "0s"`, []string{"idle_cleanup_period"}},
	} {
		for _, attr := range mod.attrs {
			for _, value := range []string{"", "1ms", "0s", "-1s", "invalid"} {
				t.Run(mod.category+"/"+mod.name+"/"+attr+"/"+value, func(t *testing.T) {
					body := mod.body
					if value != "" {
						body += fmt.Sprintf("\n%s = %q", attr, value)
					}
					block := testutil.ParseHCL(t, fmt.Sprintf("%s %q \"test\" {\n%s\n}", mod.category, mod.name, body))
					_, diags := module.DecodeConfigBlock(block, &hcl.EvalContext{}, mod.category)
					wantErr := value != "" && value != "1ms"
					if diags.HasErrors() != wantErr {
						t.Fatalf("unexpected validation result: %v", diags)
					}
				})
			}
		}
	}
}

func TestCheckPositiveIntegerMinimum(t *testing.T) {
	for _, value := range []int{4, 5, 6} {
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			var diags hcl.Diagnostics
			validation.CheckPositiveInteger(&diags, value, "capacity", 5)
			if diags.HasErrors() != (value < 5) {
				t.Fatalf("unexpected validation result: %v", diags)
			}
		})
	}
}

func TestNonNegativeRetryAttempts(t *testing.T) {
	for _, name := range []string{"mysql", "redis"} {
		for _, attempts := range []int{-1, 0, 1, 3} {
			t.Run(fmt.Sprintf("%s/%d", name, attempts), func(t *testing.T) {
				block := testutil.ParseHCL(t, fmt.Sprintf(`
backends_processor %q "test" {
	source = "test"
	retry_max_attempts = %d
}`, name, attempts))
				_, diags := module.DecodeConfigBlock(block, &hcl.EvalContext{}, "backends_processor")
				if diags.HasErrors() != (attempts < 0) {
					t.Fatalf("unexpected validation result: %v", diags)
				}
			})
		}
	}
}

func TestCheckByteSize(t *testing.T) {
	for _, tt := range []struct {
		name    string
		value   cty.Value
		wantErr bool
	}{
		{"negative number", cty.NumberIntVal(-1), true},
		{"negative string", cty.StringVal("-1"), true},
		{"negative size with suffix", cty.StringVal("-1kb"), true},
		{"zero number", cty.NumberIntVal(0), false},
		{"zero string", cty.StringVal("0kb"), false},
		{"positive number", cty.NumberIntVal(1024), false},
		{"positive size with suffix", cty.StringVal("1kb"), false},
		{"invalid unit", cty.StringVal("1xb"), true},
		{"fractional number", cty.NumberFloatVal(1.5), true},
		{"invalid type", cty.BoolVal(true), true},
		{"omitted", cty.NilVal, false},
		{"unknown", cty.UnknownVal(cty.Number), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var diags hcl.Diagnostics
			validation.CheckByteSize(&diags, tt.value, "buffer_size")
			if diags.HasErrors() != tt.wantErr {
				t.Fatalf("unexpected validation result: %v", diags)
			}
		})
	}
}

// TestLoadConfig verifies the end-to-end loading and parsing of HCL configuration files.
// It covers multiple scenarios:
//  1. Valid and exhaustive config: Ensures all block types (backends, processors, balancers, proxies, metrics, system)
//     are correctly recognized and parsed.
//  2. Missing file: Verifies that an appropriate error is returned when the config file does not exist.
//  3. Invalid blocks: Verifies that unknown or malformed blocks trigger diagnostics errors.
func TestLoadConfig(t *testing.T) {
	// Capture stdout to prevent RenderConfigDiag from polluting the test output during deliberate failure cases.
	oldStdout := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	go func() { _, _ = io.Copy(io.Discard, r) }()
	defer func() {
		os.Stdout = oldStdout
		_ = w.Close()
	}()

	// Subtest 1: Successful parsing of a comprehensive, valid configuration.
	t.Run("Valid and exhaustive config", func(t *testing.T) {
		validConfigContent := `
backends_inventory "static" "inv1" {
	hosts = ["127.0.0.1:8080"]
}
backends_inventory "static" "inv2" {
	hosts = ["127.0.0.1:8081"]
}
backends_processor "simple_filter" "proc1" {
	source = "foo"
	condition = true
}
balancer "wrr" "bal1" {
	source = "foo"
	weight = 1
}
proxy "tcp" "prox1" {
	source = "foo"
	addresses = ["127.0.0.1:80"]
}
proxy "redis" "prox2" {
	source = "foo"
	addresses = ["127.0.0.1:6379"]
}
metrics {
	address = "127.0.0.1:9090"
	enable_pprof = true
}
system {
	pid_file = "/tmp/mlb.pid"
	gomaxprocs = 4
	rlimit {
		nofile = 1024
	}
}
`
		tmpDir := t.TempDir()
		filePath := filepath.Join(tmpDir, "config.hcl")
		err := os.WriteFile(filePath, []byte(validConfigContent), 0644)
		if err != nil {
			t.Fatalf("Failed to write test config file: %v", err)
		}

		cfg, diags := config.LoadConfig(filePath)
		if diags.HasErrors() {
			t.Errorf("Unexpected diagnostics errors: %s", diags.Error())
		}
		if cfg == nil {
			t.Fatalf("Expected non-nil config object")
		}

		if cfg.System == nil {
			t.Fatalf("Expected System config to be parsed")
		}
		if cfg.System.PIDFile != "/tmp/mlb.pid" {
			t.Errorf("Expected PIDFile /tmp/mlb.pid, got %s", cfg.System.PIDFile)
		}
		if cfg.System.GoMaxProcs != 4 {
			t.Errorf("Expected GoMaxProcs 4, got %d", cfg.System.GoMaxProcs)
		}
		if cfg.Metrics == nil {
			t.Fatalf("Expected Metrics config to be parsed")
		}
		if !cfg.Metrics.EnablePprof {
			t.Errorf("Expected Metrics.EnablePprof to be true, got false")
		}
	})

	// Subtest 2: Handling of non-existent configuration file.
	t.Run("Invalid config missing file", func(t *testing.T) {
		cfg, diags := config.LoadConfig("non_existent_file.hcl")
		if !diags.HasErrors() {
			t.Errorf("Expected errors for missing file, but got none")
		}
		if cfg == nil {
			t.Errorf("Expected config structure to be initialized even on file read error")
		}
	})

	// Subtest 3: Handling of unknown block types or invalid attributes.
	t.Run("Invalid blocks to trigger nil configs", func(t *testing.T) {
		invalidConfigContent := `
backends_inventory "unknown" "inv1" {
}
backends_processor "unknown" "proc1" {
	source = "foo"
}
balancer "unknown" "bal1" {
	source = "foo"
}
proxy "unknown" "prox1" {
	source = "foo"
}
metrics {
	invalid_attr = true
}
system {
	invalid_attr = true
}
`
		tmpDir := t.TempDir()
		filePath := filepath.Join(tmpDir, "invalid_config.hcl")
		err := os.WriteFile(filePath, []byte(invalidConfigContent), 0644)
		if err != nil {
			t.Fatalf("Failed to write invalid test config file: %v", err)
		}

		_, diags := config.LoadConfig(filePath)
		if !diags.HasErrors() {
			t.Errorf("Expected diagnostics errors for unknown block types, but got none")
		}
	})
}

// TestCheckDuration verifies that the CheckDuration helper correctly identifies valid and invalid duration strings.
func TestCheckDuration(t *testing.T) {
	diags := hcl.Diagnostics{}

	// Valid durations
	validation.CheckDuration(&diags, "1s", "test")
	validation.CheckDuration(&diags, "500ms", "test")
	validation.CheckDuration(&diags, "", "test") // Optional/empty should be valid
	if diags.HasErrors() {
		t.Errorf("Unexpected errors for valid durations: %s", diags.Error())
	}

	// Invalid durations
	validation.CheckDuration(&diags, "invalid", "test_invalid")
	if !diags.HasErrors() {
		t.Error("Expected error for invalid duration 'invalid'")
	}

	diags = hcl.Diagnostics{}
	validation.CheckDuration(&diags, "10", "test_no_unit") // Missing unit
	if !diags.HasErrors() {
		t.Error("Expected error for invalid duration '10'")
	}
}

func TestLoadConfigDuplicateModuleID(t *testing.T) {
	dupConfig := `
backends_inventory "static" "inv1" {
	hosts = ["127.0.0.1:8080"]
}
backends_inventory "static" "inv1" {
	hosts = ["127.0.0.1:8081"]
}
`
	filePath := filepath.Join(t.TempDir(), "dup.hcl")
	if err := os.WriteFile(filePath, []byte(dupConfig), 0644); err != nil {
		t.Fatalf("Failed to write test config: %v", err)
	}

	_, diags := config.LoadConfig(filePath)
	if !diags.HasErrors() {
		t.Fatal("Expected diagnostic error for duplicate module ID, got none")
	}
	if !strings.Contains(diags.Error(), "Duplicate module ID") {
		t.Fatalf("Expected Duplicate module ID error, got: %s", diags.Error())
	}
}

