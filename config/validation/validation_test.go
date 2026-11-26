package validation

import (
	"math"
	"testing"

	"github.com/hashicorp/hcl/v2"
)

func TestCheckAddress(t *testing.T) {
	for _, tt := range []struct {
		address   string
		allowUnix bool
		valid     bool
	}{
		{"localhost:6379", false, true},
		{":0", true, true},
		{"[::1]:6379", false, true},
		{"unix:/tmp/mlb.sock", true, true},
		{"unix:/tmp/mlb.sock", false, false},
		{"unix:", true, false},
		{"unix:/tmp/a\x00b", true, false},
		{"host without port", false, false},
		{"host name:6379", false, false},
		{"localhost:65536", false, false},
		{"localhost:-1", false, false},
	} {
		t.Run(tt.address, func(t *testing.T) {
			var diags hcl.Diagnostics
			CheckAddress(&diags, tt.address, "address", tt.allowUnix)
			if diags.HasErrors() == tt.valid {
				t.Fatalf("valid=%v, diagnostics=%v", tt.valid, diags)
			}
		})
	}
}

func TestCheckURL(t *testing.T) {
	for _, tt := range []struct {
		url   string
		valid bool
	}{
		{"http://localhost:8500", true},
		{"https://[::1]/consul", true},
		{"", false},
		{"/consul", false},
		{"ftp://localhost", false},
		{"http://", false},
		{"http://localhost:65536", false},
		{"http://localhost?token=secret", false},
		{"http://localhost?", false},
		{"http://localhost#fragment", false},
		{"http://[invalid", false},
	} {
		t.Run(tt.url, func(t *testing.T) {
			var diags hcl.Diagnostics
			CheckURL(&diags, tt.url, "url")
			if diags.HasErrors() == tt.valid {
				t.Fatalf("valid=%v, diagnostics=%v", tt.valid, diags)
			}
		})
	}
}

func TestCheckPositiveFloat(t *testing.T) {
	for _, value := range []float64{-1, 0.5, 1, 1.5, math.NaN(), math.Inf(1), math.Inf(-1)} {
		var diags hcl.Diagnostics
		CheckPositiveFloat(&diags, value, "backoff_factor", 1)
		valid := value >= 1 && !math.IsInf(value, 0)
		if diags.HasErrors() == valid {
			t.Errorf("value=%v, diagnostics=%v", value, diags)
		}
	}
}

func TestDurationZeroSemantics(t *testing.T) {
	for _, value := range []string{"", "0s", "-1s", "1ms", "invalid"} {
		var diags hcl.Diagnostics
		CheckDuration(&diags, value, "timeout")
		if diags.HasErrors() != (value == "-1s" || value == "invalid") {
			t.Errorf("timeout=%q, diagnostics=%v", value, diags)
		}
		diags = nil
		CheckPositiveDuration(&diags, value, "period")
		if diags.HasErrors() != (value == "0s" || value == "-1s" || value == "invalid") {
			t.Errorf("period=%q, diagnostics=%v", value, diags)
		}
	}
}
