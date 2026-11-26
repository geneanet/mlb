// Package validation provides shared HCL configuration checks without runtime dependencies.
package validation

import (
	"fmt"
	"math"
	"mlb/util"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/hashicorp/hcl/v2"
	"github.com/zclconf/go-cty/cty"
)

func invalid(diags *hcl.Diagnostics, name, detail string) {
	*diags = append(*diags, &hcl.Diagnostic{
		Severity: hcl.DiagError,
		Summary:  fmt.Sprintf("Invalid %s", name),
		Detail:   detail,
	})
}

// CheckDuration validates an optional non-negative duration.
func CheckDuration(diags *hcl.Diagnostics, val string, name string) {
	checkDuration(diags, val, name, 0)
}

// CheckPositiveDuration validates an optional strictly positive duration.
func CheckPositiveDuration(diags *hcl.Diagnostics, val string, name string) {
	checkDuration(diags, val, name, time.Nanosecond)
}

func checkDuration(diags *hcl.Diagnostics, val, name string, minimum time.Duration) {
	if val == "" {
		return
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		invalid(diags, name, err.Error())
	} else if d < minimum {
		invalid(diags, name, fmt.Sprintf("must be greater than or equal to %s", minimum))
	}
}

// CheckPositiveInteger validates an integer against an optional minimum, defaulting to zero.
func CheckPositiveInteger(diags *hcl.Diagnostics, val int, name string, minValue ...int) {
	minimum := 0
	if len(minValue) > 0 {
		minimum = minValue[0]
	}
	if val < minimum {
		invalid(diags, name, fmt.Sprintf("must be greater than or equal to %d", minimum))
	}
}

// CheckPositiveFloat validates a finite number against an optional minimum, defaulting to zero.
func CheckPositiveFloat(diags *hcl.Diagnostics, val float64, name string, minValue ...float64) {
	minimum := 0.0
	if len(minValue) > 0 {
		minimum = minValue[0]
	}
	if math.IsNaN(val) || math.IsInf(val, 0) || val < minimum {
		invalid(diags, name, fmt.Sprintf("must be finite and greater than or equal to %g", minimum))
	}
}

// CheckByteSize validates an optional byte size against a minimum, defaulting to zero.
func CheckByteSize(diags *hcl.Diagnostics, val cty.Value, name string, minValue ...int) {
	if val.IsNull() || !val.IsKnown() {
		return
	}
	size, err := util.FromCtyByteSize(val)
	if err != nil {
		invalid(diags, name, err.Error())
		return
	}
	CheckPositiveInteger(diags, size, name, minValue...)
}

// CheckRequiredString rejects empty or whitespace-only strings.
func CheckRequiredString(diags *hcl.Diagnostics, val, name string) {
	if strings.TrimSpace(val) == "" {
		invalid(diags, name, "must not be empty")
	}
}

// CheckOneOf validates a string against the supplied choices.
func CheckOneOf(diags *hcl.Diagnostics, val, name string, choices ...string) {
	if !slices.Contains(choices, val) {
		invalid(diags, name, fmt.Sprintf("must be one of %s", strings.Join(choices, ", ")))
	}
}

// CheckPath rejects NUL bytes in an optional filesystem path.
func CheckPath(diags *hcl.Diagnostics, val, name string) {
	if strings.ContainsRune(val, '\x00') {
		invalid(diags, name, "must not contain NUL bytes")
	}
}

// CheckAddress validates a TCP address without resolving its host.
// Unix socket paths are accepted when allowUnix is true.
func CheckAddress(diags *hcl.Diagnostics, val, name string, allowUnix ...bool) {
	if len(allowUnix) > 0 && allowUnix[0] && strings.HasPrefix(val, "unix:") {
		path := strings.TrimPrefix(val, "unix:")
		CheckRequiredString(diags, path, name)
		CheckPath(diags, path, name)
		return
	}
	host, port, err := net.SplitHostPort(val)
	if err != nil {
		invalid(diags, name, err.Error())
		return
	}
	if strings.ContainsFunc(host, unicode.IsSpace) || strings.ContainsRune(host, '\x00') {
		invalid(diags, name, "host must not contain whitespace or NUL bytes")
	}
	if _, err := net.LookupPort("tcp", port); err != nil {
		invalid(diags, name, err.Error())
	}
}

// CheckURL validates an HTTP(S) base URL without resolving its host.
func CheckURL(diags *hcl.Diagnostics, val, name string) {
	u, err := url.Parse(val)
	if err != nil {
		invalid(diags, name, err.Error())
		return
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		invalid(diags, name, "must be an absolute HTTP(S) URL without a query or fragment")
		return
	}
	port := u.Port()
	if port == "" {
		port = "80"
	}
	CheckAddress(diags, net.JoinHostPort(u.Hostname(), port), name)
}
