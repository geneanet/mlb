// Package metrics provides functionality for tracking and exporting application metrics.
package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestMetricsInitializationAndUsage verifies that all defined Prometheus metrics
// (Counters and Gauges) are correctly initialized and can be manipulated (incremented/decremented).
// It tests both backend-side and frontend-side metrics with various labels (address, proxy ID).
func TestMetricsInitializationAndUsage(t *testing.T) {
	const (
		frontendAddress = "0.0.0.0:6379"
		backendAddress  = "127.0.0.1:8080"
		proxyID         = "proxy-1"
	)
	t.Cleanup(func() {
		FeCnxProcessed.DeleteLabelValues(frontendAddress, proxyID)
		BeCnxProcessed.DeleteLabelValues(backendAddress, proxyID)
		FeCnxErrors.DeleteLabelValues(frontendAddress, proxyID)
		FeActCnx.DeleteLabelValues(frontendAddress, proxyID)
		BeActCnx.DeleteLabelValues(backendAddress, proxyID)
		FeBytesIn.DeleteLabelValues(frontendAddress, proxyID)
		FeBytesOut.DeleteLabelValues(frontendAddress, proxyID)
		BeBytesIn.DeleteLabelValues(backendAddress, proxyID)
		BeBytesOut.DeleteLabelValues(backendAddress, proxyID)
		FeRequests.DeleteLabelValues(frontendAddress, proxyID)
		BeRequests.DeleteLabelValues(backendAddress, proxyID)
	})

	// 1. Verify BeCnxProcessed (Backend Connections Processed - Counter)
	BeCnxProcessed.WithLabelValues(backendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(BeCnxProcessed.WithLabelValues(backendAddress, proxyID)); val != 1 {
		t.Errorf("Expected BeCnxProcessed to be 1, got %v", val)
	}

	// 2. Verify BeActCnx (Active Backend Connections - Gauge)
	BeActCnx.WithLabelValues(backendAddress, proxyID).Inc()
	BeActCnx.WithLabelValues(backendAddress, proxyID).Dec()
	if val := testutil.ToFloat64(BeActCnx.WithLabelValues(backendAddress, proxyID)); val != 0 {
		t.Errorf("Expected BeActCnx to be 0 after Inc and Dec, got %v", val)
	}

	// 3. Verify FeCnxErrors (Frontend Connection Errors - Counter)
	FeCnxErrors.WithLabelValues(frontendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(FeCnxErrors.WithLabelValues(frontendAddress, proxyID)); val != 1 {
		t.Errorf("Expected FeCnxErrors to be 1, got %v", val)
	}

	// 4. Verify FeCnxProcessed (Frontend Connections Processed - Counter)
	FeCnxProcessed.WithLabelValues(frontendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(FeCnxProcessed.WithLabelValues(frontendAddress, proxyID)); val != 1 {
		t.Errorf("Expected FeCnxProcessed to be 1, got %v", val)
	}

	// 5. Verify FeActCnx (Active Frontend Connections - Gauge)
	FeActCnx.WithLabelValues(frontendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(FeActCnx.WithLabelValues(frontendAddress, proxyID)); val != 1 {
		t.Errorf("Expected FeActCnx to be 1, got %v", val)
	}

	// 6. Verify FeBytesIn (Frontend Bytes Received - Counter)
	FeBytesIn.WithLabelValues(frontendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(FeBytesIn.WithLabelValues(frontendAddress, proxyID)); val != 1 {
		t.Errorf("Expected FeBytesIn to be 1, got %v", val)
	}

	// 7. Verify FeBytesOut (Frontend Bytes Sent - Counter)
	FeBytesOut.WithLabelValues(frontendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(FeBytesOut.WithLabelValues(frontendAddress, proxyID)); val != 1 {
		t.Errorf("Expected FeBytesOut to be 1, got %v", val)
	}

	// 8. Verify BeBytesIn (Backend Bytes Received - Counter)
	BeBytesIn.WithLabelValues(backendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(BeBytesIn.WithLabelValues(backendAddress, proxyID)); val != 1 {
		t.Errorf("Expected BeBytesIn to be 1, got %v", val)
	}

	// 9. Verify BeBytesOut (Backend Bytes Sent - Counter)
	BeBytesOut.WithLabelValues(backendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(BeBytesOut.WithLabelValues(backendAddress, proxyID)); val != 1 {
		t.Errorf("Expected BeBytesOut to be 1, got %v", val)
	}

	// 10. Verify FeRequests (Frontend Requests - Counter)
	FeRequests.WithLabelValues(frontendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(FeRequests.WithLabelValues(frontendAddress, proxyID)); val != 1 {
		t.Errorf("Expected FeRequests to be 1, got %v", val)
	}

	// 11. Verify BeRequests (Backend Requests - Counter)
	BeRequests.WithLabelValues(backendAddress, proxyID).Inc()
	if val := testutil.ToFloat64(BeRequests.WithLabelValues(backendAddress, proxyID)); val != 1 {
		t.Errorf("Expected BeRequests to be 1, got %v", val)
	}
}
