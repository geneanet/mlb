package dashboard

import (
	"embed"
	"encoding/json"
	"mlb/backend"
	"mlb/config"
	"mlb/module"
	"mlb/util"
	"net/http"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog/log"
)

// FS contains the dashboard static assets.
//
//go:embed index.html css/*.css js/*.js
var FS embed.FS

// TopologyNode represents a node in the MLB module graph.
type TopologyNode struct {
	ID       string   `json:"id"`
	Category string   `json:"category"`
	Type     string   `json:"type"`
	Name     string   `json:"name"`
	Source   string   `json:"source,omitempty"`
	Sources  []string `json:"sources,omitempty"`
	HCL      string   `json:"hcl,omitempty"`
}

// RegisterHandlers registers the dashboard and API endpoints.
func RegisterHandlers(mux *http.ServeMux, ml module.ModulesRegistry, conf *config.Config) {
	// Backends / Modules
	mux.HandleFunc("/backends", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Content-Type", "application/json")
		backendListProviders := module.Filter[backend.BackendListProvider](ml)
		backendsByProvider := make(map[string]backend.BackendsList, len(backendListProviders))
		for id := range backendListProviders {
			provider, err := module.Get[backend.BackendListProvider](backendListProviders, id)
			if err != nil {
				log.Warn().Err(err).Msg("Failed to get backend provider")
				continue
			}
			list := slices.Clone(provider.GetBackendList())
			slices.SortFunc(list, func(a, b *backend.Backend) int {
				if a == nil && b == nil {
					return 0
				}
				if a == nil {
					return -1
				}
				if b == nil {
					return 1
				}
				return strings.Compare(a.Address, b.Address)
			})
			backendsByProvider[id] = list
		}
		out, err := json.Marshal(backendsByProvider)
		if err != nil {
			http.Error(w, "serialization error", http.StatusInternalServerError)
			return
		}
		if _, err := w.Write(out); err != nil {
			log.Warn().Err(err).Msg("Failed to write /backends response")
		}
	})

	// Precompute immutable topology payload once at registration time
	var topologyNodes []TopologyNode
	if conf != nil {
		allModules := [][]*module.Config{
			conf.BackendsInventoryList,
			conf.BackendsProcessorList,
			conf.BalancerList,
			conf.ProxyList,
		}

		type sourceOnly struct {
			Source       string   `hcl:"source,optional"`
			Sources      []string `hcl:"sources,optional"`
			BackupSource string   `hcl:"backup_source,optional"`
			Remain       hcl.Body `hcl:",remain"`
		}

		for _, list := range allModules {
			for _, m := range list {
				node := TopologyNode{
					ID:       m.FullID(),
					Category: m.Category,
					Type:     m.Type,
					Name:     m.Name,
					HCL:      util.RedactHCL(m.RawHCL),
				}
				var so sourceOnly
				_ = gohcl.DecodeBody(m.Config, m.Ctx, &so)

				if len(so.Sources) == 0 && so.Source != "" {
					if so.BackupSource != "" {
						so.Sources = []string{so.Source, so.BackupSource}
					}
				} else if len(so.Sources) > 0 && so.BackupSource != "" && !slices.Contains(so.Sources, so.BackupSource) {
					so.Sources = append(so.Sources, so.BackupSource)
				}

				node.Source = so.Source
				node.Sources = so.Sources
				topologyNodes = append(topologyNodes, node)
			}
		}
	}
	topologyJSON, topologyErr := json.Marshal(topologyNodes)

	// Topology
	mux.HandleFunc("/topology", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Content-Type", "application/json")
		if topologyErr != nil {
			http.Error(w, "serialization error", http.StatusInternalServerError)
			return
		}
		if _, err := w.Write(topologyJSON); err != nil {
			log.Warn().Err(err).Msg("Failed to write /topology response")
		}
	})

	// Proxy Metrics
	mux.HandleFunc("/proxy_metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Content-Type", "application/json")
		mfs, err := prometheus.DefaultGatherer.Gather()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		type ProxyMetrics struct {
			ActiveCnx    float64 `json:"active_connections"`
			ProcessedCnx float64 `json:"processed_connections"`
			BytesIn      float64 `json:"bytes_in"`
			BytesOut     float64 `json:"bytes_out"`
			Requests     float64 `json:"requests"`
			Errors       float64 `json:"errors"`
		}

		res := make(map[string]*ProxyMetrics)

		for _, mf := range mfs {
			name := mf.GetName()
			for _, m := range mf.GetMetric() {
				var proxyID string
				for _, l := range m.GetLabel() {
					if l.GetName() == "proxy" {
						proxyID = l.GetValue()
						break
					}
				}
				if proxyID == "" {
					continue
				}

				if _, ok := res[proxyID]; !ok {
					res[proxyID] = &ProxyMetrics{}
				}

				val := 0.0
				if m.GetCounter() != nil {
					val = m.GetCounter().GetValue()
				} else if m.GetGauge() != nil {
					val = m.GetGauge().GetValue()
				}

				switch name {
				case "mlb_frontend_active_connections":
					res[proxyID].ActiveCnx += val
				case "mlb_frontend_connections_processed":
					res[proxyID].ProcessedCnx += val
				case "mlb_frontend_bytes_in":
					res[proxyID].BytesIn += val
				case "mlb_frontend_bytes_out":
					res[proxyID].BytesOut += val
				case "mlb_frontend_requests_total":
					res[proxyID].Requests += val
				case "mlb_connection_errors":
					res[proxyID].Errors += val
				}
			}
		}

		if err := json.NewEncoder(w).Encode(res); err != nil {
			log.Warn().Err(err).Msg("Failed to write /proxy_metrics response")
		}
	})

	// Dashboard
	fileServer := http.FileServer(http.FS(FS))
	mux.Handle("/dashboard/", http.StripPrefix("/dashboard/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		fileServer.ServeHTTP(w, r)
	})))
	mux.HandleFunc("/dashboard", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/dashboard/", http.StatusMovedPermanently)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/dashboard/", http.StatusMovedPermanently)
			return
		}
		http.NotFound(w, r)
	})
}
