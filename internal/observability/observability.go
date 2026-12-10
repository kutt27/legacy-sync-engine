package observability

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	ChangesEmitted = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sync_changes_emitted_total",
		Help: "Changes produced for the sync pipeline.",
	}, []string{"service", "direction"})

	ChangesApplied = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sync_changes_applied_total",
		Help: "Changes successfully applied to a target store.",
	}, []string{"service", "direction"})

	ConflictsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sync_conflict_total",
		Help: "Conflicts detected by the merge engine.",
	}, []string{"service", "entity_type"})

	DedupeSuppressed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sync_dedupe_suppressed_total",
		Help: "Changes dropped by a loop-prevention or idempotency filter.",
	}, []string{"service", "reason"})

	StreamReconnects = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sync_stream_reconnects_total",
		Help: "Number of agent stream reconnections.",
	}, []string{"service", "agent_id"})

	E2ELatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sync_e2e_latency_seconds",
		Help:    "Source change to visible-and-acked latency.",
		Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2, 5},
	}, []string{"direction"})

	PollerLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sync_poller_lag_seconds",
		Help: "Age of the newest change not yet emitted by the poller.",
	}, []string{"table"})

	HopCount = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sync_hop_count",
		Help:    "Distribution of change hop counts; anything above 1 indicates possible echo.",
		Buckets: []float64{0, 1, 2, 3, 4},
	}, []string{"direction"})
)

func NewServer(addr, service, version string, register ...func(*http.ServeMux)) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status":  "ok",
			"service": service,
			"version": version,
		})
	})
	mux.Handle("/metrics", promhttp.Handler())
	for _, fn := range register {
		fn(mux)
	}
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
}
