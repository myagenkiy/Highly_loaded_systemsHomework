package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	RequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "app_requests_total",
		Help: "Total number of requests by endpoint",
	}, []string{"endpoint", "status"})

	RequestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "app_request_duration_seconds",
		Help:    "Request latency",
		Buckets: prometheus.DefBuckets,
	}, []string{"endpoint"})

	CurrentRPS = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "app_current_rps",
		Help: "Current RPS (rolling avg)",
	})

	AnomaliesTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "app_anomalies_total",
		Help: "Total anomalies detected",
	})

	AnomalyRate = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "app_anomaly_rate",
		Help: "Rolling anomaly rate",
	})
)

func Register() {
	prometheus.MustRegister(RequestsTotal, RequestDuration, CurrentRPS, AnomaliesTotal, AnomalyRate)
}
