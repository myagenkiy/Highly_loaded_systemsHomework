package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"simple-service/internal/analytics"
	"simple-service/internal/cache"
	"simple-service/internal/metrics"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	reqCount   int64
	anomalyCnt int64
	redisAddr  = envOr("REDIS_ADDR", "redis:6379")
)

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	metrics.Register()

	engine := analytics.NewEngine()
	defer engine.Stop()

	c := cache.New(redisAddr)

	// фоновая агрегация: раз в секунду обновляем gauge RPS
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		prev := int64(0)
		for range ticker.C {
			cur := atomic.LoadInt64(&reqCount)
			metrics.CurrentRPS.Set(float64(cur - prev))
			prev = cur
		}
	}()

	// слушаем результаты аналитики → счётчик аномалий
	go func() {
		for res := range engine.Results() {
			if res.IsAnomaly {
				atomic.AddInt64(&anomalyCnt, 1)
				metrics.AnomaliesTotal.Inc()
				c.IncrAnomaly(context.Background())
			}
		}
	}()

	mux := http.NewServeMux()

	// POST /ingest — приём метрик
	mux.HandleFunc("/ingest", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		defer func() {
			metrics.RequestDuration.WithLabelValues("/ingest").Observe(time.Since(start).Seconds())
			metrics.RequestsTotal.WithLabelValues("/ingest", "ok").Inc()
		}()

		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}

		var m analytics.Metric
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if m.Timestamp == 0 {
			m.Timestamp = time.Now().UnixMilli()
		}

		atomic.AddInt64(&reqCount, 1)
		engine.Submit(m)
		// Redis — best effort, не блокируем горячий путь
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = c.PushMetric(ctx, m)
		}()

		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte(`{"status":"accepted"}`))
	})

	// GET /analyze — сводка по последним метрикам
	mux.HandleFunc("/analyze", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
		defer cancel()
		items, _ := c.Recent(ctx, 20)
		resp := map[string]any{
			"anomalies_total": atomic.LoadInt64(&anomalyCnt),
			"requests_total":  atomic.LoadInt64(&reqCount),
			"recent_count":    len(items),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})

	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})

	srv := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
	}
	log.Println("listening on :8080")
	log.Fatal(srv.ListenAndServe())
}
