package analytics

import (
	"math"
	"sync"
)

// Metric — одно событие метрики.
type Metric struct {
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

// Result — результат аналитики по событию.
type Result struct {
	Timestamp  int64   `json:"timestamp"`
	RPS        float64 `json:"rps"`
	RollingAvg float64 `json:"rolling_avg"`
	ZScore     float64 `json:"z_score"`
	IsAnomaly  bool    `json:"is_anomaly"`
	WindowSize int     `json:"window_size"`
}

const WindowSize = 50

type Engine struct {
	mu      sync.Mutex
	window  []float64
	sum     float64
	sumSq   float64
	events  chan Metric
	results chan Result
	stop    chan struct{}
}

func NewEngine() *Engine {
	e := &Engine{
		window:  make([]float64, 0, WindowSize),
		events:  make(chan Metric, 10000),
		results: make(chan Result, 10000),
		stop:    make(chan struct{}),
	}
	go e.run()
	return e
}

func (e *Engine) Submit(m Metric) {
	select {
	case e.events <- m:
	default: // не блокируем хендлер при перегрузке
	}
}

func (e *Engine) Results() <-chan Result { return e.results }
func (e *Engine) Stop()                  { close(e.stop) }

func (e *Engine) run() {
	for {
		select {
		case m := <-e.events:
			e.process(m)
		case <-e.stop:
			return
		}
	}
}

func (e *Engine) process(m Metric) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.window) == WindowSize {
		old := e.window[0]
		e.window = e.window[1:]
		e.sum -= old
		e.sumSq -= old * old
	}
	e.window = append(e.window, m.RPS)
	e.sum += m.RPS
	e.sumSq += m.RPS * m.RPS

	n := float64(len(e.window))
	mean := e.sum / n
	variance := e.sumSq/n - mean*mean
	if variance < 0 {
		variance = 0
	}
	stddev := math.Sqrt(variance)

	z := 0.0
	if stddev > 0 {
		z = (m.RPS - mean) / stddev
	}

	res := Result{
		Timestamp:  m.Timestamp,
		RPS:        m.RPS,
		RollingAvg: mean,
		ZScore:     z,
		IsAnomaly:  math.Abs(z) > 2.0,
		WindowSize: len(e.window),
	}

	select {
	case e.results <- res:
	default:
	}
}
