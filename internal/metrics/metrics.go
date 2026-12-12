package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

// RateCounter tracks events/second with a sliding window.
// All methods are safe for concurrent use.
type RateCounter struct {
	count uint64 // atomic, written by Inc/Add, read by Rate/Total
	desc  string

	mu        sync.Mutex // protects lastCount, lastTime, rate
	lastCount uint64
	lastTime  time.Time
	rate      float64
}

func NewRateCounter(desc string) *RateCounter {
	return &RateCounter{desc: desc, lastTime: time.Now()}
}

func (r *RateCounter) Inc() {
	atomic.AddUint64(&r.count, 1)
}

func (r *RateCounter) Add(n uint64) {
	atomic.AddUint64(&r.count, n)
}

func (r *RateCounter) Total() uint64 {
	return atomic.LoadUint64(&r.count)
}

// Rate calculates and returns the current rate (events/second).
// Call this periodically; it updates the rate based on time since last call.
func (r *RateCounter) Rate() float64 {
	now := time.Now()
	current := atomic.LoadUint64(&r.count)

	r.mu.Lock()
	defer r.mu.Unlock()

	elapsed := now.Sub(r.lastTime).Seconds()
	if elapsed >= 1.0 {
		r.rate = float64(current-r.lastCount) / elapsed
		r.lastCount = current
		r.lastTime = now
	}
	return r.rate
}

func (r *RateCounter) Desc() string {
	return r.desc
}
