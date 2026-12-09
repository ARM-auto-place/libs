package worker

import (
	"context"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
)

type SleepManager struct {
	mu       sync.Mutex
	workers  map[string]Sleepable
	last     map[string]bool
	src      WorkerSwitchesSource
	interval time.Duration

	running bool
	cancel  context.CancelFunc
}

func NewSleepManager(src WorkerSwitchesSource, pollInterval time.Duration) *SleepManager {
	return &SleepManager{
		workers:  map[string]Sleepable{},
		last:     map[string]bool{},
		src:      src,
		interval: pollInterval,
	}
}

func (m *SleepManager) Add(s Sleepable) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.workers[s.Name()] = s
	m.last[s.Name()] = true // workers start awake
}

func (m *SleepManager) Remove(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.workers, name)
	delete(m.last, name)
}

func (m *SleepManager) Start(ctx context.Context) error {
	m.mu.Lock()
	if m.running {
		m.mu.Unlock()
		return nil
	}
	m.running = true
	runCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.mu.Unlock()
	go m.run(runCtx)
	return nil
}

func (m *SleepManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.running {
		return
	}
	m.running = false
	m.cancel()
}

func (m *SleepManager) run(ctx context.Context) {
	m.poll(ctx) // apply current switches immediately on start
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.poll(ctx)
		case <-ctx.Done():
			return
		}
	}
}

func (m *SleepManager) poll(ctx context.Context) {
	switches, err := m.src.GetWorkerSwitches(ctx)
	if err != nil {
		log.Error().Err(err).Msg("could not get worker switches")
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for name, w := range m.workers {
		want, ok := switches[name]
		if !ok {
			continue // absent flag: leave worker as-is
		}
		if m.last[name] == want {
			continue // no change
		}
		m.last[name] = want
		if want {
			w.WakeUp()
		} else {
			w.Sleep()
		}
	}
}
