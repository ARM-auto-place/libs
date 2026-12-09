package worker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeSwitchSource struct {
	mu       sync.Mutex
	switches map[string]bool
}

func newFakeSwitchSource() *fakeSwitchSource {
	return &fakeSwitchSource{switches: map[string]bool{}}
}

func (f *fakeSwitchSource) GetWorkerSwitches(ctx context.Context) (map[string]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]bool, len(f.switches))
	for k, v := range f.switches {
		out[k] = v
	}
	return out, nil
}

func (f *fakeSwitchSource) set(name string, v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.switches[name] = v
}

func (f *fakeSwitchSource) remove(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.switches, name)
}

type fakeSleepable struct {
	name      string
	awake     atomic.Bool
	sleepCnt  atomic.Int64
	wakeUpCnt atomic.Int64
}

func newFakeSleepable(name string) *fakeSleepable {
	f := &fakeSleepable{name: name}
	f.awake.Store(true)
	return f
}

func (f *fakeSleepable) Name() string { return f.name }
func (f *fakeSleepable) WakeUp()      { f.wakeUpCnt.Add(1); f.awake.Store(true) }
func (f *fakeSleepable) Sleep()       { f.sleepCnt.Add(1); f.awake.Store(false) }

func TestSleepManager_AppliesOnTransitionOnly(t *testing.T) {
	src := newFakeSwitchSource()
	m := NewSleepManager(src, 5*time.Millisecond)
	w1 := newFakeSleepable("w1")
	m.Add(w1)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, m.Start(ctx))
	defer func() { cancel(); m.Stop() }()

	src.set("w1", false)
	require.Eventually(t, func() bool { return !w1.awake.Load() }, time.Second, 5*time.Millisecond)
	require.EqualValues(t, 1, w1.sleepCnt.Load())

	// unchanged value -> no extra call
	time.Sleep(30 * time.Millisecond)
	require.EqualValues(t, 1, w1.sleepCnt.Load())

	src.set("w1", true)
	require.Eventually(t, func() bool { return w1.awake.Load() }, time.Second, 5*time.Millisecond)
	require.EqualValues(t, 1, w1.wakeUpCnt.Load())
	require.EqualValues(t, 1, w1.sleepCnt.Load())
}

func TestSleepManager_FlagDisappears(t *testing.T) {
	src := newFakeSwitchSource()
	m := NewSleepManager(src, 5*time.Millisecond)
	w1 := newFakeSleepable("w1")
	m.Add(w1)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, m.Start(ctx))
	defer func() { cancel(); m.Stop() }()

	// Sleep the worker, then the flag disappears from the snapshot while the
	// worker stays registered: it must keep sleeping (not auto-wake).
	src.set("w1", false)
	require.Eventually(t, func() bool { return !w1.awake.Load() }, time.Second, 5*time.Millisecond)
	require.EqualValues(t, 1, w1.sleepCnt.Load())

	src.remove("w1")
	time.Sleep(30 * time.Millisecond)
	require.False(t, w1.awake.Load())
	require.EqualValues(t, 1, w1.sleepCnt.Load())
}

func TestSleepManager_AppliesOnStart(t *testing.T) {
	src := newFakeSwitchSource()
	src.set("w1", false)
	// Huge interval: without an immediate initial poll, the worker would stay
	// awake for the whole test.
	m := NewSleepManager(src, time.Hour)
	w1 := newFakeSleepable("w1")
	m.Add(w1)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, m.Start(ctx))
	defer func() { cancel(); m.Stop() }()

	require.Eventually(t, func() bool { return !w1.awake.Load() }, time.Second, 5*time.Millisecond)
	require.EqualValues(t, 1, w1.sleepCnt.Load())
}

func TestSleepManager_Remove(t *testing.T) {
	src := newFakeSwitchSource()
	m := NewSleepManager(src, 5*time.Millisecond)
	w2 := newFakeSleepable("w2")
	m.Add(w2)
	m.Remove("w2")

	ctx, cancel := context.WithCancel(context.Background())
	m.Start(ctx)
	defer func() { cancel(); m.Stop() }()

	src.set("w2", false)
	time.Sleep(30 * time.Millisecond)
	require.True(t, w2.awake.Load())
	require.EqualValues(t, 0, w2.sleepCnt.Load())
}

type errSwitchSource struct{}

func (errSwitchSource) GetWorkerSwitches(ctx context.Context) (map[string]bool, error) {
	return nil, errors.New("boom")
}

func TestSleepManager_ErrorKeepsState(t *testing.T) {
	// Exercise the poll loop with an always-erroring source; assert no panic
	// and no state change on error.
	m := NewSleepManager(errSwitchSource{}, 5*time.Millisecond)
	w1 := newFakeSleepable("w1")
	m.Add(w1)
	ctx, cancel := context.WithCancel(context.Background())
	m.Start(ctx)
	defer func() { cancel(); m.Stop() }()
	time.Sleep(30 * time.Millisecond)
	require.True(t, w1.awake.Load())
}
