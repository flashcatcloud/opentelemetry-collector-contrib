// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package spool

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

type testRequest struct {
	raw    []byte
	assocs []Assoc
	spans  int
}

func newTestRequest(t *testing.T, r *rand.Rand, next *uint64, traces ...pcommon.TraceID) testRequest {
	td, assocs := makeRequest(r, traces, next)
	var u ptrace.ProtoMarshaler
	raw, err := u.MarshalTraces(td)
	require.NoError(t, err)
	return testRequest{raw: raw, assocs: assocs, spans: td.SpanCount()}
}

func (q testRequest) register(ctx context.Context, s *Spool, payload any) (*Record, error) {
	return s.Register(ctx, q.raw, q.assocs, time.Now(), payload)
}

func TestRegisterChecksDeadlineWhenWriting(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	r := rand.New(rand.NewPCG(1, 1))
	var next uint64
	req := newTestRequest(t, r, &next, pcommon.TraceID{1})

	// The request expires while it waits for the lock.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	s.mu.Lock()
	errc := make(chan error, 1)
	go func() {
		_, regErr := req.register(ctx, s, nil)
		errc <- regErr
	}()
	<-ctx.Done()
	s.mu.Unlock()
	require.ErrorIs(t, <-errc, context.DeadlineExceeded)

	short, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	s.mu.Lock()
	s.cfg.MinDeadlineRemaining = time.Second
	s.mu.Unlock()
	_, err = req.register(short, s, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	st := s.Stats()
	require.EqualValues(t, 2, st.RejectedExpired)
	require.Zero(t, st.Registered)
	require.Zero(t, s.active.size)

	_, err = req.register(t.Context(), s, nil)
	require.NoError(t, err)
	require.NoError(t, s.Stop())

	s, got, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	require.Len(t, got.Refeed, 1)
	require.NoError(t, s.Stop())
}

func TestRegisterWaitsForRoom(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.MaxUnprocessed = 2
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	r := rand.New(rand.NewPCG(2, 2))
	var next uint64
	req := newTestRequest(t, r, &next, pcommon.TraceID{1})

	// A record without associations is not queued and takes no room.
	_, err = s.Register(t.Context(), req.raw, nil, time.Now(), nil)
	require.NoError(t, err)
	first, err := req.register(t.Context(), s, nil)
	require.NoError(t, err)
	_, err = req.register(t.Context(), s, nil)
	require.NoError(t, err)

	// A request that gives up waiting is not written.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = req.register(ctx, s, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 3, s.Stats().Registered)
	require.EqualValues(t, 1, s.Stats().RejectedExpired)

	// One waits until the processor begins a record.
	registered := make(chan error, 1)
	go func() {
		_, regErr := req.register(t.Context(), s, nil)
		registered <- regErr
	}()
	select {
	case regErr := <-registered:
		require.FailNow(t, "registered while the queue was full", "%v", regErr)
	case <-time.After(50 * time.Millisecond):
	}
	s.Begin(first)
	require.NoError(t, <-registered)
	require.Equal(t, 2, s.Stats().UnprocessedRecords)

	// Stopping releases those waiting.
	go func() {
		_, regErr := req.register(t.Context(), s, nil)
		registered <- regErr
	}()
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, s.Stop())
	require.ErrorIs(t, <-registered, ErrStopped)

	s, got, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	require.Len(t, got.Refeed, 3)
	require.NoError(t, s.Stop())
}

// holdFirstWrite makes the first write into a segment wait until release is
// closed, and closes the returned channel once it waits.
func holdFirstWrite(s *Spool, release <-chan struct{}) <-chan struct{} {
	entered := make(chan struct{})
	var held atomic.Bool
	s.writeAt = func(seg *segment, buf []byte, off int64) (int, error) {
		if held.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		return writeSegment(seg, buf, off)
	}
	return entered
}

func TestRegisterWritesOutsideTheLock(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.SyncOnRotate = true
	r := rand.New(rand.NewPCG(5, 5))
	var next uint64
	a := newTestRequest(t, r, &next, pcommon.TraceID{1})
	b := newTestRequest(t, r, &next, pcommon.TraceID{2})
	// Each request starts a new segment.
	cfg.SegmentBytes = int64(len(a.raw))
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	release := make(chan struct{})
	entered := holdFirstWrite(s, release)
	first := s.active

	registered := make(chan error, 1)
	go func() {
		_, regErr := a.register(t.Context(), s, nil)
		registered <- regErr
	}()
	<-entered

	// Another request is registered while the first is being written, and
	// seals the segment the first is writing into.
	rb, err := b.register(t.Context(), s, nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, rb.Seq())
	require.NotSame(t, first, rb.seg)
	s.mu.Lock()
	require.True(t, first.needSync, "a sealed segment is synced once its writes are done")
	require.False(t, first.syncing)
	require.Same(t, first, s.segs[first.id])
	s.mu.Unlock()

	close(release)
	require.NoError(t, <-registered)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return !first.needSync && !first.syncing
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, s.Stop())

	s, got, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	require.Len(t, got.Refeed, 2)
	for i, want := range []testRequest{b, a} {
		rec := got.Refeed[i].Record
		require.EqualValues(t, i+1, rec.Seq())
		td, err := s.ReadRecovered(rec)
		require.NoError(t, err)
		require.Equal(t, want.spans, td.SpanCount())
	}
	require.NoError(t, s.Stop())
}

func TestStopWaitsForWrites(t *testing.T) {
	cfg := testConfig(t.TempDir())
	r := rand.New(rand.NewPCG(6, 6))
	var next uint64
	req := newTestRequest(t, r, &next, pcommon.TraceID{1})
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	release := make(chan struct{})
	entered := holdFirstWrite(s, release)

	registered := make(chan error, 1)
	go func() {
		_, regErr := req.register(t.Context(), s, nil)
		registered <- regErr
	}()
	<-entered
	stopped := make(chan error, 1)
	go func() { stopped <- s.Stop() }()
	select {
	case stopErr := <-stopped:
		require.FailNow(t, "stopped while a request was being written", "%v", stopErr)
	case <-time.After(50 * time.Millisecond):
	}

	// The request is refused, as it was not registered before stopping.
	close(release)
	require.ErrorIs(t, <-registered, ErrStopped)
	require.NoError(t, <-stopped)

	s, got, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	require.Empty(t, got.Refeed)
	require.NoError(t, s.Stop())
}

func TestRegisterChecksFreeDisk(t *testing.T) {
	if !slices.Contains([]string{"darwin", "freebsd", "linux"}, runtime.GOOS) {
		t.Skip("free disk space is not checked")
	}
	cfg := testConfig(t.TempDir())
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	r := rand.New(rand.NewPCG(2, 2))
	var next uint64
	req := newTestRequest(t, r, &next, pcommon.TraceID{1})
	setFreeDisk := func(freeDisk int64) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.cfg.MinFreeDisk = freeDisk
		s.freeDiskChecked = time.Time{}
	}

	setFreeDisk(math.MaxInt64)
	_, err = req.register(t.Context(), s, nil)
	require.ErrorIs(t, err, ErrBackpressure)
	setFreeDisk(1)
	_, err = req.register(t.Context(), s, nil)
	require.NoError(t, err)
	st := s.Stats()
	require.EqualValues(t, 1, st.Registered)
	require.EqualValues(t, 1, st.RejectedBackpressure)
	require.NoError(t, s.Stop())
}

func TestUnprocessedQueue(t *testing.T) {
	cfg := testConfig(t.TempDir())
	r := rand.New(rand.NewPCG(3, 3))
	var next uint64
	a := newTestRequest(t, r, &next, pcommon.TraceID{1})
	b := newTestRequest(t, r, &next, pcommon.TraceID{2})
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)

	ra, err := a.register(t.Context(), s, "a")
	require.NoError(t, err)
	rb, err := b.register(t.Context(), s, "b")
	require.NoError(t, err)
	_, err = s.Register(t.Context(), a.raw, nil, time.Now(), "empty")
	require.NoError(t, err)
	require.Len(t, s.Wake(), 1)

	got, payload, ok := s.Next()
	require.True(t, ok)
	require.Same(t, ra, got)
	require.Equal(t, "a", payload)
	got, _, _ = s.Next()
	require.Same(t, ra, got, "a record stays queued until it is begun")
	<-s.Wake()
	s.Begin(ra)
	require.Len(t, s.Wake(), 1)

	got, payload, ok = s.Next()
	require.True(t, ok)
	require.Same(t, rb, got)
	require.Equal(t, "b", payload)
	s.Begin(rb)

	_, _, ok = s.Next()
	require.False(t, ok, "a record without associations is not queued")
	require.Zero(t, s.Stats().UnprocessedRecords)
	require.NoError(t, s.Stop())
}

func TestCheckpointKeepsFramesWrittenMeanwhile(t *testing.T) {
	for seed := range uint64(10) {
		r := rand.New(rand.NewPCG(seed, 11))
		dir := t.TempDir()
		cfg := testConfig(dir)
		sink := &spanSink{spans: map[pcommon.SpanID]int{}}
		s, _, err := Open(cfg, zap.NewNop(), sink)
		require.NoError(t, err)
		written := make(chan struct{})
		release := make(chan struct{})
		var hold sync.Once
		s.snapshotWritten = func(*logWriter) {
			hold.Do(func() {
				written <- struct{}{}
				<-release
			})
		}
		m := &modelSampler{s: s, pending: instances{}, decided: map[pcommon.TraceID]bool{}}
		traces := make([]pcommon.TraceID, 10)
		for i := range traces {
			traces[i][0] = byte(i)
		}
		var next uint64
		step := func() {
			req := newTestRequest(t, r, &next, traces...)
			rec, regErr := req.register(t.Context(), s, nil)
			require.NoError(t, regErr)
			m.process(rec, allAssocs(rec))
			if r.IntN(3) == 0 {
				m.tick(r)
			}
		}
		for s.Stats().Checkpoints < 2 {
			step()
			select {
			case <-written:
				// The log keeps changing while the snapshot waits.
				for range 30 {
					step()
				}
				close(release)
				require.Eventually(t, func() bool { return s.Stats().Checkpoints >= 2 }, 5*time.Second, time.Millisecond)
			default:
			}
		}

		s.Flush()
		wantStates, wantMemo := snapshot(s)
		crash(s)
		s, _, err = Open(cfg, zap.NewNop(), sink)
		require.NoError(t, err)
		gotStates, gotMemo := snapshot(s)
		require.Equal(t, wantStates, gotStates, "seed %d", seed)
		require.Equal(t, wantMemo, gotMemo, "seed %d", seed)
		require.NoError(t, s.Stop())
	}
}

func TestLargeSnapshotIsNotRewrittenOnEveryRequest(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.CheckpointBytes = 1 << 10
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	r := rand.New(rand.NewPCG(4, 4))
	var next uint64
	// Undecided records keep the live state above checkpoint_size.
	for i := range 300 {
		req := newTestRequest(t, r, &next, pcommon.TraceID{byte(i), 1})
		_, err := req.register(t.Context(), s, nil)
		require.NoError(t, err)
	}
	s.background.Wait()
	// On slower disks, an in-flight background checkpoint can span the rest
	// of the loop; trigger one more Flush so the accumulated tail compacts.
	s.Flush()
	s.background.Wait()
	s.mu.Lock()
	snapshot, size := s.lastSnapshot, s.log.size
	s.mu.Unlock()
	require.Greater(t, snapshot, 8*cfg.CheckpointBytes)
	require.Less(t, s.Stats().Checkpoints, uint64(10), "the threshold grows with the snapshot")
	require.LessOrEqual(t, size, 2*snapshot)
	require.NoError(t, s.Stop())
}

// afterRotationContext cancels at the first context check on the new segment.
// Register holds the spool lock throughout this probe.
type afterRotationContext struct {
	context.Context
	cancelled func() bool
}

func (c afterRotationContext) Err() error {
	if c.cancelled() {
		return context.DeadlineExceeded
	}
	return c.Context.Err()
}

func TestAdmissionBeforeAndAfterRotation(t *testing.T) {
	cfg := faultConfig(t.TempDir(), 1)
	cfg.SyncOnRotate = true
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	first := registerFaultRecord(t, s, 1)
	path := segmentPath(cfg.Directory, first.seg.id+1)
	require.NoError(t, os.Mkdir(path, 0o700))
	s.cfg.MinFreeDisk = math.MaxInt64
	_, err = s.Register(t.Context(), []byte{2}, nil, time.Now(), nil)
	require.ErrorIs(t, err, ErrBackpressure)
	require.Same(t, first.seg, s.active)
	require.False(t, first.seg.needSync)
	require.EqualValues(t, 1, s.Stats().RejectedBackpressure)
	require.NoError(t, os.Remove(path))
	s.cfg.MinFreeDisk = 0

	ctx := afterRotationContext{Context: t.Context(), cancelled: func() bool { return first.seg != s.active }}
	_, err = s.Register(ctx, []byte{2}, nil, time.Now(), nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	empty := s.active
	require.EqualValues(t, 0, empty.size)
	require.EqualValues(t, 1, s.Stats().Registered)
	require.EqualValues(t, 1, s.Stats().RejectedExpired)
	next := registerFaultRecord(t, s, 3)
	require.Same(t, empty, next.seg)
	require.Zero(t, next.off)
	require.Equal(t, first.seq+1, next.seq)
}

func TestMinFreeDiskStatfsErrorFailsClosed(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.MinFreeDisk = 1024
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })

	s.mu.Lock()
	s.freeDiskChecked = time.Time{}
	s.freeDiskFn = func(string) (int64, error) {
		return 0, errors.New("statfs failed")
	}
	s.mu.Unlock()

	_, err = s.Register(t.Context(), []byte("payload"), nil, time.Now(), nil)
	require.ErrorIs(t, err, ErrBackpressure)
	require.EqualValues(t, 1, s.Stats().RejectedBackpressure)
}
