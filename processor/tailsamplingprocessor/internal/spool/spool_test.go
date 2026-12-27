// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package spool

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type spanSink struct {
	mu    sync.Mutex
	spans map[pcommon.SpanID]int
}

func (*spanSink) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (s *spanSink) ConsumeTraces(_ context.Context, td ptrace.Traces) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, span := range ss.Spans().All() {
				s.spans[span.SpanID()]++
			}
		}
	}
	return nil
}

// keepTrace is the model sampler's decision.
func keepTrace(id pcommon.TraceID) bool { return id[0]%2 == 0 }

// instances holds the pending instance of each trace, as the processor does.
type instances map[pcommon.TraceID]*Pending

func (in instances) of(id pcommon.TraceID) *Pending {
	p, ok := in[id]
	if !ok {
		p = &Pending{}
		in[id] = p
	}
	return p
}

type modelSampler struct {
	s       *Spool
	pending instances
	decided map[pcommon.TraceID]bool
}

func allAssocs(r *Record) []int {
	idxs := make([]int, len(r.assocs))
	for i := range idxs {
		idxs[i] = i
	}
	return idxs
}

func (m *modelSampler) process(r *Record, idxs []int) {
	m.s.Begin(r)
	for _, i := range idxs {
		id := r.assocs[i].ID
		if keep, ok := m.decided[id]; ok {
			m.s.Inherit(r, i, keep)
			continue
		}
		m.s.Attach(m.pending.of(id), r, i)
	}
	m.s.End(r)
}

func (m *modelSampler) tick(r *rand.Rand) {
	for id, p := range m.pending {
		if r.IntN(3) == 0 {
			m.s.Decide(p, id, keepTrace(id))
			m.decided[id] = keepTrace(id)
			delete(m.pending, id)
		}
	}
	m.s.Flush()
}

func testConfig(dir string) Config {
	return Config{
		Directory:          dir,
		SegmentBytes:       4 << 10,
		CheckpointBytes:    8 << 10,
		MaxInflightRecords: 2,
		MaxInflightBytes:   1 << 20,
		KeepMemo:           1 << 20,
		DropMemo:           1 << 20,
	}
}

// crash abandons the spool as a killed process would: buffered log frames
// are lost and nothing is flushed.
func crash(s *Spool) {
	s.mu.Lock()
	s.stopping = true
	s.readyCond.Broadcast()
	s.mu.Unlock()
	s.workers.Wait()
	s.background.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log.f.Close()
	for _, seg := range s.segs {
		if seg.f != nil {
			seg.f.Close()
		}
	}
	s.lock.Close()
}

func makeRequest(r *rand.Rand, traces []pcommon.TraceID, nextSpan *uint64) (ptrace.Traces, []Assoc) {
	td := ptrace.NewTraces()
	var assocs []Assoc
	for ri := range 1 + r.IntN(3) {
		seen := map[pcommon.TraceID]bool{}
		ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
		for range 1 + r.IntN(4) {
			id := traces[r.IntN(len(traces))]
			span := ss.Spans().AppendEmpty()
			span.SetTraceID(id)
			*nextSpan++
			var sid pcommon.SpanID
			for i := range 8 {
				sid[i] = byte(*nextSpan >> (8 * i))
			}
			span.SetSpanID(sid)
			if !seen[id] {
				seen[id] = true
				assocs = append(assocs, Assoc{ID: id, Resource: uint32(ri)})
			}
		}
	}
	return td, assocs
}

func TestSpoolCrashRecoveryDeliversKeptSpans(t *testing.T) {
	for seed := range uint64(20) {
		r := rand.New(rand.NewPCG(seed, 99))
		dir := t.TempDir()
		sink := &spanSink{spans: map[pcommon.SpanID]int{}}
		expect := map[pcommon.SpanID]bool{}

		open := func() (*Spool, *modelSampler) {
			s, rec, err := Open(testConfig(dir), zap.NewNop(), sink)
			require.NoError(t, err)
			m := &modelSampler{s: s, pending: instances{}, decided: map[pcommon.TraceID]bool{}}
			for _, e := range rec.Memo {
				m.decided[e.ID] = e.Keep
			}
			s.Start()
			for _, rr := range rec.Refeed {
				m.process(rr.Record, rr.Assocs)
			}
			return s, m
		}

		s, m := open()
		traces := make([]pcommon.TraceID, 40)
		for i := range traces {
			traces[i][0] = byte(i)
			traces[i][1] = byte(seed)
		}
		var nextSpan uint64
		var m2 sync.Mutex
		for step := range 400 {
			td, ids := makeRequest(r, traces, &nextSpan)
			var u ptrace.ProtoMarshaler
			raw, err := u.MarshalTraces(td)
			require.NoError(t, err)
			rec, err := s.Register(t.Context(), raw, ids, time.Now(), nil)
			require.NoError(t, err)
			for _, rs := range td.ResourceSpans().All() {
				for _, span := range rs.ScopeSpans().At(0).Spans().All() {
					m2.Lock()
					expect[span.SpanID()] = keepTrace(span.TraceID())
					m2.Unlock()
				}
			}
			m.process(rec, allAssocs(rec))
			if r.IntN(4) == 0 {
				m.tick(r)
			}
			if step%97 == 96 {
				crash(s)
				s, m = open()
			}
		}
		for id, p := range m.pending {
			s.Decide(p, id, keepTrace(id))
		}
		require.Eventually(t, func() bool { return s.Stats().LiveRecords == 0 }, 10*time.Second, 5*time.Millisecond)
		require.NoError(t, s.Stop())

		sink.mu.Lock()
		for sid, keep := range expect {
			if keep {
				require.GreaterOrEqual(t, sink.spans[sid], 1, "seed %d: kept span %v lost", seed, sid)
			} else {
				require.Zero(t, sink.spans[sid], "seed %d: dropped span %v delivered", seed, sid)
			}
		}
		sink.mu.Unlock()
	}
}

// snapshot returns the settlement of every live association, with pending
// and unsettled reported as unsettled, and the memo without IDs that have a
// pending instance.
func snapshot(s *Spool) (map[uint64][]assocState, []memoEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	states := map[uint64][]assocState{}
	open := map[pcommon.TraceID]bool{}
	for seq, r := range s.records {
		var st []assocState
		if r.state == nil && r.open == 0 {
			st = make([]assocState, len(r.assocs))
			for i := range st {
				st[i] = kept
			}
		} else {
			st = make([]assocState, len(r.state))
			for i, a := range r.state {
				st[i] = a
				if a == pending || a == unsettled {
					st[i] = unsettled
					open[r.assocs[i].ID] = true
				}
			}
		}
		states[seq] = st
	}
	var memo []memoEntry
	for _, e := range s.memo.entries() {
		if !open[e.ID] {
			e.seq = 0
			memo = append(memo, e)
		}
	}
	return states, memo
}

func TestReplayMatchesRuntimeState(t *testing.T) {
	for seed := range uint64(30) {
		r := rand.New(rand.NewPCG(seed, 7))
		dir := t.TempDir()
		cfg := testConfig(dir)
		cfg.KeepMemo, cfg.DropMemo = 8, 5
		sink := &spanSink{spans: map[pcommon.SpanID]int{}}
		s, _, err := Open(cfg, zap.NewNop(), sink)
		require.NoError(t, err)
		m := &modelSampler{s: s, pending: instances{}, decided: map[pcommon.TraceID]bool{}}

		// process handles a record like the processor does, with capacity
		// evictions and size-limit drops in the middle of the record.
		process := func(rec *Record, idxs []int) {
			s.Begin(rec)
			for _, i := range idxs {
				id := rec.assocs[i].ID
				if r.IntN(8) == 0 && len(m.pending) > 0 {
					for victim, p := range m.pending {
						s.Evict(p, victim)
						delete(m.pending, victim)
						break
					}
				}
				if keep, ok := m.decided[id]; ok {
					s.Inherit(rec, i, keep)
					continue
				}
				s.Attach(m.pending.of(id), rec, i)
				if r.IntN(10) == 0 {
					s.Decide(m.pending[id], id, false)
					m.decided[id] = false
					delete(m.pending, id)
				}
			}
			s.End(rec)
		}

		traces := make([]pcommon.TraceID, 12)
		for i := range traces {
			traces[i][0] = byte(i)
		}
		var next uint64
		for step := range 300 {
			td, ids := makeRequest(r, traces, &next)
			var u ptrace.ProtoMarshaler
			raw, err := u.MarshalTraces(td)
			require.NoError(t, err)
			rec, err := s.Register(t.Context(), raw, ids, time.Now(), nil)
			require.NoError(t, err)
			process(rec, allAssocs(rec))
			if r.IntN(3) == 0 {
				m.tick(r)
			}
			if r.IntN(5) == 0 {
				// Forget decisions like an LRU eviction would.
				for id := range m.decided {
					if r.IntN(3) == 0 {
						delete(m.decided, id)
					}
				}
			}
			if step%41 == 40 {
				s.Flush()
				wantStates, wantMemo := snapshot(s)
				crash(s)
				var got *Recovered
				s, got, err = Open(cfg, zap.NewNop(), sink)
				require.NoError(t, err)
				gotStates, gotMemo := snapshot(s)
				require.Equal(t, wantStates, gotStates, "seed %d step %d", seed, step)
				require.Equal(t, wantMemo, gotMemo, "seed %d step %d", seed, step)

				m = &modelSampler{s: s, pending: instances{}, decided: map[pcommon.TraceID]bool{}}
				for _, e := range got.Memo {
					m.decided[e.ID] = e.Keep
				}
				for _, rr := range got.Refeed {
					process(rr.Record, rr.Assocs)
				}
			}
		}
		require.NoError(t, s.Stop())
	}
}

func TestOpenLocksDirectory(t *testing.T) {
	dir := t.TempDir()
	sink := &spanSink{spans: map[pcommon.SpanID]int{}}
	s, _, err := Open(testConfig(dir), zap.NewNop(), sink)
	require.NoError(t, err)
	_, _, err = Open(testConfig(dir), zap.NewNop(), sink)
	require.ErrorContains(t, err, "in use")
	require.NoError(t, s.Stop())

	s, _, err = Open(testConfig(dir), zap.NewNop(), sink)
	require.NoError(t, err)
	crash(s)
	s, _, err = Open(testConfig(dir), zap.NewNop(), sink)
	require.NoError(t, err)
	require.NoError(t, s.Stop())
}

func TestSpoolRemovesSegmentsAfterCommit(t *testing.T) {
	for _, syncOnRotate := range []bool{false, true} {
		dir := t.TempDir()
		sink := &spanSink{spans: map[pcommon.SpanID]int{}}
		cfg := testConfig(dir)
		cfg.SyncOnRotate = syncOnRotate
		s, _, err := Open(cfg, zap.NewNop(), sink)
		require.NoError(t, err)
		s.Start()
		r := rand.New(rand.NewPCG(1, 2))
		traces := []pcommon.TraceID{{2}, {3}}
		var next uint64
		for range 200 {
			td, ids := makeRequest(r, traces, &next)
			var u ptrace.ProtoMarshaler
			raw, err := u.MarshalTraces(td)
			require.NoError(t, err)
			rec, err := s.Register(t.Context(), raw, ids, time.Now(), nil)
			require.NoError(t, err)
			s.Begin(rec)
			for i, a := range ids {
				s.Inherit(rec, i, keepTrace(a.ID))
			}
		}
		// Sealed segments are removed once their sync is done.
		require.Eventually(t, func() bool {
			st := s.Stats()
			return st.LiveRecords == 0 && st.LiveSegments == 1
		}, 5*time.Second, 5*time.Millisecond, "only the active segment remains")
		require.Positive(t, s.Stats().Checkpoints)
		require.NoError(t, s.Stop())
	}
}

func TestSpoolIgnoresTornTail(t *testing.T) {
	dir := t.TempDir()
	sink := &spanSink{spans: map[pcommon.SpanID]int{}}
	cfg := testConfig(dir)
	cfg.ActiveLimit = 2
	cfg.CheckpointBytes = 0
	s, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	r := rand.New(rand.NewPCG(3, 4))
	var next uint64
	td, ids := makeRequest(r, []pcommon.TraceID{{4}}, &next)
	var u ptrace.ProtoMarshaler
	raw, err := u.MarshalTraces(td)
	require.NoError(t, err)
	rec, err := s.Register(t.Context(), raw, ids, time.Now(), nil)
	require.NoError(t, err)
	s.Begin(rec)
	s.Attach(&Pending{}, rec, 0)
	s.Flush()
	crash(s)

	f, err := os.OpenFile(logPath(dir), os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.Write([]byte{40, 0, 0, 0, 1, 2})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	s, got, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	require.Len(t, got.Refeed, 1)
	require.Equal(t, rec.Seq(), got.Refeed[0].Record.Seq())
	require.Equal(t, 1, got.Refeed[0].ProcessedPrefix)
	// Open installed a checkpoint. A second crash before refeed must retain
	// the same boundary, including any untouched suffix of the request.
	crash(s)
	s, got, err = Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	require.Len(t, got.Refeed, 1)
	require.Equal(t, 1, got.Refeed[0].ProcessedPrefix)
	s.Start()
	require.Len(t, got.Refeed[0].Assocs, len(ids))
	var p Pending
	s.Begin(got.Refeed[0].Record)
	for _, i := range got.Refeed[0].Assocs {
		s.Attach(&p, got.Refeed[0].Record, i)
	}
	s.End(got.Refeed[0].Record)
	s.Decide(&p, pcommon.TraceID{4}, true)
	require.Eventually(t, func() bool { return s.Stats().LiveRecords == 0 }, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, s.Stop())
	require.Len(t, sink.spans, td.SpanCount())
}

func TestFrameRoundTrip(t *testing.T) {
	frames := []frame{
		{kind: frameHeader, seq: 7},
		{kind: frameRecord, seq: 9, seg: 3, off: 1 << 33, length: 77, arrival: -5, assocs: []Assoc{{ID: pcommon.TraceID{1}, Resource: 3}, {ID: pcommon.TraceID{1}}}},
		{kind: frameKeep, seq: 4, id: pcommon.TraceID{9}},
		{kind: frameDrop, seq: 4, id: pcommon.TraceID{9}},
		{kind: frameEvict, seq: 4, id: pcommon.TraceID{9}},
		{kind: frameLate, seq: 4, idx: 2, keep: true},
		{kind: frameCommit, seq: 11},
		{kind: frameWatermark, seq: 12},
		{kind: frameAttached, seq: 13, idx: 1},
		{kind: frameMemo, id: pcommon.TraceID{5}, keep: true},
	}
	for _, f := range frames {
		got, err := decodeVersion(f.encode(nil), walVersion)
		require.NoError(t, err)

		require.Equal(t, f, got)
	}
	_, err := decodeVersion([]byte{frameKeep, 1, 2}, walVersion)
	require.ErrorIs(t, err, errCorrupt)
}

func TestCheckpointTailPublishesWholeCacheReplacement(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.DropMemo = 2
	cfg.CheckpointBytes = 0
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	decide := func(name byte, victim *pcommon.TraceID) {
		r := registerFaultRecord(t, s, name)
		var p Pending
		s.Begin(r)
		s.Attach(&p, r, 0)
		s.End(r)
		s.DecideWithEviction(&p, r.assocs[0].ID, false, victim)
	}
	decide('A', nil)
	decide('B', nil)
	written, release := make(chan struct{}), make(chan struct{})
	s.snapshotWritten = func(*logWriter) { close(written); <-release }
	s.cfg.CheckpointBytes = 1
	s.Flush()
	<-written
	victim := pcommon.TraceID{'B'}
	decide('C', &victim)
	close(release)
	s.background.Wait()
	require.NoError(t, s.Stop())
	data, err := os.ReadFile(logPath(cfg.Directory))
	require.NoError(t, err)
	var offset, start, end int
	_, err = readLog(bytes.NewReader(data), func(f frame) error {
		size := 8 + len(f.encode(nil))
		if f.kind == frameDrop && f.id == (pcommon.TraceID{'C'}) {
			require.Equal(t, &victim, f.displaced)
			start, end = offset, offset+size
		}
		offset += size
		return nil
	})
	require.NoError(t, err)
	require.Positive(t, start)
	src := os.DirFS(cfg.Directory)
	for _, tc := range []struct {
		cut  int
		want string
	}{{start, "AB"}, {end - 1, "AB"}, {end, "AC"}, {len(data), "AC"}} {
		cfg.Directory = t.TempDir()
		require.NoError(t, os.CopyFS(cfg.Directory, src))
		require.NoError(t, os.Truncate(logPath(cfg.Directory), int64(tc.cut)))
		reopened, rec, err := Open(cfg, zap.NewNop(), &spanSink{})
		require.NoError(t, err)
		var members []byte
		for _, e := range rec.Memo {
			members = append(members, e.ID[0])
		}
		require.Equal(t, tc.want, string(members))
		require.NoError(t, reopened.Stop())
	}
}

func TestShrinkPendingRecordsAtSnapshotRename(t *testing.T) {
	cfg := faultConfig(t.TempDir(), 1)
	cfg.ActiveLimit = 2
	cfg.KeepActive = true
	cfg.DropActive = true
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	for _, id := range []byte{'U', 'Q'} {
		r := registerFaultRecord(t, s, id)
		var p Pending
		s.Begin(r)
		s.Attach(&p, r, 0)
		s.End(r)
	}
	require.NoError(t, s.Stop())
	live := logPath(cfg.Directory)
	old, err := os.ReadFile(live)
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(live+".tmp", 0o700))
	cfg.ActiveLimit = 1
	_, _, err = Open(cfg, zap.NewNop(), &spanSink{})
	require.Error(t, err)
	after, err := os.ReadFile(live)
	require.NoError(t, err)
	require.Equal(t, old, after)
	require.NoError(t, os.Remove(live+".tmp"))
	for _, tc := range []struct {
		limit uint64
		want  string
	}{{2, "UQ"}, {1, "Q"}, {2, "Q"}} {
		cfg.ActiveLimit = tc.limit
		sp, rec, err := Open(cfg, zap.NewNop(), &spanSink{})
		require.NoError(t, err)
		var ids []byte
		for _, rr := range rec.Refeed {
			for _, i := range rr.Assocs {
				ids = append(ids, rr.Record.Assocs()[i].ID[0])
			}
		}
		require.Equal(t, tc.want, string(ids))
		// Abandon the process immediately after Open, before processor refeed.
		crash(sp)
	}
}

func TestEnableSmallerCacheAfterLoggedEviction(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.ActiveLimit = 3
	cfg.DropActive = true
	cfg.DropMemo = 3
	cfg.CheckpointBytes = 0
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	var instances [3]Pending
	for _, idx := range []int{2, 0, 1} {
		r := registerFaultRecord(t, s, byte('A'+idx))
		s.Begin(r)
		s.Attach(&instances[idx], r, 0)
		s.End(r)
	}
	for idx := range instances {
		s.Decide(&instances[idx], pcommon.TraceID{byte('A' + idx)}, false)
	}
	s.Evict(&instances[2], pcommon.TraceID{'C'})
	require.NoError(t, s.Stop())
	cfg.DropActive = false
	cfg.DropMemo = 2
	sp, rec, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	require.NoError(t, sp.Stop())
	var got []byte
	for _, e := range rec.Memo {
		got = append(got, e.ID[0])
	}
	require.Equal(t, "AB", string(got))
}

// A decision can move to the other FIFO side after a custom cache forgets
// it. Writing that decision displaces the target side's oldest member.
func TestFIFOReplacementAcrossSides(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.KeepMemo, cfg.DropMemo = 1, 2
	cfg.CheckpointBytes = 0
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	for _, d := range []struct {
		id   byte
		keep bool
	}{{'A', false}, {'B', false}, {'C', true}, {'C', false}} {
		r := registerFaultRecord(t, s, d.id)
		var p Pending
		s.Begin(r)
		s.Attach(&p, r, 0)
		s.End(r)
		s.Decide(&p, r.assocs[0].ID, d.keep)
	}
	require.NoError(t, s.Stop())
	cfg.DropMemo = 3
	s, rec, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	require.NoError(t, s.Stop())
	var got []byte
	for _, e := range rec.Memo {
		got = append(got, e.ID[0])
	}
	require.Equal(t, "BC", string(got))
}

func TestWALCorruptLargeFrameHeaderNoOOM(t *testing.T) {
	// 1) Frame length above maxWALFrameBytes (e.g. 0x3fffffff ~1 GiB) in a 16-byte WAL
	// must fail fast as errCorrupt without attempting a ~1 GiB allocation.
	dir := t.TempDir()
	require.NoError(t, ensureDir(dir))
	var huge [16]byte
	binary.LittleEndian.PutUint32(huge[0:4], 0x3fffffff)
	require.NoError(t, os.WriteFile(logPath(dir), huge[:], 0o600))
	_, _, err := Open(testConfig(dir), zap.NewNop(), &spanSink{})
	require.ErrorIs(t, err, errCorrupt)

	// 2) Frame length within maxWALFrameBytes (e.g. 32 MiB) but larger than remaining file bytes
	// must be treated as a torn tail without allocating 32 MiB.
	dir2 := t.TempDir()
	require.NoError(t, ensureDir(dir2))
	var torn [16]byte
	binary.LittleEndian.PutUint32(torn[0:4], 32<<20)
	require.NoError(t, os.WriteFile(logPath(dir2), torn[:], 0o600))
	s, _, err := Open(testConfig(dir2), zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	require.NoError(t, s.Stop())
}

func TestWALNegativeOrOverflowOffsetRejected(t *testing.T) {
	// Negative offset in frameRecord is rejected during WAL decoding.
	neg := (&frame{
		kind: frameRecord, seq: 1, seg: 1, off: -1, length: 16,
		assocs: []Assoc{{ID: pcommon.TraceID{1}, Resource: 0}},
	}).encode(nil)
	_, err := decodeVersion(neg, walVersion)
	require.ErrorIs(t, err, errCorrupt)

	// Offset near math.MaxInt64 (which would overflow r.off + int64(r.length))
	// must be caught and released safely during Open rather than surviving into delivery.
	dir := t.TempDir()
	require.NoError(t, ensureDir(dir))
	segPath := segmentPath(dir, 1)
	require.NoError(t, os.WriteFile(segPath, []byte("small-segment"), 0o600))
	f, err := os.OpenFile(logPath(dir), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	w := newLogWriter(f, 0)
	require.NoError(t, w.append(&frame{kind: frameHeader, seq: 2}))
	require.NoError(t, w.append(&frame{
		kind: frameRecord, seq: 1, seg: 1, off: math.MaxInt64 - 4, length: 16,
		assocs: []Assoc{{ID: pcommon.TraceID{1}, Resource: 0}},
	}))
	require.NoError(t, w.flush())
	require.NoError(t, f.Close())

	s, rec, err := Open(testConfig(dir), zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	require.Empty(t, rec.Refeed)
	require.EqualValues(t, 1, s.Stats().ReleasedUnreadable)
	require.NoError(t, s.Stop())
}

type blockingConsumer struct {
	entered chan struct{}
	once    sync.Once
}

func (*blockingConsumer) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (b *blockingConsumer) ConsumeTraces(ctx context.Context, _ ptrace.Traces) error {
	b.once.Do(func() { close(b.entered) })
	<-ctx.Done()
	return ctx.Err()
}

func TestStopCancelsBlockedDelivery(t *testing.T) {
	sink := &blockingConsumer{entered: make(chan struct{})}
	s, _, err := Open(testConfig(t.TempDir()), zap.NewNop(), sink)
	require.NoError(t, err)
	s.Start()

	r := registerFaultRecord(t, s, 1)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, r.assocs[0].ID, true)

	select {
	case <-sink.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("delivery did not start")
	}

	done := make(chan error, 1)
	go func() { done <- s.Stop() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Stop blocked on delivery consumer")
	}
}

func TestReadRecoveredInterruptedByBeginStop(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.ReadRetries = 5
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	_ = registerFaultRecord(t, s, 1)
	require.NoError(t, s.Stop())

	s2, rec, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	defer func() { require.NoError(t, s2.Stop()) }()
	require.Len(t, rec.Refeed, 1)

	called := make(chan struct{}, 1)
	s2.readAt = func(*segment, []byte, int64) (int, error) {
		select {
		case called <- struct{}{}:
		default:
		}
		return 0, io.ErrUnexpectedEOF
	}
	errCh := make(chan error, 1)
	go func() {
		_, readErr := s2.ReadRecovered(rec.Refeed[0].Record)
		errCh <- readErr
	}()
	<-called
	s2.BeginStop()
	select {
	case readErr := <-errCh:
		require.ErrorIs(t, readErr, ErrStopped)
	case <-time.After(2 * time.Second):
		t.Fatal("ReadRecovered did not exit promptly after BeginStop")
	}
	require.EqualValues(t, 0, s2.Stats().ReleasedUnreadable)
}

type permanentFirstConsumer struct {
	calls atomic.Int32
	good  atomic.Int32
}

func (*permanentFirstConsumer) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (p *permanentFirstConsumer) ConsumeTraces(_ context.Context, td ptrace.Traces) error {
	id := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).TraceID()
	p.calls.Add(1)
	if id[0] == 1 {
		return consumererror.NewPermanent(errors.New("bad request"))
	}
	p.good.Add(1)
	return nil
}

func TestPermanentConsumerErrorDoesNotBlockWorkers(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.MaxInflightRecords = 1
	cfg.SegmentBytes = 1
	sink := &permanentFirstConsumer{}
	s, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	s.Start()

	for _, id := range []byte{1, 2} {
		r := registerFaultRecord(t, s, id)
		var p Pending
		s.Begin(r)
		s.Attach(&p, r, 0)
		s.End(r)
		s.Decide(&p, r.assocs[0].ID, true)
	}

	require.Eventually(t, func() bool {
		st := s.Stats()
		return sink.good.Load() == 1 && st.LiveRecords == 0 && st.LiveSegments == 1
	}, 5*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 1, s.Stats().DeliveryFailures)
	require.EqualValues(t, 1, s.Stats().Delivered)
}

func TestBeginStopStopsWorkersWithoutSpinning(t *testing.T) {
	var calls atomic.Int32
	entered := make(chan struct{})
	var once sync.Once
	sink, err := consumer.NewTraces(func(ctx context.Context, _ ptrace.Traces) error {
		calls.Add(1)
		once.Do(func() { close(entered) })
		<-ctx.Done()
		return ctx.Err()
	})
	require.NoError(t, err)

	cfg := testConfig(t.TempDir())
	cfg.MaxInflightRecords = 1
	s, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	s.Start()

	// Queue two kept records while worker 1 blocks on the first.
	for _, id := range []byte{1, 2} {
		r := registerFaultRecord(t, s, id)
		var p Pending
		s.Begin(r)
		s.Attach(&p, r, 0)
		s.End(r)
		s.Decide(&p, r.assocs[0].ID, true)
	}
	<-entered

	// BeginStop (before Stop) must stop workers promptly without spinning on the queued record.
	s.BeginStop()
	done := make(chan struct{})
	go func() {
		s.workers.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("workers did not exit after BeginStop")
	}
	require.EqualValues(t, 1, calls.Load(), "worker must not re-attempt delivery after BeginStop")
	require.NoError(t, s.Stop())
}

func TestFinishReplayRejectsMaxUint32SegmentOverflow(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, ensureDir(dir))
	require.NoError(t, os.WriteFile(segmentPath(dir, math.MaxUint32), []byte("x"), 0o600))
	_, _, err := Open(testConfig(dir), zap.NewNop(), &spanSink{})
	require.ErrorContains(t, err, "segment id overflow")
}

func TestRegisterRejectsOversizedAssocsFrame(t *testing.T) {
	s, _, err := Open(testConfig(t.TempDir()), zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })

	// Too many associations to fit in maxWALFrameBytes must be rejected permanently before writing.
	assocs := make([]Assoc, (maxWALFrameBytes/20)+1)
	_, err = s.Register(t.Context(), []byte("x"), assocs, time.Now(), nil)
	require.ErrorContains(t, err, "too many associations")
	require.True(t, consumererror.IsPermanent(err))
}

func TestFrameLateOutOfBoundsIdxRejected(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, ensureDir(dir))
	require.NoError(t, os.WriteFile(segmentPath(dir, 1), []byte("data"), 0o600))
	f, err := os.OpenFile(logPath(dir), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	w := newLogWriter(f, 0)
	require.NoError(t, w.append(&frame{kind: frameHeader, seq: 2}))
	require.NoError(t, w.append(&frame{
		kind: frameRecord, seq: 1, seg: 1, off: 0, length: 4,
		assocs: []Assoc{{ID: pcommon.TraceID{1}, Resource: 0}},
	}))
	require.NoError(t, w.append(&frame{kind: frameLate, seq: 1, idx: math.MaxUint32, keep: false}))
	require.NoError(t, w.flush())
	require.NoError(t, f.Close())

	_, _, err = Open(testConfig(dir), zap.NewNop(), &spanSink{})
	require.ErrorIs(t, err, errCorrupt)
}

func TestMaxDiskBytesDropsOldestReadyBacklogAndCompactsMetadata(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.SegmentBytes = 100
	cfg.MaxDiskBytes = 350
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })

	// Register 3 records across 3 segments, each with 2 assocs (1 kept, 1 dropped)
	// without starting delivery workers so they sit in s.ready.
	raw := bytes.Repeat([]byte("a"), 110)
	for i := byte(1); i <= 3; i++ {
		assocs := []Assoc{{ID: pcommon.TraceID{i, 1}, Resource: 0}, {ID: pcommon.TraceID{i, 2}, Resource: 0}}
		r, regErr := s.Register(t.Context(), raw, assocs, time.Now(), nil)
		require.NoError(t, regErr)
		var pKeep, pDrop Pending
		s.Begin(r)
		s.Attach(&pKeep, r, 0)
		s.Attach(&pDrop, r, 1)
		s.End(r)
		s.Decide(&pKeep, assocs[0].ID, true)
		s.Decide(&pDrop, assocs[1].ID, false)

		// Verify metadata compaction on finishLocked: only the 1 kept assoc remains, state is nil.
		s.mu.Lock()
		require.Len(t, r.assocs, 1)
		require.Equal(t, assocs[0], r.assocs[0])
		require.Nil(t, r.state)
		s.mu.Unlock()
	}

	// Fourth 110-byte record would push diskBytes from 330 to 440 > 350;
	// spool must drop oldest ready record(s) to reclaim segment space and accept the new record.
	assocs4 := []Assoc{{ID: pcommon.TraceID{4, 1}, Resource: 0}}
	r4, err := s.Register(t.Context(), raw, assocs4, time.Now(), nil)
	require.NoError(t, err)
	require.NotNil(t, r4)
	st := s.Stats()
	require.GreaterOrEqual(t, st.DroppedBacklog, uint64(1))
	require.GreaterOrEqual(t, st.DroppedBacklogBytes, uint64(len(raw)))

	s.mu.Lock()
	require.LessOrEqual(t, s.diskBytes, cfg.MaxDiskBytes)
	s.mu.Unlock()
}

func TestMaxDiskBytesRejectsWhenNoReadyBacklogRemains(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.SegmentBytes = 100
	cfg.MaxDiskBytes = 250
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })

	// Register 2 undecided (pending) records filling 220 bytes; nothing in s.ready.
	raw := bytes.Repeat([]byte("b"), 110)
	for i := byte(1); i <= 2; i++ {
		_, regErr := s.Register(t.Context(), raw, []Assoc{{ID: pcommon.TraceID{i}, Resource: 0}}, time.Now(), nil)
		require.NoError(t, regErr)
	}
	// Third 110-byte record exceeds MaxDiskBytes with no ready backlog to evict -> ErrBackpressure.
	_, err = s.Register(t.Context(), raw, []Assoc{{ID: pcommon.TraceID{3}, Resource: 0}}, time.Now(), nil)
	require.ErrorIs(t, err, ErrBackpressure)
	require.EqualValues(t, 1, s.Stats().RejectedBackpressure)
}

func TestMaxDiskBytesOversizedRequestDoesNotDropReady(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.SegmentBytes = 100
	cfg.MaxDiskBytes = 300
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })

	// Put 1 kept record into s.ready.
	raw := bytes.Repeat([]byte("a"), 110)
	r, err := s.Register(t.Context(), raw, []Assoc{{ID: pcommon.TraceID{1}, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, pcommon.TraceID{1}, true)

	// A single request larger than MaxDiskBytes must be permanently rejected without wiping s.ready.
	huge := bytes.Repeat([]byte("z"), 400)
	_, err = s.Register(t.Context(), huge, []Assoc{{ID: pcommon.TraceID{2}, Resource: 0}}, time.Now(), nil)
	require.ErrorIs(t, err, ErrRecordTooLarge)
	require.True(t, consumererror.IsPermanent(err))
	require.EqualValues(t, 0, s.Stats().DroppedBacklog)
	require.Equal(t, 1, s.Stats().ReadyRecords)
}

func TestMaxDiskBytesRotatesUnreferencedActiveSegment(t *testing.T) {
	for _, syncOnRotate := range []bool{false, true} {
		t.Run(fmt.Sprintf("sync_on_rotate=%v", syncOnRotate), func(t *testing.T) {
			core, logs := observer.New(zap.ErrorLevel)
			cfg := testConfig(t.TempDir())
			cfg.SegmentBytes = 300
			cfg.MaxDiskBytes = 300
			cfg.SyncOnRotate = syncOnRotate
			s, _, err := Open(cfg, zap.New(core), &spanSink{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Stop()) })

			// Fill s.active near MaxDiskBytes and commit (drop) the record so s.active.refs == 0.
			raw := bytes.Repeat([]byte("a"), 200)
			r, err := s.Register(t.Context(), raw, []Assoc{{ID: pcommon.TraceID{1}, Resource: 0}}, time.Now(), nil)
			require.NoError(t, err)
			var p Pending
			s.Begin(r)
			s.Attach(&p, r, 0)
			s.End(r)
			s.Decide(&p, pcommon.TraceID{1}, false)

			// Next 200-byte record exceeds MaxDiskBytes unless s.active (refs==0) is rotated & reclaimed synchronously.
			r2, err := s.Register(t.Context(), raw, []Assoc{{ID: pcommon.TraceID{2}, Resource: 0}}, time.Now(), nil)
			require.NoError(t, err)
			require.NotNil(t, r2)
			require.EqualValues(t, 0, s.Stats().RejectedBackpressure)
			require.Empty(t, logs.All())

			// Also verify throttled ERROR logging when no ready backlog remains and disk is full.
			for range 5 {
				_, rejErr := s.Register(t.Context(), raw, []Assoc{{ID: pcommon.TraceID{3}, Resource: 0}}, time.Now(), nil)
				require.ErrorIs(t, rejErr, ErrBackpressure)
			}
			require.Equal(t, 1, logs.Len(), "disk limit error logs must be throttled")
		})
	}
}

func TestCompactReadyCheckpointReplayAndDeliver(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.CheckpointBytes = 0
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)

	// Build a real OTLP Traces payload with 2 traces: trace 1 (kept) and trace 2 (dropped).
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	ss := rs.ScopeSpans().AppendEmpty()
	sp1 := ss.Spans().AppendEmpty()
	sp1.SetTraceID(pcommon.TraceID{1})
	sp1.SetSpanID(pcommon.SpanID{1})
	sp2 := ss.Spans().AppendEmpty()
	sp2.SetTraceID(pcommon.TraceID{2})
	sp2.SetSpanID(pcommon.SpanID{2})
	var m ptrace.ProtoMarshaler
	raw, err := m.MarshalTraces(td)
	require.NoError(t, err)

	assocs := []Assoc{{ID: pcommon.TraceID{1}, Resource: 0}, {ID: pcommon.TraceID{2}, Resource: 0}}
	r, err := s.Register(t.Context(), raw, assocs, time.Now(), nil)
	require.NoError(t, err)
	var p1, p2 Pending
	s.Begin(r)
	s.Attach(&p1, r, 0)
	s.Attach(&p2, r, 1)
	s.End(r)
	s.Decide(&p1, assocs[0].ID, true)
	s.Decide(&p2, assocs[1].ID, false)

	// Force a checkpoint snapshot of the compacted ready record, then reopen and deliver.
	s.mu.Lock()
	cut := s.snapshotLocked()
	s.mu.Unlock()
	tmp := logPath(dir) + ".tmp"
	w, err := writeSnapshot(tmp, cut)
	require.NoError(t, err)
	s.mu.Lock()
	require.NoError(t, s.installLocked(w, tmp, w.size))
	s.mu.Unlock()
	require.NoError(t, s.Stop())

	sink := &spanSink{spans: map[pcommon.SpanID]int{}}
	s2, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	s2.Start()
	require.Eventually(t, func() bool {
		return s2.Stats().Committed == 1 && s2.Stats().Delivered == 1
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, s2.Stop())

	require.Equal(t, map[pcommon.SpanID]int{{1}: 1}, sink.spans)
}

func TestMaxDiskBytesSkipsPinnedSegmentAndPreservesUnreclaimableReady(t *testing.T) {
	// 1) When a segment has both a pending record and a ready record, dropping the
	// ready record would reclaim 0 bytes, so Register must return ErrBackpressure
	// without wiping s.ready.
	cfg1 := testConfig(t.TempDir())
	cfg1.SegmentBytes = 300
	cfg1.MaxDiskBytes = 300
	s1, _, err := Open(cfg1, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s1.Stop()) })

	raw120 := bytes.Repeat([]byte("a"), 120)
	// Record 1: kept (in s.ready), Record 2: still pending in same segment (refs == 2, readyBySeg == 1).
	r1, err := s1.Register(t.Context(), raw120, []Assoc{{ID: pcommon.TraceID{1}, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	var p1 Pending
	s1.Begin(r1)
	s1.Attach(&p1, r1, 0)
	s1.End(r1)
	s1.Decide(&p1, pcommon.TraceID{1}, true)

	_, err = s1.Register(t.Context(), raw120, []Assoc{{ID: pcommon.TraceID{2}, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)

	// Record 3 (120 bytes) exceeds 300; seg 1 is NOT reclaimable -> reject without dropping r1.
	_, err = s1.Register(t.Context(), raw120, []Assoc{{ID: pcommon.TraceID{3}, Resource: 0}}, time.Now(), nil)
	require.ErrorIs(t, err, ErrBackpressure)
	require.EqualValues(t, 0, s1.Stats().DroppedBacklog)
	require.Equal(t, 1, s1.Stats().ReadyRecords)

	// 2) When seg 1 is pinned by a pending record (or in-flight worker) and seg 2 is
	// fully ready/reclaimable, eviction must skip seg 1's ready records and drop seg 2.
	cfg2 := testConfig(t.TempDir())
	cfg2.SegmentBytes = 250
	cfg2.MaxDiskBytes = 400
	s2, _, err := Open(cfg2, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s2.Stop()) })

	// seg 1: 1 pending + 1 ready (240 bytes total, pinned)
	_, err = s2.Register(t.Context(), raw120, []Assoc{{ID: pcommon.TraceID{10}, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	seg1Ready, err := s2.Register(t.Context(), raw120, []Assoc{{ID: pcommon.TraceID{11}, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	var p11 Pending
	s2.Begin(seg1Ready)
	s2.Attach(&p11, seg1Ready, 0)
	s2.End(seg1Ready)
	s2.Decide(&p11, pcommon.TraceID{11}, true)

	// seg 2: 1 ready (120 bytes, reclaimable)
	seg2Ready, err := s2.Register(t.Context(), raw120, []Assoc{{ID: pcommon.TraceID{12}, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	var p12 Pending
	s2.Begin(seg2Ready)
	s2.Attach(&p12, seg2Ready, 0)
	s2.End(seg2Ready)
	s2.Decide(&p12, pcommon.TraceID{12}, true)

	// New 120-byte record needs to reclaim seg 2 (120 bytes) while preserving seg1Ready!
	_, err = s2.Register(t.Context(), raw120, []Assoc{{ID: pcommon.TraceID{13}, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, s2.Stats().DroppedBacklog)
	require.Equal(t, 1, s2.Stats().ReadyRecords)
	s2.mu.Lock()
	require.Equal(t, seg1Ready.seq, s2.ready[0].seq, "pinned segment's ready record must be preserved")
	s2.mu.Unlock()
}

// TestZeroAssocUnflushedCommitReclaimedOnReplay verifies that a 0-association
// record whose frameCommit had not flushed before a crash is released during
// replay rather than pinned forever in s.records and subsequent checkpoints.
func TestZeroAssocUnflushedCommitReclaimedOnReplay(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.SegmentBytes = 256
	cfg.MaxDiskBytes = 512
	s1, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)

	// Register a 0-assoc record: frameRecord is flushed, frameCommit stays buffered.
	_, err = s1.Register(t.Context(), bytes.Repeat([]byte("z"), 128), nil, time.Now(), nil)
	require.NoError(t, err)

	// Simulate an abrupt crash before WAL flush by closing fds without s1.Stop().
	s1.mu.Lock()
	_ = s1.log.f.Close()
	for _, seg := range s1.segs {
		if seg.f != nil {
			_ = seg.f.Close()
		}
	}
	if s1.lock != nil {
		_ = s1.lock.Close()
	}
	s1.mu.Unlock()

	s2, rec, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s2.Stop()) })
	require.Empty(t, rec.Refeed)
	require.Equal(t, 0, s2.Stats().LiveRecords)
	require.Equal(t, 0, s2.Stats().ReadyRecords)
	s2.mu.Lock()
	require.EqualValues(t, 0, s2.diskBytes)
	s2.mu.Unlock()
}

// TestEvictActiveSegmentPreservesBacklogOnRotateFailure verifies that if
// rotating the active segment fails during disk-limit eviction, acknowledged
// ready records in that segment are NOT dropped.
func TestEvictActiveSegmentPreservesBacklogOnRotateFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory write permissions")
	}
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.SegmentBytes = 1024
	cfg.MaxDiskBytes = 200
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = os.Chmod(filepath.Join(dir, "segments"), 0o750)
		require.NoError(t, s.Stop())
	})

	r, err := s.Register(t.Context(), bytes.Repeat([]byte("a"), 150), []Assoc{{ID: pcommon.TraceID{1}, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, pcommon.TraceID{1}, true)
	require.Equal(t, 1, s.Stats().ReadyRecords)

	// Make segments dir read-only so creating the next segment fails.
	segDir := filepath.Join(dir, "segments")
	require.NoError(t, os.Chmod(segDir, 0o550))
	defer func() { _ = os.Chmod(segDir, 0o750) }()

	_, err = s.Register(t.Context(), bytes.Repeat([]byte("b"), 100), []Assoc{{ID: pcommon.TraceID{2}, Resource: 0}}, time.Now(), nil)
	require.ErrorIs(t, err, ErrBackpressure)
	require.Equal(t, 1, s.Stats().ReadyRecords, "acknowledged ready record must be preserved when rotation fails")
	require.EqualValues(t, 0, s.Stats().DroppedBacklog)
}

// TestReplayCommittedReadyRecordsPreservesOrder verifies that single-pass
// compaction of s.ready after WAL replay drops committed records and preserves
// the exact sequence order of surviving ready records.
func TestReplayCommittedReadyRecordsPreservesOrder(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.SegmentBytes = 4096
	s1, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)

	var recs []*Record
	for i := byte(1); i <= 6; i++ {
		r, regErr := s1.Register(t.Context(), []byte("payload"), []Assoc{{ID: pcommon.TraceID{i}, Resource: 0}}, time.Now(), nil)
		require.NoError(t, regErr)
		var p Pending
		s1.Begin(r)
		s1.Attach(&p, r, 0)
		s1.End(r)
		s1.Decide(&p, pcommon.TraceID{i}, true)
		recs = append(recs, r)
	}
	// Commit records 1, 2, 4, 5 via WAL frameCommit without starting workers.
	s1.mu.Lock()
	for _, idx := range []int{0, 1, 3, 4} {
		s1.appendLocked(&frame{kind: frameCommit, seq: recs[idx].seq})
		s1.releaseLocked(recs[idx])
	}
	s1.mu.Unlock()
	require.NoError(t, s1.Stop())

	s2, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s2.Stop()) })
	s2.mu.Lock()
	require.Len(t, s2.ready, 2)
	require.Equal(t, recs[2].seq, s2.ready[0].seq)
	require.Equal(t, recs[5].seq, s2.ready[1].seq)
	s2.mu.Unlock()
}

type funcSink struct {
	fn func(context.Context, ptrace.Traces) error
}

func (*funcSink) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (f *funcSink) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	return f.fn(ctx, td)
}

func marshalTraces(t *testing.T, td ptrace.Traces) []byte {
	t.Helper()
	var m ptrace.ProtoMarshaler
	raw, err := m.MarshalTraces(td)
	require.NoError(t, err)
	return raw
}

func TestDeliverMixedPermanentAndTransientRetries(t *testing.T) {
	var attempts atomic.Int32
	delivered := make(chan struct{})
	sink := &funcSink{fn: func(_ context.Context, _ ptrace.Traces) error {
		if attempts.Add(1) == 1 {
			// Simulate fanout consumer joining one permanent error and one transient error.
			return errors.Join(consumererror.NewPermanent(errors.New("bad exporter")), errors.New("temporary outage"))
		}
		close(delivered)
		return nil
	}}

	cfg := testConfig(t.TempDir())
	s, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	s.Start()

	tid := pcommon.TraceID{9}
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(tid)
	sp.SetSpanID(pcommon.SpanID{1})
	raw := marshalTraces(t, td)

	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)

	select {
	case <-delivered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for retry after mixed permanent+transient error")
	}
	require.GreaterOrEqual(t, attempts.Load(), int32(2))
	require.Eventually(t, func() bool { return s.Stats().Delivered == 1 }, 5*time.Second, 10*time.Millisecond)
}

func TestDeliverPartialTracesRetriesRemainingOnly(t *testing.T) {
	var seenCounts []int
	var mu sync.Mutex
	delivered := make(chan struct{})
	sink := &funcSink{fn: func(_ context.Context, td ptrace.Traces) error {
		mu.Lock()
		attempt := len(seenCounts) + 1
		seenCounts = append(seenCounts, td.SpanCount())
		mu.Unlock()
		if attempt == 1 {
			// Simulate exporter accepting the first span and returning only the second span as failed.
			rem := ptrace.NewTraces()
			sp := rem.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
			sp.SetTraceID(pcommon.TraceID{10})
			sp.SetSpanID(pcommon.SpanID{2})
			return consumererror.NewTraces(errors.New("partial failure"), rem)
		}
		close(delivered)
		return nil
	}}

	cfg := testConfig(t.TempDir())
	s, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	s.Start()

	tid := pcommon.TraceID{10}
	td := ptrace.NewTraces()
	ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	sp1 := ss.Spans().AppendEmpty()
	sp1.SetTraceID(tid)
	sp1.SetSpanID(pcommon.SpanID{1})
	sp2 := ss.Spans().AppendEmpty()
	sp2.SetTraceID(tid)
	sp2.SetSpanID(pcommon.SpanID{2})
	raw := marshalTraces(t, td)

	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid, Resource: 0}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)

	select {
	case <-delivered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for partial retry delivery")
	}
	mu.Lock()
	require.Equal(t, []int{2, 1}, seenCounts)
	mu.Unlock()
}

func TestSealedSegmentsCloseFDsAndRecoverWithoutOpenFDs(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.SegmentBytes = 100
	s1, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)

	// Write 3 records across 3 segments without starting delivery workers so all segments remain live.
	for i := byte(1); i <= 3; i++ {
		tid := pcommon.TraceID{i}
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(tid)
		sp.SetSpanID(pcommon.SpanID{i})
		sp.Attributes().PutStr("pad", string(bytes.Repeat([]byte("x"), 120)))
		raw := marshalTraces(t, td)
		r, regErr := s1.Register(t.Context(), raw, []Assoc{{ID: tid, Resource: 0}}, time.Now(), nil)
		require.NoError(t, regErr)
		var p Pending
		s1.Begin(r)
		s1.Attach(&p, r, 0)
		s1.End(r)
		s1.Decide(&p, tid, true)
	}

	s1.mu.Lock()
	require.GreaterOrEqual(t, len(s1.segs), 3)
	for _, seg := range s1.segs {
		if seg != s1.active {
			require.Nil(t, seg.f, "sealed segment %d must not keep write FD open", seg.id)
		}
	}
	s1.mu.Unlock()
	require.NoError(t, s1.Stop())

	// Reopen and verify recovered sealed segments hold no open FDs yet can still be delivered.
	sink := &spanSink{spans: make(map[pcommon.SpanID]int)}
	s2, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s2.Stop()) })
	s2.mu.Lock()
	for _, seg := range s2.segs {
		if seg != s2.active {
			require.Nil(t, seg.f, "recovered sealed segment %d must not hold open FD", seg.id)
		}
	}
	s2.mu.Unlock()

	s2.Start()
	require.Eventually(t, func() bool { return s2.Stats().Delivered == 3 }, 5*time.Second, 10*time.Millisecond)
}

type alwaysErrSink struct {
	err error
}

func (*alwaysErrSink) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }
func (s *alwaysErrSink) ConsumeTraces(context.Context, ptrace.Traces) error {
	return s.err
}

func TestDeliveryRetryDurationExceededDropsRecord(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.MaxDeliveryRetryDuration = 120 * time.Millisecond
	s, _, err := Open(cfg, zap.NewNop(), &alwaysErrSink{err: errors.New("transient poison error")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	s.Start()

	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	tid := pcommon.TraceID{9}
	sp.SetTraceID(tid)
	sp.SetSpanID(pcommon.SpanID{9})
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)

	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)

	require.Eventually(t, func() bool {
		st := s.Stats()
		return st.LiveRecords == 0 && st.Committed == 1 && st.DeliveryFailures > 0
	}, 5*time.Second, 10*time.Millisecond)
}

func TestOnFatalHaltsWithoutExit(t *testing.T) {
	dir := t.TempDir()
	fatalCh := make(chan error, 1)
	cfg := testConfig(dir)
	cfg.OnFatal = func(err error) {
		select {
		case fatalCh <- err:
		default:
		}
	}
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)

	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	tid := pcommon.TraceID{7}
	sp.SetTraceID(tid)
	sp.SetSpanID(pcommon.SpanID{7})
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)

	_, err = s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)

	// Force WAL flush failure on next Register.
	s.mu.Lock()
	require.NoError(t, s.log.f.Close())
	s.mu.Unlock()

	_, err = s.Register(t.Context(), raw, []Assoc{{ID: pcommon.TraceID{8}}}, time.Now(), nil)
	require.Error(t, err)

	select {
	case fatalErr := <-fatalCh:
		require.ErrorContains(t, fatalErr, "flush registration")
	case <-time.After(3 * time.Second):
		t.Fatal("OnFatal was not called")
	}

	// Subsequent Admit must fail with the fatal error rather than accepting work.
	_, err = s.Admit(t.Context())
	require.Error(t, err)
	// Stop must return the fatal error cleanly without flushing.
	require.Error(t, s.Stop())

	// Reopen from disk: the first registered record must still be cleanly recoverable.
	s2, rec, err := Open(testConfig(dir), zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	require.Len(t, rec.Refeed, 1)
	require.NoError(t, s2.Stop())
}

func TestReadLogZeroFilledTailTruncates(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	tid := pcommon.TraceID{3}
	sp.SetTraceID(tid)
	sp.SetSpanID(pcommon.SpanID{3})
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)
	_, err = s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	require.NoError(t, s.Stop())

	// Append 4096 zero bytes simulating a power-loss zero-filled filesystem tail block.
	f, err := os.OpenFile(logPath(dir), os.O_WRONLY|os.O_APPEND, 0o640)
	require.NoError(t, err)
	_, err = f.Write(make([]byte, 4096))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Open must truncate the zero tail and recover the record cleanly.
	s2, rec, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	require.Len(t, rec.Refeed, 1)
	require.NoError(t, s2.Stop())

	// Appending zeros followed by non-zero garbage must still fail with errCorrupt.
	f, err = os.OpenFile(logPath(dir), os.O_WRONLY|os.O_APPEND, 0o640)
	require.NoError(t, err)
	bad := make([]byte, 32)
	bad[20] = 0xAB
	_, err = f.Write(bad)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	_, _, err = Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.ErrorIs(t, err, errCorrupt)
}

func TestCheckpointStoppingBeforeWriteErrorDoesNotFatal(t *testing.T) {
	dir := t.TempDir()
	fatalCalled := atomic.Bool{}
	cfg := testConfig(dir)
	cfg.CheckpointBytes = 0
	cfg.OnFatal = func(error) { fatalCalled.Store(true) }
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)

	// Make checkpoint tmp path a directory so writeSnapshot fails, while stopping is set.
	tmp := logPath(dir) + ".tmp"
	require.NoError(t, os.Mkdir(tmp, 0o700))

	s.mu.Lock()
	cut := s.snapshotLocked()
	s.checkpointing = true
	s.stopping = true
	s.background.Add(1)
	s.mu.Unlock()

	s.checkpoint(cut)
	require.False(t, fatalCalled.Load(), "stopping checkpoint must not trigger fatalLocked on write error")
	require.NoError(t, s.Stop())
}

type countingWriter struct {
	writes atomic.Int64
	bytes  atomic.Int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes.Add(1)
	w.bytes.Add(int64(len(p)))
	return len(p), nil
}

func TestOnFatalConcurrentReadFailureDoesNotFlushWAL(t *testing.T) {
	dir := t.TempDir()
	fatalCh := make(chan error, 1)
	cfg := testConfig(dir)
	cfg.ReadRetries = 0
	cfg.OnFatal = func(err error) {
		select {
		case fatalCh <- err:
		default:
		}
	}
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)

	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	tid := pcommon.TraceID{0x42}
	sp.SetTraceID(tid)
	sp.SetSpanID(pcommon.SpanID{0x42})
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)

	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)

	// Hold worker inside readAt while another path triggers fatalLocked.
	readEntered := make(chan struct{})
	releaseRead := make(chan struct{})
	s.readAt = func(*segment, []byte, int64) (int, error) {
		close(readEntered)
		<-releaseRead
		return 0, io.ErrUnexpectedEOF
	}
	s.Start()
	<-readEntered

	// Swap WAL writer to a spy after triggering fatalLocked so any subsequent
	// WAL append or flush by the concurrently failing worker is immediately caught.
	spy := &countingWriter{}
	s.mu.Lock()
	s.fatalLocked("simulated disk EIO", logPath(dir), errors.New("EIO"))
	s.log.w = bufio.NewWriterSize(spy, 1)
	s.mu.Unlock()

	select {
	case <-fatalCh:
	case <-time.After(3 * time.Second):
		t.Fatal("OnFatal was not called")
	}

	close(releaseRead)
	require.Error(t, s.Stop())
	require.Zero(t, spy.writes.Load(), "fatal spool must never write or flush WAL on concurrent read failure")
	require.Zero(t, spy.bytes.Load())
	require.Zero(t, s.Stats().ReleasedUnreadable)
}

type cancelOnSecondAttemptSink struct {
	calls        atomic.Int32
	onSecondCall func()
}

func (*cancelOnSecondAttemptSink) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{}
}

func (s *cancelOnSecondAttemptSink) ConsumeTraces(ctx context.Context, _ ptrace.Traces) error {
	if s.calls.Add(1) == 1 {
		return errors.New("transient error")
	}
	if s.onSecondCall != nil {
		s.onSecondCall()
	}
	<-ctx.Done()
	// Hold slightly past MaxDeliveryRetryDuration after shutdown cancels ctx
	// to verify stopCtx.Err() still takes precedence over retry timeout.
	time.Sleep(120 * time.Millisecond)
	return ctx.Err()
}

func TestDeliveryStopDuringRetryDoesNotDropRecord(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.MaxDeliveryRetryDuration = 100 * time.Millisecond

	secondAttempt := make(chan struct{})
	sink := &cancelOnSecondAttemptSink{
		onSecondCall: func() {
			close(secondAttempt)
		},
	}
	s, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)

	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	tid := pcommon.TraceID{0x55}
	sid := pcommon.SpanID{0x55}
	sp.SetTraceID(tid)
	sp.SetSpanID(sid)
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)

	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)
	s.Start()

	// Wait for the 2nd attempt (after the 50ms backoff, before 100ms deadline),
	// then stop the spool so stopCtx is canceled before the call returns.
	<-secondAttempt
	require.NoError(t, s.Stop())

	// Reopen with a healthy sink: the record must NOT have been committed/dropped
	// during shutdown and must be delivered on restart.
	healthy := &spanSink{spans: map[pcommon.SpanID]int{}}
	s2, _, err := Open(cfg, zap.NewNop(), healthy)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s2.Stop()) })
	s2.Start()
	require.Eventually(t, func() bool {
		return s2.Stats().Delivered == 1
	}, 5*time.Second, 10*time.Millisecond)
	healthy.mu.Lock()
	require.Equal(t, 1, healthy.spans[sid])
	healthy.mu.Unlock()
}

func TestFinishReplayDoesNotDeleteSegmentBeforeSnapshotInstall(t *testing.T) {
	dir := t.TempDir()
	fatalCalled := atomic.Bool{}
	cfg := testConfig(dir)
	cfg.OnFatal = func(error) { fatalCalled.Store(true) }

	// Write a WAL containing a zero-assoc record with no frameCommit (as an
	// older release could produce before shutdown).
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	td := ptrace.NewTraces()
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)
	raw = append(raw, 1, 2, 3, 4)
	s.mu.Lock()
	seg := s.active
	_, err = seg.f.WriteAt(raw, 0)
	require.NoError(t, err)
	seg.size = int64(len(raw))
	require.NoError(t, s.log.append(&frame{
		kind: frameRecord, seq: 1, seg: seg.id, off: 0, length: uint32(len(raw)), arrival: time.Now().UnixNano(),
	}))
	require.NoError(t, s.log.flush())
	segFile := segmentPath(dir, seg.id)
	s.mu.Unlock()
	require.NoError(t, s.Stop())

	// Force writeSnapshot inside Open() to fail by occupying spool.log.tmp.
	tmp := logPath(dir) + ".tmp"
	require.NoError(t, os.Mkdir(tmp, 0o700))

	_, _, err = Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.Error(t, err)
	require.False(t, fatalCalled.Load(), "Open failure must return error, not invoke OnFatal")
	_, statErr := os.Stat(segFile)
	require.NoError(t, statErr, "segment file must not be deleted before snapshot replaces WAL")

	// Unblock snapshot installation: next Open succeeds with zero unreadable records
	// and reclaims the obsolete segment after installLocked.
	require.NoError(t, os.Remove(tmp))
	s2, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s2.Stop()) })
	require.Zero(t, s2.Stats().ReleasedUnreadable)
	_, statErr = os.Stat(segFile)
	require.ErrorIs(t, statErr, os.ErrNotExist, "obsolete segment should be removed after snapshot install")
}

func TestDecisionWALOrderDoesNotSplitTraceOnTruncation(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.CheckpointBytes = 0
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)

	tid := pcommon.TraceID{0x77, 0x88}
	mkRaw := func(sid byte) []byte {
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(tid)
		sp.SetSpanID(pcommon.SpanID{sid})
		b, mErr := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
		require.NoError(t, mErr)
		return b
	}
	r1, err := s.Register(t.Context(), mkRaw(1), []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	r2, err := s.Register(t.Context(), mkRaw(2), []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)

	var p Pending
	s.Begin(r1)
	s.Attach(&p, r1, 0)
	s.End(r1)
	s.Begin(r2)
	s.Attach(&p, r2, 0)
	s.Decide(&p, tid, false)
	s.Flush()
	require.NoError(t, s.Stop())

	// Inspect WAL: frameDrop must embed r2's beyond-watermark association
	// directly in the single atomic frame (no separate frameLate), and
	// recovery settles both r1 and r2 atomically.
	f, err := os.Open(logPath(dir))
	require.NoError(t, err)
	var dropFrame *frame
	var hasLate bool
	var dropEnd int64
	var curOff int64
	_, err = readLog(f, func(fr frame) error {
		curOff += int64(8 + len(fr.encode(nil)))
		if fr.kind == frameDrop && dropFrame == nil {
			cp := fr
			dropFrame = &cp
			dropEnd = curOff
		}
		if fr.kind == frameLate {
			hasLate = true
		}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	require.NotNil(t, dropFrame)
	require.False(t, hasLate, "Decide must embed beyond-watermark associations inside frameDrop")
	require.Equal(t, []Position{{Seq: r2.Seq(), Index: 0}}, dropFrame.beyond)

	require.NoError(t, os.Truncate(logPath(dir), dropEnd))
	s2, rec, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s2.Stop()) })
	// Both r1 (<= wm) and r2 (> wm) must already be settled as dropped.
	require.Empty(t, rec.Refeed, "both r1 and r2 must be settled atomically by frameDrop")
	var foundDrop bool
	for _, m := range rec.Memo {
		if m.ID == tid && !m.Keep {
			foundDrop = true
		}
	}
	require.True(t, foundDrop, "Memo must contain drop decision for tid")
}

func TestEvictAtomicAcrossWatermarkAndTruncation(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.ActiveLimit = 10
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)

	tid := pcommon.TraceID{0x77}
	td1 := ptrace.NewTraces()
	sp1 := td1.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp1.SetTraceID(tid)
	sp1.SetSpanID(pcommon.SpanID{0x71})
	raw1, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td1)
	require.NoError(t, err)

	td2 := ptrace.NewTraces()
	sp2 := td2.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp2.SetTraceID(tid)
	sp2.SetSpanID(pcommon.SpanID{0x72})
	raw2, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td2)
	require.NoError(t, err)

	r1, err := s.Register(t.Context(), raw1, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	r2, err := s.Register(t.Context(), raw2, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)

	var p Pending
	s.Begin(r1)
	s.Attach(&p, r1, 0)
	s.End(r1)
	s.Begin(r2)
	s.Attach(&p, r2, 0)
	s.Evict(&p, tid)
	s.Flush()
	require.NoError(t, s.Stop())

	f, err := os.Open(logPath(dir))
	require.NoError(t, err)
	var evictFrame *frame
	var hasLate bool
	var evictEnd int64
	var curOff int64
	_, err = readLog(f, func(fr frame) error {
		curOff += int64(8 + len(fr.encode(nil)))
		if fr.kind == frameEvict && evictFrame == nil {
			cp := fr
			evictFrame = &cp
			evictEnd = curOff
		}
		if fr.kind == frameLate {
			hasLate = true
		}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	require.NotNil(t, evictFrame)
	require.False(t, hasLate, "Evict must embed beyond-watermark associations inside frameEvict")
	require.Equal(t, []Position{{Seq: r2.Seq(), Index: 0}}, evictFrame.beyond)

	require.NoError(t, os.Truncate(logPath(dir), evictEnd))
	s2, rec, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s2.Stop()) })
	require.Empty(t, rec.Refeed, "both r1 and r2 must be dropped atomically by frameEvict")
}

func TestSameIDMultiInstanceInOneRecordDoesNotCrossSettle(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.ActiveLimit = 10
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)

	tidA := pcommon.TraceID{0xA1}
	tidB := pcommon.TraceID{0xB1}
	td := ptrace.NewTraces()
	for i, tid := range []pcommon.TraceID{tidA, tidB, tidA} {
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(tid)
		sp.SetSpanID(pcommon.SpanID{byte(i + 1)})
	}
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)
	assocs := []Assoc{{ID: tidA, Resource: 0}, {ID: tidB, Resource: 1}, {ID: tidA, Resource: 2}}

	r, err := s.Register(t.Context(), raw, assocs, time.Now(), nil)
	require.NoError(t, err)
	// Run 1 attaches all 3 associations and crashes before End.
	var pA, pB Pending
	s.Begin(r)
	s.Attach(&pA, r, 0)
	s.Attach(&pB, r, 1)
	s.Attach(&pA, r, 2)
	s.Flush()
	crash(s)

	// Run 2 opens (r.attachedThrough == 3), refeeds idx 0 (first A), drops it,
	// and crashes before touching idx 1 or idx 2.
	s2, rec2, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	require.Len(t, rec2.Refeed, 1)
	require.Equal(t, 3, rec2.Refeed[0].ProcessedPrefix)
	var pA1 Pending
	rr := rec2.Refeed[0].Record
	s2.Begin(rr)
	s2.Attach(&pA1, rr, 0)
	s2.Decide(&pA1, tidA, false)
	s2.Flush()
	crash(s2)

	// Run 3 must see idx 0 settled, while idx 1 (B) and idx 2 (second A) remain open.
	s3, rec3, err := Open(cfg, zap.NewNop(), &spanSink{spans: map[pcommon.SpanID]int{}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s3.Stop()) })
	require.Len(t, rec3.Refeed, 1)
	require.Equal(t, []int{1, 2}, rec3.Refeed[0].Assocs)
}

type mutatingPartialSink struct {
	mu      sync.Mutex
	calls   int
	gotAttr []string
	gotIDs  [][]pcommon.SpanID
}

func (*mutatingPartialSink) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: true}
}

func (s *mutatingPartialSink) ConsumeTraces(_ context.Context, td ptrace.Traces) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	var ids []pcommon.SpanID
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, sp := range ss.Spans().All() {
				ids = append(ids, sp.SpanID())
				val, _ := sp.Attributes().Get("secret")
				s.gotAttr = append(s.gotAttr, val.Str())
				// Simulate a downstream attributes(hash) processor mutating in-place.
				sp.Attributes().PutStr("secret", "hashed("+val.Str()+")")
			}
		}
	}
	s.gotIDs = append(s.gotIDs, ids)
	if s.calls == 1 {
		// Return only the 2nd span as failed (already mutated in-place).
		failed := ptrace.NewTraces()
		td.CopyTo(failed)
		failed.ResourceSpans().At(0).ScopeSpans().At(0).Spans().RemoveIf(func(sp ptrace.Span) bool {
			return sp.SpanID() == pcommon.SpanID{1}
		})
		return consumererror.NewTraces(errors.New("partial failure"), failed)
	}
	return nil
}

func TestPartialRetryReconstructsFromPristineStoredBytes(t *testing.T) {
	dir := t.TempDir()
	sink := &mutatingPartialSink{}
	s, _, err := Open(testConfig(dir), zap.NewNop(), sink)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	s.Start()

	tid := pcommon.TraceID{0x61}
	td := ptrace.NewTraces()
	spans := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	sp1 := spans.AppendEmpty()
	sp1.SetTraceID(tid)
	sp1.SetSpanID(pcommon.SpanID{1})
	sp1.Attributes().PutStr("secret", "raw-1")
	sp2 := spans.AppendEmpty()
	sp2.SetTraceID(tid)
	sp2.SetSpanID(pcommon.SpanID{2})
	sp2.Attributes().PutStr("secret", "raw-2")

	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)
	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)

	require.Eventually(t, func() bool {
		return s.Stats().Delivered == 1
	}, 5*time.Second, 10*time.Millisecond)

	sink.mu.Lock()
	defer sink.mu.Unlock()
	require.Equal(t, 2, sink.calls)
	// 1st call saw both spans; 2nd call retried ONLY span 2 with pristine "raw-2" (not "hashed(raw-2)").
	require.Equal(t, []pcommon.SpanID{{1}, {2}}, sink.gotIDs[0])
	require.Equal(t, []pcommon.SpanID{{2}}, sink.gotIDs[1])
	require.Equal(t, []string{"raw-1", "raw-2", "raw-2"}, sink.gotAttr)
}

type blockingSecondCallSink struct {
	calls atomic.Int32
}

func (*blockingSecondCallSink) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (s *blockingSecondCallSink) ConsumeTraces(ctx context.Context, _ ptrace.Traces) error {
	if s.calls.Add(1) == 1 {
		return errors.New("initial transient failure")
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestMaxDeliveryRetryDurationBoundsBlockingConsumer(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.MaxDeliveryRetryDuration = 120 * time.Millisecond
	s, _, err := Open(cfg, zap.NewNop(), &blockingSecondCallSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	s.Start()

	tid := pcommon.TraceID{0x91}
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(tid)
	sp.SetSpanID(pcommon.SpanID{0x91})
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)

	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)

	// Even though the 2nd ConsumeTraces call blocks waiting on ctx.Done(),
	// the retry deadline must cancel it and commit/drop the record promptly.
	require.Eventually(t, func() bool {
		st := s.Stats()
		return st.LiveRecords == 0 && st.Committed == 1 && st.DeliveryFailures > 0
	}, 3*time.Second, 10*time.Millisecond)
}

type blockingFirstCallSink struct{}

func (*blockingFirstCallSink) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (*blockingFirstCallSink) ConsumeTraces(ctx context.Context, _ ptrace.Traces) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestMaxDeliveryRetryDurationBoundsFirstBlockingCall(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.MaxDeliveryRetryDuration = 120 * time.Millisecond
	s, _, err := Open(cfg, zap.NewNop(), &blockingFirstCallSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	s.Start()

	tid := pcommon.TraceID{0x92}
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(tid)
	sp.SetSpanID(pcommon.SpanID{0x92})
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)

	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)

	// Even when the very first ConsumeTraces call blocks waiting on ctx.Done(),
	// MaxDeliveryRetryDuration must cancel it and commit/drop the record promptly.
	require.Eventually(t, func() bool {
		st := s.Stats()
		return st.LiveRecords == 0 && st.Committed == 1 && st.DeliveryFailures > 0
	}, 3*time.Second, 10*time.Millisecond)
}

type partialThenReadFailSink struct {
	mu          sync.Mutex
	calls       int
	gotIDs      [][]pcommon.SpanID
	onFirstFail func()
}

func (*partialThenReadFailSink) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (s *partialThenReadFailSink) ConsumeTraces(_ context.Context, td ptrace.Traces) error {
	s.mu.Lock()
	s.calls++
	call := s.calls
	var ids []pcommon.SpanID
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			ss := rs.ScopeSpans().At(j)
			for k := 0; k < ss.Spans().Len(); k++ {
				ids = append(ids, ss.Spans().At(k).SpanID())
			}
		}
	}
	s.gotIDs = append(s.gotIDs, ids)
	cb := s.onFirstFail
	s.mu.Unlock()

	if call == 1 {
		failed := ptrace.NewTraces()
		td.CopyTo(failed)
		failed.ResourceSpans().At(0).ScopeSpans().At(0).Spans().RemoveIf(func(sp ptrace.Span) bool {
			return sp.SpanID() == pcommon.SpanID{1}
		})
		if cb != nil {
			cb()
		}
		return consumererror.NewTraces(errors.New("partial failure"), failed)
	}
	return nil
}

func TestDeliveryReadFailurePreservesPartialKeysAndDeadline(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.SegmentBytes = 1
	cfg.ReadRetries = 3
	cfg.MaxDeliveryRetryDuration = 10 * time.Second

	segPath := segmentPath(dir, 1)
	tmpPath := segPath + ".hidden"
	var sink *partialThenReadFailSink
	sink = &partialThenReadFailSink{
		onFirstFail: func() {
			// Temporarily hide the sealed segment file so the retry readRecord
			// fails once, then restore it before readBackoff(1) retries.
			_ = os.Rename(segPath, tmpPath)
			time.AfterFunc(80*time.Millisecond, func() {
				_ = os.Rename(tmpPath, segPath)
			})
		},
	}

	s, _, err := Open(cfg, zap.NewNop(), sink)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	s.Start()

	tid := pcommon.TraceID{0x93}
	td := ptrace.NewTraces()
	ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	sp1 := ss.Spans().AppendEmpty()
	sp1.SetTraceID(tid)
	sp1.SetSpanID(pcommon.SpanID{1})
	sp2 := ss.Spans().AppendEmpty()
	sp2.SetTraceID(tid)
	sp2.SetSpanID(pcommon.SpanID{2})
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(t, err)

	r, err := s.Register(t.Context(), raw, []Assoc{{ID: tid}}, time.Now(), nil)
	require.NoError(t, err)
	// Register a second record so SegmentSize=1 seals segment 1 and closes its
	// write handle; subsequent reads open segPath by filename.
	_, err = s.Register(t.Context(), raw, []Assoc{{ID: pcommon.TraceID{0x94}}}, time.Now(), nil)
	require.NoError(t, err)

	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, tid, true)

	require.Eventually(t, func() bool {
		return s.Stats().Delivered == 1
	}, 5*time.Second, 10*time.Millisecond)

	sink.mu.Lock()
	defer sink.mu.Unlock()
	require.Equal(t, 2, sink.calls)
	require.Equal(t, []pcommon.SpanID{{1}, {2}}, sink.gotIDs[0])
	// Even after the transient read error re-queued the record, only span 2
	// must be retried (span 1 was already delivered).
	require.Equal(t, []pcommon.SpanID{{2}}, sink.gotIDs[1])
}
