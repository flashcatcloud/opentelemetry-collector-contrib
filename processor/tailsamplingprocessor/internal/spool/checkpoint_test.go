// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package spool

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"
)

func TestSnapshotIsolatedUntilEncoding(t *testing.T) {
	cfg := faultConfig(t.TempDir(), 1)
	cfg.ActiveLimit = 4
	cfg.SyncOnRotate = false
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Stop()) }()
	first := registerFaultRecord(t, s, 'A')
	second := registerFaultRecord(t, s, 'B')
	var pendingA, pendingB Pending
	s.Begin(first)
	s.Attach(&pendingA, first, 0)
	s.End(first)
	s.Begin(second)
	s.Attach(&pendingB, second, 0)
	s.mu.Lock()
	cut := s.snapshotLocked()
	s.mu.Unlock()

	// Advance the live sampler, remove the first record and its segment,
	// and replace the second record's pending state before encoding the cut.
	s.End(second)
	s.Decide(&pendingA, first.assocs[0].ID, false)
	s.Decide(&pendingB, second.assocs[0].ID, true)
	registerFaultRecord(t, s, 'C')
	path := filepath.Join(t.TempDir(), "cut")
	w, err := writeSnapshot(path, cut)
	require.NoError(t, err)
	require.NoError(t, w.f.Close())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var got []frame
	_, err = readLog(bytes.NewReader(data), func(f frame) error { got = append(got, f); return nil })
	require.NoError(t, err)
	require.Equal(t, []frame{
		{kind: frameHeader, seq: second.seq + 1},
		{kind: frameRecord, seq: first.seq, seg: first.seg.id, off: first.off, length: first.length, arrival: first.arrival, assocs: first.assocs},
		{kind: frameRecord, seq: second.seq, seg: second.seg.id, off: second.off, length: second.length, arrival: second.arrival, assocs: second.assocs},
		{kind: frameAttached, seq: second.seq, idx: 0},
		{kind: frameWatermark, seq: first.seq},
	}, got)
}

func TestSnapshotPreservesSequenceAfterLastSegmentRemoved(t *testing.T) {
	cfg := faultConfig(t.TempDir(), 1)
	cfg.SyncOnRotate = false
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	r := registerFaultRecord(t, s, 'X')
	var p Pending
	s.Begin(r)
	s.Attach(&p, r, 0)
	s.End(r)
	s.Decide(&p, r.assocs[0].ID, false)
	s.mu.Lock()
	err = s.rotate()
	s.mu.Unlock()
	require.NoError(t, err)
	require.NoFileExists(t, segmentPath(cfg.Directory, r.seg.id))
	s.cfg.CheckpointBytes = 1
	s.Flush()
	s.background.Wait()
	require.Greater(t, s.Stats().Checkpoints, uint64(1))
	crash(s)
	s, recovered, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Stop()) }()
	require.Empty(t, recovered.Refeed)
	require.Equal(t, r.seq+1, registerFaultRecord(t, s, 'Y').seq)
}

// Replay the very same tail on top of the installed checkpoint and the old
// WAL. Copy segment files after both logs have reached the same final cut.
func TestRuntimeCheckpointMatchesActiveWALAfterLegacyUpgrade(t *testing.T) {
	cfg := faultConfig(t.TempDir(), 1)
	cfg.ActiveLimit = 64
	cfg.SyncOnRotate = false
	header := binary.LittleEndian.AppendUint32([]byte{'H'}, 2)
	header = binary.LittleEndian.AppendUint64(header, 10)
	legacyID := pcommon.TraceID{'X'}
	memo := append([]byte{'M'}, legacyID[:]...)
	var legacy []byte
	for _, payload := range [][]byte{header, append(memo, 0)} {
		legacy = binary.LittleEndian.AppendUint32(legacy, uint32(len(payload)))
		legacy = binary.LittleEndian.AppendUint32(legacy, crc32.Checksum(payload, castagnoli))
		legacy = append(legacy, payload...)
	}
	require.NoError(t, os.WriteFile(logPath(cfg.Directory), legacy, 0o600))
	s, recovered, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	require.Equal(t, legacyID, recovered.Memo[0].ID)
	a := registerFaultRecord(t, s, 'A')
	require.Equal(t, uint64(10), a.seq)
	var pa, pb Pending
	s.Begin(a)
	s.Attach(&pa, a, 0)
	s.End(a)
	s.Decide(&pa, a.assocs[0].ID, true)
	b := registerFaultRecord(t, s, 'B')
	s.Begin(b)
	s.Attach(&pb, b, 0)
	s.End(b)
	s.Flush()
	crash(s)
	s, recovered, err = Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	require.Len(t, recovered.Refeed, 1)
	b = recovered.Refeed[0].Record
	require.Greater(t, s.processed, s.wm)

	// Capture a reference cut now and encode it only after live mutations.
	// The actual background checkpoint takes the same cut on Flush.
	cut := s.snapshotLocked()
	written, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	s.snapshotWritten = func(*logWriter) { close(written); <-release }
	s.cfg.CheckpointBytes = 1
	s.lastSnapshot = 0
	s.Flush()
	<-written
	var instance Pending
	s.Begin(b)
	s.Attach(&instance, b, 0)
	s.DecideWithEviction(&instance, b.assocs[0].ID, false, &legacyID)
	s.End(b)
	s.Evict(&Pending{}, b.assocs[0].ID)
	again := registerFaultRecord(t, s, 'B')
	s.Begin(again)
	s.Attach(&instance, again, 0)            // still open when the process dies
	unseen := registerFaultRecord(t, s, 'C') // acknowledged before Begin
	s.Flush()

	frozen := filepath.Join(t.TempDir(), "frozen")
	w, err := writeSnapshot(frozen, cut)
	require.NoError(t, err)
	require.NoError(t, w.f.Close())
	pre, err := os.ReadFile(frozen)
	require.NoError(t, err)
	tmp, err := os.ReadFile(logPath(cfg.Directory) + ".tmp")
	require.NoError(t, err)
	require.Equal(t, tmp, pre)
	var kinds []byte
	_, err = readLog(bytes.NewReader(pre), func(f frame) error { kinds = append(kinds, f.kind); return nil })
	require.NoError(t, err)
	require.Equal(t, "HTTLWPMM", string(kinds))

	old, err := os.ReadFile(logPath(cfg.Directory))
	require.NoError(t, err)
	unblock()
	s.background.Wait()
	crash(s)
	copyDir := t.TempDir()
	require.NoError(t, os.CopyFS(copyDir, os.DirFS(cfg.Directory)))
	require.NoError(t, os.WriteFile(logPath(copyDir), old, 0o600))
	originalDir := cfg.Directory
	for _, dir := range []string{copyDir, originalDir} {
		cfg.Directory = dir
		opened, got, err := Open(cfg, zap.NewNop(), &spanSink{})
		require.NoError(t, err)
		require.Equal(t, unseen.seq+1, opened.nextSeq)
		require.Len(t, got.Memo, 1)
		require.Equal(t, a.assocs[0].ID, got.Memo[0].ID)
		require.True(t, got.Memo[0].Keep)
		require.Equal(t, Position{Seq: a.seq}, got.Memo[0].Enter)
		require.Len(t, got.Refeed, 2)
		for i, r := range got.Refeed {
			require.Equal(t, []int{0}, r.Assocs)
			require.Equal(t, again.seq+uint64(i), r.Record.Seq())
			require.Equal(t, []int{1, 0}[i], r.ProcessedPrefix)
		}
		states, _ := snapshot(opened)
		require.Equal(t, map[uint64][]assocState{a.seq: {kept}, again.seq: {unsettled}, unseen.seq: {unsettled}}, states)
		require.NoError(t, opened.Stop())
	}
}

func TestCheckpointTailLimitBackpressure(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.CheckpointBytes = 1024
	s, _, err := Open(cfg, zap.NewNop(), &spanSink{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Stop()) })

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	s.snapshotWritten = func(*logWriter) {
		once.Do(func() {
			close(entered)
			<-release
		})
	}

	// Drive WAL growth past CheckpointBytes so background checkpoint starts and pauses.
	for i := byte(1); i <= 40; i++ {
		r := registerFaultRecord(t, s, i)
		s.Begin(r)
		s.End(r)
		select {
		case <-entered:
			goto paused
		default:
		}
	}
	<-entered
paused:
	// Simulate a slow disk causing s.log.tail to reach the backpressure threshold.
	s.mu.Lock()
	s.log.tail = make([]byte, max(s.cfg.CheckpointBytes, 64<<20))
	s.mu.Unlock()

	_, err = s.Register(t.Context(), []byte("x"), nil, time.Now(), nil)
	require.ErrorIs(t, err, ErrBackpressure)

	close(release)
	s.background.Wait()
	// After checkpoint finishes, registration resumes normally.
	_, err = s.Register(t.Context(), []byte("x"), nil, time.Now(), nil)
	require.NoError(t, err)
}
