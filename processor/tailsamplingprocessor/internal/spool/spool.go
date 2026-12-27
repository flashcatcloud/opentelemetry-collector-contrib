// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package spool keeps serialized OTLP trace requests on disk while the tail
// sampling processor decides, and delivers the kept spans from them.
//
// Each request is appended once to a segment file and registered in a log
// before it is acknowledged. A record associates the request with every trace
// it contains. The processor settles each association as keep or drop; once a
// record has no open association its kept spans are read back and handed to
// the next consumer, after which the record is committed and its segment
// space can be reclaimed.
package spool // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"
)

// Config controls the on-disk layout and delivery limits.
type Config struct {
	Directory string
	// SegmentBytes is the size after which a new segment file is started.
	SegmentBytes int64
	// CheckpointBytes is the log size that triggers a compacting checkpoint.
	CheckpointBytes int64
	// SyncOnRotate fsyncs a segment when it is sealed.
	SyncOnRotate bool
	// MaxInflightRecords bounds records handed to the next consumer but not
	// yet committed, which bounds redelivery after a process kill.
	MaxInflightRecords int
	// MaxInflightBytes bounds the stored bytes of those records.
	MaxInflightBytes int64
	// KeepMemo and DropMemo bound the keep and drop decisions restored after
	// a restart.
	KeepMemo int
	DropMemo int
	// Non-nil key functions identify sides using a tracked built-in cache.
	KeepCacheKey, DropCacheKey func(pcommon.TraceID) uint64
	// ActiveLimit bounds uncached decisions together with pending instances.
	ActiveLimit            uint64
	KeepActive, DropActive bool
	BlockOnOverflow        bool

	// MaxUnprocessed makes Register wait, before writing anything, while
	// that many records wait for the processor. Zero means no limit.
	MaxUnprocessed int
	// MinFreeDisk rejects new requests while the directory's file system has
	// less free space. Zero disables the check.
	MinFreeDisk int64
	// MaxDiskBytes bounds total on-disk segment bytes held by the spool.
	// Zero disables the cap.
	MaxDiskBytes int64
	// MinDeadlineRemaining rejects requests whose deadline is closer, as the
	// response may not reach the client in time.
	MinDeadlineRemaining time.Duration
	// ReadRetries is how many times a record that failed to read is read
	// again, with a growing delay, before it is released with its spans
	// dropped. A record that does not decode is released at once.
	ReadRetries int
	// MaxDeliveryRetryDuration bounds how long a single ready record retries
	// transient downstream delivery errors before it is dropped and committed
	// so poison-pill batches cannot permanently wedge delivery workers.
	// Zero disables the time bound.
	MaxDeliveryRetryDuration time.Duration
	// OnFatal, if set, is invoked asynchronously instead of os.Exit(1) when
	// an unrecoverable WAL or storage persistence failure occurs. The spool
	// enters a halted state that rejects new writes and skips WAL flushes or
	// segment removals during Stop so disk state remains replayable.
	OnFatal func(error)
}

func (cfg Config) cacheKey(keep bool) func(pcommon.TraceID) uint64 {
	if keep {
		return cfg.KeepCacheKey
	}
	return cfg.DropCacheKey
}

// ErrBackpressure is returned by Register while the disk is short of free
// space. The request was not registered and may be retried.
var ErrBackpressure = errors.New("tail spool is over its limits")

// ErrRecordTooLarge is wrapped in a permanent consumer error when a single
// request can never fit in the spool regardless of backlog or retries.
var ErrRecordTooLarge = errors.New("tail spool record exceeds maximum size")

type assocState uint8

const (
	// unsettled associations have not been processed by the sampler yet.
	unsettled assocState = iota
	// pending associations belong to an undecided trace instance.
	pending
	kept
	dropped
)

// Assoc identifies the spans of one trace within one ResourceSpans of a
// request. Each is settled separately, as the processor may handle them as
// different instances of the trace.
type Assoc struct {
	ID       pcommon.TraceID
	Resource uint32
}

// Record is a registered request.
type Record struct {
	attachedThrough int // exclusive association index reached by the sampler
	seq             uint64
	seg             *segment
	off             int64
	length          uint32
	arrival         int64
	assocs          []Assoc
	state           []assocState
	open            int
	keeps           int
	done            bool
	readFailures    int
	// delivery preserves retry deadline and partial-failure span keys across
	// transient read retries for a ready record owned by a single delivery
	// worker; nil in steady state and cleared on release.
	delivery *deliveryRetryState
	// payload is what the processor passed to Register, kept until the
	// record is processed.
	payload any
}

// Seq returns the record's sequence number.
func (r *Record) Seq() uint64 { return r.seq }

// Assocs returns the record's read-only associations. Checkpoints may read
// this slice concurrently.
func (r *Record) Assocs() []Assoc { return r.assocs }

// Arrival returns when the request was registered.
func (r *Record) Arrival() time.Time { return time.Unix(0, r.arrival) }

type assocRef struct {
	rec *Record
	idx int
}

// Pending holds the associations attached to one undecided instance of a
// trace. The processor keeps one with each instance and passes it to Attach,
// Decide and Evict, which use it under the spool's lock. The zero value is
// empty.
type Pending struct {
	refs []assocRef
}

// Spool is safe for concurrent use. Register is called by receivers; Attach,
// Inherit, Decide, Evict and Processed are called by the processor's loop.
type Spool struct {
	cfg    Config
	logger *zap.Logger
	next   consumer.Traces
	// lock keeps another process from opening the same directory.
	lock *os.File

	mu      sync.Mutex
	log     *logWriter
	segs    map[uint32]*segment
	active  *segment
	records map[uint64]*Record
	nextSeq uint64
	wm      uint64
	// processed also includes the historical prefix still being rebuilt after Open.
	processed uint64
	// pendingTraces counts the instances holding associations.
	pendingTraces int
	memo          *memo

	// unprocessed holds registered records in sequence order until the
	// processor begins them; wake signals that it is not empty. room holds
	// a token for each of them and for each Register writing one, and is nil
	// without MaxUnprocessed.
	unprocessed       []*Record
	room              chan struct{}
	wake              chan struct{}
	diskBytes         int64
	diskLimitLogLast  time.Time
	diskLimitDropped  uint64
	diskLimitRejected uint64
	deliveryLogLast   time.Time
	deliveryLogSuppr  uint64
	freeDisk          int64
	freeDiskChecked   time.Time

	// checkpointing is set while a checkpoint is written outside the lock;
	// lastSnapshot is the size of the last one written.
	checkpointing bool
	lastSnapshot  int64
	// background tracks checkpoint and segment sync goroutines.
	background sync.WaitGroup
	// writing tracks Register calls writing a request outside the lock.
	writing sync.WaitGroup

	ready       []*Record
	readyCond   *sync.Cond
	retryTimers map[*time.Timer]struct{}
	stopping    bool
	fatalErr    error
	stopped     chan struct{}
	stopCtx     context.Context
	stopCancel  context.CancelFunc
	workers     sync.WaitGroup
	inflight    int64
	stats       Stats

	// readAt reads stored request bytes; tests replace it to inject faults.
	readAt func(seg *segment, buf []byte, off int64) (int, error)
	// writeAt writes request bytes into reserved segment space.
	writeAt func(seg *segment, buf []byte, off int64) (int, error)
	// freeDiskFn checks available bytes on the spool directory's filesystem.
	freeDiskFn func(dir string) (int64, error)
	// snapshotWritten, if set, runs after a checkpoint's snapshot is written
	// and before it replaces the log; tests use it to hold the checkpoint.
	snapshotWritten func(*logWriter)
}

// Stats are cumulative counters exposed for tests and benchmarks.
type Stats struct {
	Registered       uint64
	RegisteredBytes  uint64
	Committed        uint64
	Delivered        uint64
	DeliveredSpans   uint64
	Redelivered      uint64
	DeliveryFailures uint64
	// ReadFailures counts failed reads of stored requests.
	ReadFailures uint64
	// ReleasedUnreadable counts records given up on because they could not
	// be read.
	ReleasedUnreadable      uint64
	ReleasedUnreadableBytes uint64
	// RejectedExpired and RejectedBackpressure count requests refused before
	// they were written.
	RejectedExpired      uint64
	RejectedBackpressure uint64
	// DroppedBacklog and DroppedBacklogBytes count ready records dropped when
	// MaxDiskBytes is exceeded.
	DroppedBacklog      uint64
	DroppedBacklogBytes uint64
	Evicted             uint64
	Checkpoints         uint64
	LiveRecords         int
	LiveSegments        int
	DiskBytes           int64
	PendingTraces       int
	ReadyRecords        int
	RetryingRecords     int
	UnprocessedRecords  int
}

// ErrStopped is returned when an operation is aborted because the spool is stopping.
var ErrStopped = errors.New("tail spool is stopped")

// StopDone returns a channel that is closed once BeginStop or Stop is called.
func (s *Spool) StopDone() <-chan struct{} {
	return s.stopCtx.Done()
}

// BeginStop cancels in-flight delivery and recovery retry waits without
// closing files yet, allowing the processor loop to drain before Stop.
func (s *Spool) BeginStop() {
	s.mu.Lock()
	if s.stopCancel != nil {
		s.stopCancel()
	}
	if s.readyCond != nil {
		s.readyCond.Broadcast()
	}
	s.mu.Unlock()
}

// fatalLocked terminates or halts the spool before any deferred unlock or
// segment cleanup. A failed persistence operation can leave memory ahead of
// the replayable log.
func (s *Spool) fatalLocked(op, path string, err error, fields ...zap.Field) {
	fields = append(fields, zap.String("operation", op), zap.String("path", path), zap.Error(err))
	s.logger.Error("Fatal tail spool storage failure", fields...)
	_ = s.logger.Sync()
	if s.cfg.OnFatal == nil {
		os.Exit(1)
	}
	if s.fatalErr != nil {
		return
	}
	s.fatalErr = fmt.Errorf("tail spool %s (%s): %w", op, path, err)
	if !s.stopping {
		close(s.stopped)
	}
	s.stopping = true
	if s.stopCancel != nil {
		s.stopCancel()
	}
	for t := range s.retryTimers {
		t.Stop()
	}
	if s.readyCond != nil {
		s.readyCond.Broadcast()
	}
	go s.cfg.OnFatal(s.fatalErr)
}

// Admission holds a reserved queue slot obtained from Admit before the caller
// marshals or evaluates a request. Callers must pass it to RegisterAdmitted or
// call Release on early return.
type Admission struct {
	spool *Spool
	held  bool
}

// Release returns the reserved queue slot if it was not consumed by
// RegisterAdmitted.
func (a *Admission) Release() {
	if a == nil || !a.held {
		return
	}
	a.held = false
	a.spool.mu.Lock()
	a.spool.freeRoomLocked()
	a.spool.mu.Unlock()
}

// Admit acquires a queue slot and checks cheap admission gates (stopping,
// deadline, checkpoint tail limit, free disk space) before the caller
// serializes or mutates a request.
func (s *Spool) Admit(ctx context.Context) (*Admission, error) {
	if err := s.waitForRoom(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.fatalErr != nil {
		err := s.fatalErr
		s.freeRoomLocked()
		s.mu.Unlock()
		return nil, err
	}
	if s.stopping {
		s.freeRoomLocked()
		s.mu.Unlock()
		return nil, ErrStopped
	}
	if err := s.admitLocked(ctx); err != nil {
		s.freeRoomLocked()
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Unlock()
	return &Admission{spool: s, held: true}, nil
}

// CheckSize rejects a single serialized request that can never fit within the
// spool's hard size limits (uint32 record length or configured max_disk_bytes).
func (s *Spool) CheckSize(rawLen int) error {
	if uint64(rawLen) > math.MaxUint32 {
		return consumererror.NewPermanent(fmt.Errorf("%w: tail spool record too large: %d bytes", ErrRecordTooLarge, rawLen))
	}
	if s.cfg.MaxDiskBytes > 0 && int64(rawLen) > s.cfg.MaxDiskBytes {
		s.mu.Lock()
		s.stats.RejectedBackpressure++
		s.diskLimitRejected++
		s.maybeLogDiskLimitLocked("Tail spool request exceeds max_disk_bytes, rejecting", int64(rawLen), 0, 0, 0)
		s.mu.Unlock()
		return consumererror.NewPermanent(fmt.Errorf("%w: request %d bytes exceeds max_disk_bytes %d", ErrRecordTooLarge, rawLen, s.cfg.MaxDiskBytes))
	}
	return nil
}

// RegisterAdmitted registers a request using a queue slot previously acquired
// via Admit. It always takes ownership of adm (releasing the slot on failure).
func (s *Spool) RegisterAdmitted(ctx context.Context, adm *Admission, raw []byte, assocs []Assoc, arrival time.Time, payload any) (*Record, error) {
	if adm == nil || !adm.held || adm.spool != s {
		return s.Register(ctx, raw, assocs, arrival, payload)
	}
	adm.held = false
	if err := s.checkRecordLimits(raw, assocs); err != nil {
		s.mu.Lock()
		s.freeRoomLocked()
		s.mu.Unlock()
		return nil, err
	}
	return s.registerWithRoom(ctx, raw, assocs, arrival, payload)
}

func (*Spool) checkRecordLimits(raw []byte, assocs []Assoc) error {
	if uint64(len(raw)) > math.MaxUint32 {
		return consumererror.NewPermanent(fmt.Errorf("%w: tail spool record too large: %d bytes", ErrRecordTooLarge, len(raw)))
	}
	// Ensure the WAL frameRecord encoding (header + 20 bytes per assoc) fits within maxWALFrameBytes.
	if int64(len(assocs)) > (maxWALFrameBytes-64)/20 {
		return consumererror.NewPermanent(fmt.Errorf("%w: tail spool record has too many associations: %d", ErrRecordTooLarge, len(assocs)))
	}
	return nil
}

// Register waits until fewer than MaxUnprocessed records wait for the
// processor, appends raw and registers its associations, then queues the
// record for the processor with payload, which Next returns. The request may
// be acknowledged once Register returns without error; it returns ctx's error
// without writing anything if ctx is done by the time the record would be
// written.
//
// The bytes are written outside the lock into space reserved for them, so
// the processor is not held up by the write. Records are numbered once
// written, in the order they are registered in the log. On success the spool
// retains assocs; the caller must not modify its elements.
func (s *Spool) Register(ctx context.Context, raw []byte, assocs []Assoc, arrival time.Time, payload any) (*Record, error) {
	if err := s.checkRecordLimits(raw, assocs); err != nil {
		return nil, err
	}
	if err := s.waitForRoom(ctx); err != nil {
		return nil, err
	}
	return s.registerWithRoom(ctx, raw, assocs, arrival, payload)
}

func (s *Spool) registerWithRoom(ctx context.Context, raw []byte, assocs []Assoc, arrival time.Time, payload any) (*Record, error) {
	s.mu.Lock()
	seg, off, err := s.reserveLocked(ctx, int64(len(raw)))
	if err != nil {
		s.freeRoomLocked()
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Unlock()

	n, err := s.writeAt(seg, raw, off)
	if err == nil && n != len(raw) {
		err = fmt.Errorf("short write of %d/%d bytes", n, len(raw))
	}

	state := make([]assocState, len(assocs))
	queued := false
	s.mu.Lock()
	defer func() {
		if !queued {
			s.freeRoomLocked()
		}
		s.wroteLocked(seg)
		s.mu.Unlock()
		if queued {
			// Poked once the lock is free, the processor need not wait for it.
			s.poke()
		}
	}()
	if err != nil {
		s.logger.Warn("Failed to write tail spool segment, rejecting request",
			zap.Uint32("segment", seg.id), zap.Int64("offset", off), zap.Error(err))
		return nil, fmt.Errorf("write tail spool segment: %w", err)
	}
	if s.fatalErr != nil {
		return nil, s.fatalErr
	}
	if s.stopping {
		return nil, ErrStopped
	}
	r := &Record{
		seq: s.nextSeq, seg: seg, off: off, length: uint32(len(raw)), arrival: arrival.UnixNano(),
		assocs: assocs, state: state, open: len(assocs),
	}
	s.nextSeq++
	if err := s.appendLogLocked(&frame{kind: frameRecord, seq: r.seq, seg: seg.id, off: off, length: r.length, arrival: r.arrival, assocs: assocs}); err != nil {
		s.fatalLocked("append registration", logPath(s.cfg.Directory), err, zap.Uint64("seq", r.seq))
		return nil, s.fatalErr
	}
	if err := s.flushLogLocked(); err != nil {
		s.fatalLocked("flush registration", logPath(s.cfg.Directory), err, zap.Uint64("seq", r.seq))
		return nil, s.fatalErr
	}
	seg.refs++
	s.records[r.seq] = r
	s.stats.Registered++
	s.stats.RegisteredBytes += uint64(len(raw))
	if r.open == 0 {
		s.finishLocked(r)
	} else {
		r.payload = payload
		s.unprocessed = append(s.unprocessed, r)
		queued = true
	}
	s.maybeCheckpointLocked()
	return r, nil
}

// reserveLocked checks that a request of n bytes may be written and
// reserves space for it in the active segment.
func (s *Spool) reserveLocked(ctx context.Context, n int64) (*segment, int64, error) {
	if s.fatalErr != nil {
		return nil, 0, s.fatalErr
	}
	if s.stopping {
		return nil, 0, ErrStopped
	}
	if err := s.admitLocked(ctx); err != nil {
		return nil, 0, err
	}
	if s.cfg.MaxDiskBytes > 0 && s.diskBytes+n > s.cfg.MaxDiskBytes {
		if err := s.evictReadyForDiskLocked(n); err != nil {
			return nil, 0, err
		}
		if err := s.checkDeadlineLocked(ctx); err != nil {
			return nil, 0, err
		}
	}
	if s.active.size > 0 && s.active.size+n > s.cfg.SegmentBytes {
		if err := s.rotate(); err != nil {
			s.logger.Warn("Failed to rotate tail spool segment, rejecting request",
				zap.Uint32("segment", s.active.id), zap.Error(err))
			return nil, 0, fmt.Errorf("rotate tail spool segment: %w", err)
		}
		if err := s.checkDeadlineLocked(ctx); err != nil {
			return nil, 0, err
		}
	}
	seg := s.active
	off := seg.size
	seg.size += n
	s.diskBytes += n
	seg.writers++
	s.writing.Add(1)
	return seg, off, nil
}

// evictReadyForDiskLocked drops the oldest reclaimable segments' ready backlog
// records until total segment bytes fit within MaxDiskBytes, logging a
// throttled error for visibility. Segments pinned by in-flight delivery
// workers, pending traces, active writers, or background fsync are skipped so
// ready records are never dropped without actually reclaiming disk space.
func (s *Spool) evictReadyForDiskLocked(incoming int64) error {
	// Never wipe ready backlog for a single request that can never fit.
	if incoming > s.cfg.MaxDiskBytes {
		s.stats.RejectedBackpressure++
		s.diskLimitRejected++
		s.maybeLogDiskLimitLocked("Tail spool request exceeds max_disk_bytes, rejecting", incoming, 0, 0, 0)
		return consumererror.NewPermanent(fmt.Errorf("%w: request %d bytes exceeds max_disk_bytes %d", ErrRecordTooLarge, incoming, s.cfg.MaxDiskBytes))
	}
	// Retry removing any previously unreferenced sealed segments whose earlier
	// os.Remove failed before dropping ready backlog.
	for _, seg := range s.segs {
		if seg != s.active && seg.refs == 0 && seg.writers == 0 && !seg.syncing {
			s.removeSegmentLocked(seg)
			if s.fatalErr != nil {
				return s.fatalErr
			}
		}
	}
	if s.diskBytes+incoming <= s.cfg.MaxDiskBytes {
		return nil
	}

	// If the active segment already has zero live references and no active
	// writers, rotate it first so it is reclaimed before dropping ready data.
	if s.active.size > 0 && s.active.refs == 0 && s.active.writers == 0 {
		if err := s.rotate(); err != nil {
			s.logger.Warn("Failed to rotate unreferenced active segment", zap.Uint32("segment", s.active.id), zap.Error(err))
		}
		if s.fatalErr != nil {
			return s.fatalErr
		}
		if s.diskBytes+incoming <= s.cfg.MaxDiskBytes {
			return nil
		}
	}

	// Count ready records per segment to identify which segments can actually
	// be freed (all refs are in s.ready, no active writers, not syncing).
	readyBySeg := make(map[*segment]int)
	for _, r := range s.ready {
		readyBySeg[r.seg]++
	}
	var reclaimableSegs []*segment
	var totalReclaimable int64
	for seg, cnt := range readyBySeg {
		if cnt == seg.refs && seg.writers == 0 && !seg.syncing {
			reclaimableSegs = append(reclaimableSegs, seg)
			totalReclaimable += seg.size
		}
	}
	if s.diskBytes-totalReclaimable+incoming > s.cfg.MaxDiskBytes {
		s.stats.RejectedBackpressure++
		s.diskLimitRejected++
		s.maybeLogDiskLimitLocked("Tail spool disk limit exceeded with insufficient reclaimable ready backlog, rejecting request",
			incoming, 0, 0, 0)
		return fmt.Errorf("%w: max disk bytes", ErrBackpressure)
	}

	// Select the oldest reclaimable segments needed to fit incoming.
	sort.Slice(reclaimableSegs, func(i, j int) bool { return reclaimableSegs[i].id < reclaimableSegs[j].id })
	need := s.diskBytes + incoming - s.cfg.MaxDiskBytes
	dropSegs := make(map[*segment]struct{})
	var planned int64
	for _, seg := range reclaimableSegs {
		if planned >= need {
			break
		}
		dropSegs[seg] = struct{}{}
		planned += seg.size
	}

	// If the active segment is among dropSegs, create its replacement BEFORE
	// committing/dropping any ready records so a rotation failure (e.g. ENOSPC
	// or inode exhaustion) preserves the acknowledged backlog intact.
	if _, droppingActive := dropSegs[s.active]; droppingActive {
		if err := s.rotateForEvictionLocked(); err != nil {
			s.logger.Warn("Failed to rotate active segment before eviction, preserving ready backlog",
				zap.Uint32("segment", s.active.id), zap.Error(err))
			s.stats.RejectedBackpressure++
			s.diskLimitRejected++
			s.maybeLogDiskLimitLocked("Tail spool disk limit exceeded and active segment rotation failed, rejecting request",
				incoming, 0, 0, 0)
			return fmt.Errorf("%w: max disk bytes", ErrBackpressure)
		}
	}

	beforeBytes := s.diskBytes
	var droppedRecs uint64
	var firstSeq, lastSeq uint64
	keptReady := s.ready[:0]
	for i, r := range s.ready {
		if _, drop := dropSegs[r.seg]; !drop {
			keptReady = append(keptReady, r)
			continue
		}
		if firstSeq == 0 {
			firstSeq = r.seq
		}
		lastSeq = r.seq
		droppedRecs++
		s.stats.DroppedBacklog++
		s.stats.DroppedBacklogBytes += uint64(r.length)
		s.diskLimitDropped++
		s.appendLocked(&frame{kind: frameCommit, seq: r.seq})
		if s.fatalErr != nil {
			keptReady = append(keptReady, s.ready[i:]...)
			s.ready = keptReady
			return s.fatalErr
		}
		s.releaseLocked(r)
		if s.fatalErr != nil {
			keptReady = append(keptReady, s.ready[i+1:]...)
			s.ready = keptReady
			return s.fatalErr
		}
	}
	for i := len(keptReady); i < len(s.ready); i++ {
		s.ready[i] = nil
	}
	if len(keptReady) == 0 {
		s.ready = nil
	} else {
		s.ready = keptReady
	}
	if droppedRecs > 0 {
		if len(s.ready) > 0 {
			s.readyCond.Broadcast()
		}
		s.maybeLogDiskLimitLocked("Tail spool disk limit exceeded, dropped oldest ready backlog records",
			incoming, beforeBytes-s.diskBytes, firstSeq, lastSeq)
	}
	if s.diskBytes+incoming > s.cfg.MaxDiskBytes {
		s.stats.RejectedBackpressure++
		s.diskLimitRejected++
		s.maybeLogDiskLimitLocked("Tail spool disk limit exceeded after backlog eviction, rejecting request",
			incoming, 0, 0, 0)
		return fmt.Errorf("%w: max disk bytes", ErrBackpressure)
	}
	return nil
}

const diskLimitLogInterval = 5 * time.Second

func (s *Spool) maybeLogDiskLimitLocked(msg string, incoming, reclaimed int64, firstSeq, lastSeq uint64) {
	now := time.Now()
	if !s.diskLimitLogLast.IsZero() && now.Sub(s.diskLimitLogLast) < diskLimitLogInterval {
		return
	}
	s.diskLimitLogLast = now
	dropped := s.diskLimitDropped
	rejected := s.diskLimitRejected
	s.diskLimitDropped = 0
	s.diskLimitRejected = 0
	s.logger.Error(msg,
		zap.Uint64("dropped_records_since_last_log", dropped),
		zap.Uint64("rejected_requests_since_last_log", rejected),
		zap.Uint64("first_seq", firstSeq),
		zap.Uint64("last_seq", lastSeq),
		zap.Int64("reclaimed_bytes", reclaimed),
		zap.Int64("incoming_bytes", incoming),
		zap.Int64("disk_bytes", s.diskBytes),
		zap.Int64("max_disk_bytes", s.cfg.MaxDiskBytes))
}

// wroteLocked ends a write reserved by reserveLocked.
func (s *Spool) wroteLocked(seg *segment) {
	seg.writers--
	s.writing.Done()
	if seg != s.active {
		s.sealedLocked(seg)
	}
}

// waitForRoom takes a token of room, waiting while it is full, as the
// in-memory processor makes the client wait while its work channel is.
func (s *Spool) waitForRoom(ctx context.Context) error {
	if s.room == nil {
		return nil
	}
	select {
	case s.room <- struct{}{}:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		s.stats.RejectedExpired++
		s.mu.Unlock()
		return ctx.Err()
	case <-s.stopped:
		return ErrStopped
	}
}

func (s *Spool) freeRoomLocked() {
	if s.room != nil {
		<-s.room
	}
}

// admitLocked refuses a request that expired or finds the disk short of
// space, before anything is written.
func (s *Spool) admitLocked(ctx context.Context) error {
	if err := s.checkDeadlineLocked(ctx); err != nil {
		return err
	}
	if s.checkpointing && int64(len(s.log.tail)) >= max(s.cfg.CheckpointBytes, 64<<20) {
		s.stats.RejectedBackpressure++
		return fmt.Errorf("%w: checkpoint tail limit", ErrBackpressure)
	}
	if s.cfg.MinFreeDisk > 0 && s.freeDiskLocked() < s.cfg.MinFreeDisk {
		s.stats.RejectedBackpressure++
		return fmt.Errorf("%w: free disk space", ErrBackpressure)
	}
	return nil
}

func (s *Spool) checkDeadlineLocked(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		s.stats.RejectedExpired++
		return err
	}
	if d, ok := ctx.Deadline(); ok && time.Until(d) < s.cfg.MinDeadlineRemaining {
		s.stats.RejectedExpired++
		return fmt.Errorf("%w: less than %v left", context.DeadlineExceeded, s.cfg.MinDeadlineRemaining)
	}
	return nil
}

// freeDiskLocked returns the free space of the directory's file system,
// refreshed at most once a second. Errors fail closed by returning 0.
func (s *Spool) freeDiskLocked() int64 {
	if now := time.Now(); now.Sub(s.freeDiskChecked) >= time.Second {
		s.freeDiskChecked = now
		free, err := s.freeDiskFn(s.cfg.Directory)
		if err != nil {
			if s.freeDisk >= 0 {
				s.logger.Warn("Failed to check free disk space of the tail spool", zap.Error(err))
			}
			s.freeDisk = -1
		} else {
			s.freeDisk = free
		}
	}
	if s.freeDisk < 0 {
		return 0
	}
	return s.freeDisk
}

// Wake receives a value when records may be waiting for Next.
func (s *Spool) Wake() <-chan struct{} { return s.wake }

// Poke makes Wake ready, so a processor that postponed a record retries it.
func (s *Spool) Poke() { s.poke() }

func (s *Spool) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Next returns the oldest record not yet begun and the payload passed to
// Register. The record stays queued until Begin.
func (s *Spool) Next() (*Record, any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.unprocessed) == 0 {
		return nil, nil, false
	}
	r := s.unprocessed[0]
	return r, r.payload, true
}

// Attach adds the record's association i to the trace's pending instance p.
func (s *Spool) Attach(p *Pending, r *Record, i int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attachLocked(p, r, i)
	if s.cfg.ActiveLimit > 0 && r.seq > s.processed && i >= r.attachedThrough {
		r.attachedThrough = i + 1
		s.appendLocked(&frame{kind: frameAttached, seq: r.seq, idx: uint32(i)})
	}
}

func (s *Spool) attachLocked(p *Pending, r *Record, i int) {
	if r.state[i] != unsettled {
		return
	}
	r.state[i] = pending
	if len(p.refs) == 0 {
		s.pendingTraces++
	}
	p.refs = append(p.refs, assocRef{rec: r, idx: i})
}

// Inherit settles the record's association i by a decision made earlier for
// the trace.
func (s *Spool) Inherit(r *Record, i int, keep bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fatalErr != nil || r.state[i] != unsettled {
		return
	}
	s.appendLocked(&frame{kind: frameLate, seq: r.seq, idx: uint32(i), keep: keep})
	if s.fatalErr != nil {
		return
	}
	s.settleLocked(r, i, keep)
}

// Decide settles every association of the trace's pending instance p.
func (s *Spool) Decide(p *Pending, id pcommon.TraceID, keep bool) {
	s.DecideWithEviction(p, id, keep, nil)
}

// DecideWithEviction records the decision and cache replacement in one frame.
func (s *Spool) DecideWithEviction(p *Pending, id pcommon.TraceID, keep bool, displaced *pcommon.TraceID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fatalErr != nil || len(p.refs) == 0 {
		return
	}
	kind := byte(frameDrop)
	if keep {
		kind = frameKeep
	}
	first := p.refs[0]
	enter := Position{first.rec.seq, uint32(first.idx)}
	// Get/Put-only caches use FIFO in the WAL mirror. Persist that victim
	// too: the next Open may use a different cache capacity.
	if displaced == nil && s.cfg.cacheKey(keep) == nil {
		idx := side(keep)
		order := s.memo.order[idx]
		existing := s.memo.byID[id]
		grows := existing == nil || existing.Value.(memoEntry).Keep != keep
		if grows && s.memo.capacity[idx] > 0 && order.Len() >= s.memo.capacity[idx] {
			victim := order.Front().Value.(memoEntry).ID
			displaced = &victim
		}
	}
	// Embed any beyond-watermark associations of p directly in the single
	// CRC-protected decision frame so replay settles both <= wm and > wm
	// associations atomically even if the WAL is truncated after any frame.
	beyond := s.beyondWatermarkLocked(p)
	s.appendLocked(&frame{kind: kind, seq: s.wm, id: id, enter: enter, displaced: displaced, beyond: beyond})
	if s.fatalErr != nil {
		return
	}
	s.memo.replace(id, keep, enter, displaced)
	s.settlePendingLocked(p, keep)
}

// Evict ends the trace's instance p without a decision; its pending spans
// are dropped, as the in-memory processor does when it removes a trace for
// capacity, and a decision it still held is forgotten.
func (s *Spool) Evict(p *Pending, id pcommon.TraceID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fatalErr != nil {
		return
	}
	// Embed any beyond-watermark associations of p directly in the single
	// CRC-protected eviction frame so eviction is atomic across WAL truncation.
	beyond := s.beyondWatermarkLocked(p)
	s.appendLocked(&frame{kind: frameEvict, seq: s.wm, id: id, beyond: beyond})
	if s.fatalErr != nil {
		return
	}
	s.memo.remove(id)
	s.stats.Evicted++
	s.settlePendingLocked(p, false)
}

// beyondWatermarkLocked collects the associations attached in records beyond
// the watermark, which replay does not attach by watermark sweep.
func (s *Spool) beyondWatermarkLocked(p *Pending) []Position {
	var beyond []Position
	for _, ref := range p.refs {
		if ref.rec.seq > s.wm {
			beyond = append(beyond, Position{Seq: ref.rec.seq, Index: uint32(ref.idx)})
		}
	}
	return beyond
}

// Begin marks r as the record whose fragments the processor is handling.
// Records must be processed in sequence order. Decision frames carry the
// watermark of fully processed records, and replay attaches their unsettled
// associations to the pending instance of each trace.
func (s *Spool) Begin(r *Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wm = max(s.wm, r.seq-1)
	s.dequeueLocked(r)
}

// dequeueLocked removes r from the head of the unprocessed queue.
func (s *Spool) dequeueLocked(r *Record) {
	if len(s.unprocessed) == 0 || s.unprocessed[0] != r {
		return
	}
	s.unprocessed[0] = nil
	s.unprocessed = s.unprocessed[1:]
	r.payload = nil
	s.freeRoomLocked()
	if len(s.unprocessed) > 0 {
		s.poke()
	}
}

// End marks every fragment of r as processed.
func (s *Spool) End(r *Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wm = max(s.wm, r.seq)
	if s.cfg.ActiveLimit > 0 && r.open > 0 && r.seq > s.processed {
		// A complete T alone is not proof that this request entered the table.
		s.appendLocked(&frame{kind: frameProcessed, seq: r.seq})
		s.processed = r.seq
	}
}

// Flush writes buffered log frames to the file.
func (s *Spool) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fatalErr != nil {
		return
	}
	if err := s.flushLogLocked(); err != nil {
		s.fatalLocked("flush WAL", logPath(s.cfg.Directory), err)
		return
	}
	s.maybeCheckpointLocked()
}

// appendLogLocked is the single checked WAL append gate; it refuses to touch
// s.log once a fatal persistence error has occurred.
func (s *Spool) appendLogLocked(f *frame) error {
	if s.fatalErr != nil {
		return s.fatalErr
	}
	if s.log == nil {
		return nil
	}
	return s.log.append(f)
}

// flushLogLocked is the single checked WAL flush gate; it refuses to flush
// buffered frames once a fatal persistence error has occurred.
func (s *Spool) flushLogLocked() error {
	if s.fatalErr != nil {
		return s.fatalErr
	}
	if s.log == nil {
		return nil
	}
	return s.log.flush()
}

// Stats returns a snapshot of the counters.
func (s *Spool) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	st.LiveRecords = len(s.records)
	st.LiveSegments = len(s.segs)
	st.DiskBytes = s.diskBytes
	st.PendingTraces = s.pendingTraces
	st.ReadyRecords = len(s.ready)
	st.RetryingRecords = len(s.retryTimers)
	st.UnprocessedRecords = len(s.unprocessed)
	return st
}

func (s *Spool) appendLocked(f *frame) {
	// During replay the state is rebuilt from the log and needs no frames.
	if s.log == nil || s.fatalErr != nil {
		return
	}
	if err := s.appendLogLocked(f); err != nil {
		s.fatalLocked("append WAL frame", logPath(s.cfg.Directory), err, zap.Uint8("kind", f.kind), zap.Uint64("seq", f.seq))
	}
}

func (s *Spool) settlePendingLocked(p *Pending, keep bool) {
	refs := p.refs
	if len(refs) == 0 {
		return
	}
	p.refs = nil
	s.pendingTraces--
	for _, ref := range refs {
		s.settleLocked(ref.rec, ref.idx, keep)
	}
}

func (s *Spool) settleLocked(r *Record, i int, keep bool) {
	if r.state[i] == kept || r.state[i] == dropped {
		return
	}
	if keep {
		r.state[i] = kept
		r.keeps++
	} else {
		r.state[i] = dropped
	}
	r.open--
	if r.open == 0 {
		s.finishLocked(r)
	}
}

// compactReady retains only kept associations once a record is fully settled,
// freeing dropped associations and the state slice while queued for delivery.
// It allocates a new slice so any concurrent checkpoint snapshot keeps reading
// the immutable pre-compaction slice safely.
func (r *Record) compactReady() {
	if r.state != nil && r.keeps < len(r.assocs) {
		keptAssocs := make([]Assoc, 0, r.keeps)
		for i, st := range r.state {
			if st == kept {
				keptAssocs = append(keptAssocs, r.assocs[i])
			}
		}
		r.assocs = keptAssocs
		r.attachedThrough = len(keptAssocs)
	}
	r.state = nil
}

// finishLocked queues a record with kept spans for delivery, or commits it.
func (s *Spool) finishLocked(r *Record) {
	if r.keeps > 0 {
		// Compact metadata during live execution (s.log != nil); keep r.state
		// intact during WAL replay until finishReplay completes.
		if s.log != nil {
			r.compactReady()
		}
		s.ready = append(s.ready, r)
		s.readyCond.Signal()
		return
	}
	s.appendLocked(&frame{kind: frameCommit, seq: r.seq})
	if s.fatalErr != nil {
		return
	}
	s.releaseLocked(r)
}

func (s *Spool) releaseLocked(r *Record) {
	if r.done {
		return
	}
	r.done = true
	r.delivery = nil
	delete(s.records, r.seq)
	s.stats.Committed++
	r.seg.refs--
	if s.log == nil {
		// During WAL replay, clear association slices of committed records so
		// they are eligible for GC before finishReplay compacts s.ready.
		r.assocs = nil
		r.state = nil
		return
	}
	if r.seg.refs == 0 && s.active != nil && r.seg != s.active {
		s.removeSegmentLocked(r.seg)
	}
}

// memo keeps the most recent keep and drop decisions in decision order, each
// bounded separately like the processor's two decision caches.
type memo struct {
	capacity [2]int
	order    [2]*list.List
	byID     map[pcommon.TraceID]*list.Element
	next     uint64
}

// Position identifies the fragment which first entered the active table.
// Legacy decisions have a zero position and retain decision order.
type Position struct {
	Seq   uint64
	Index uint32
}

func (p Position) Before(q Position) bool {
	return p.Seq < q.Seq || p.Seq == q.Seq && p.Index < q.Index
}

type memoEntry struct {
	Enter Position
	ID    pcommon.TraceID
	Keep  bool
	seq   uint64
}

func side(keep bool) int {
	if keep {
		return 1
	}
	return 0
}

func newMemo(keepCapacity, dropCapacity int) *memo {
	return &memo{
		capacity: [2]int{dropCapacity, keepCapacity},
		order:    [2]*list.List{list.New(), list.New()},
		byID:     map[pcommon.TraceID]*list.Element{},
	}
}

func (m *memo) replace(id pcommon.TraceID, keep bool, enter Position, displaced *pcommon.TraceID) {
	if displaced != nil {
		m.remove(*displaced)
	}
	m.put(id, keep, enter)
}

func (m *memo) put(id pcommon.TraceID, keep bool, enter Position) {
	m.remove(id)
	i := side(keep)
	if m.capacity[i] <= 0 {
		return
	}
	order := m.order[i]
	m.next++
	m.byID[id] = order.PushBack(memoEntry{ID: id, Keep: keep, seq: m.next, Enter: enter})
	for order.Len() > m.capacity[i] {
		front := order.Front()
		delete(m.byID, front.Value.(memoEntry).ID)
		order.Remove(front)
	}
}

func (m *memo) remove(id pcommon.TraceID) {
	if e, ok := m.byID[id]; ok {
		delete(m.byID, id)
		m.order[side(e.Value.(memoEntry).Keep)].Remove(e)
	}
}

// entries returns the remembered decisions, oldest first.
func (m *memo) entries() []memoEntry {
	out := make([]memoEntry, 0, len(m.byID))
	drops, keeps := m.order[0].Front(), m.order[1].Front()
	for drops != nil || keeps != nil {
		e := &drops
		if drops == nil || (keeps != nil && keeps.Value.(memoEntry).seq < drops.Value.(memoEntry).seq) {
			e = &keeps
		}
		out = append(out, (*e).Value.(memoEntry))
		*e = (*e).Next()
	}
	return out
}

func (s *Spool) sortedRecordsLocked() []*Record {
	recs := make([]*Record, 0, len(s.records))
	for _, r := range s.records {
		recs = append(recs, r)
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].seq < recs[j].seq })
	return recs
}

func logPath(dir string) string { return filepath.Join(dir, "spool.log") }

func ensureDir(dir string) error {
	if err := os.MkdirAll(filepath.Join(dir, "segments"), 0o750); err != nil {
		return fmt.Errorf("create tail spool directory: %w", err)
	}
	return nil
}
