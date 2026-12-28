// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package spool // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

// errUndecodable marks stored bytes that read fine but do not decode, such
// as a request nested deeper than the protobuf decoder accepts. Reading
// them again cannot succeed.
var errUndecodable = errors.New("stored request cannot be decoded")

var (
	readBackoffBase = 100 * time.Millisecond
	maxReadBackoff  = 30 * time.Second
)

// retryReadLocked counts a failed read of r and reports whether to read it
// again: up to ReadRetries times, unless it does not decode.
func (s *Spool) retryReadLocked(r *Record, err error) bool {
	s.stats.ReadFailures++
	r.readFailures++
	return !errors.Is(err, errUndecodable) && r.readFailures <= s.cfg.ReadRetries
}

// readBackoff is the delay before reading again a record that failed to
// read the given number of times.
func readBackoff(failures int) time.Duration {
	return min(maxReadBackoff, readBackoffBase<<min(failures-1, 10))
}

// Start launches the delivery workers. Each worker hands at most one record
// to the next consumer at a time, so at most MaxInflightRecords records can
// be redelivered after a process kill.
func (s *Spool) Start() {
	s.mu.Lock()
	s.stats.Redelivered = uint64(len(s.ready))
	s.mu.Unlock()
	for range max(1, s.cfg.MaxInflightRecords) {
		s.workers.Add(1)
		go s.worker()
	}
}

// Stop waits for in-progress deliveries and closes the files. Records not
// yet delivered stay on disk for the next start.
func (s *Spool) Stop() error {
	s.mu.Lock()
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
	s.readyCond.Broadcast()
	s.mu.Unlock()
	s.writing.Wait()
	s.workers.Wait()
	s.background.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if s.fatalErr != nil {
		// Never flush buffered WAL frames after a fatal persistence error;
		// memory may be ahead of the replayable log.
		err = s.fatalErr
	} else {
		err = s.log.flush()
	}
	s.log.f.Close()
	for _, seg := range s.segs {
		if seg.f != nil {
			seg.f.Close()
		}
	}
	if s.lock != nil {
		s.lock.Close()
	}
	return err
}

func (s *Spool) sleepWithStop(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-s.stopCtx.Done():
		return false
	}
}

func (s *Spool) overBudgetLocked(r *Record) bool {
	return s.cfg.MaxInflightBytes > 0 && s.inflight > 0 && s.inflight+int64(r.length) > s.cfg.MaxInflightBytes
}

func (s *Spool) worker() {
	defer s.workers.Done()
	for {
		s.mu.Lock()
		for !s.stopping && s.stopCtx.Err() == nil && (len(s.ready) == 0 || s.overBudgetLocked(s.ready[0])) {
			s.readyCond.Wait()
		}
		if s.stopping || s.stopCtx.Err() != nil {
			s.mu.Unlock()
			return
		}
		r := s.ready[0]
		s.ready[0] = nil
		s.ready = s.ready[1:]
		if len(s.ready) == 0 {
			s.ready = nil
		}
		s.inflight += int64(r.length)
		keep := make(map[Assoc]struct{}, r.keeps)
		if r.state == nil {
			for _, a := range r.assocs {
				keep[a] = struct{}{}
			}
		} else {
			for i, st := range r.state {
				if st == kept {
					keep[r.assocs[i]] = struct{}{}
				}
			}
		}
		s.mu.Unlock()

		delivered, readErr := s.deliver(r, keep)

		s.mu.Lock()
		s.inflight -= int64(r.length)
		switch {
		case delivered:
			if s.fatalErr != nil {
				s.ready = append(s.ready, r)
				break
			}
			s.appendLocked(&frame{kind: frameCommit, seq: r.seq})
			if s.fatalErr != nil {
				break
			}
			if err := s.flushLogLocked(); err != nil {
				s.fatalLocked("flush delivery commit", logPath(s.cfg.Directory), err, zap.Uint64("seq", r.seq))
				break
			}
			s.releaseLocked(r)
			s.maybeCheckpointLocked()
		case readErr != nil:
			if s.fatalErr != nil {
				s.ready = append(s.ready, r)
				break
			}
			s.readFailedLocked(r, readErr)
		default:
			s.ready = append(s.ready, r)
		}
		s.readyCond.Broadcast()
		s.mu.Unlock()
	}
}

// readFailedLocked schedules another delivery attempt of a record that could
// not be read, or releases it once it is not to be read again.
func (s *Spool) readFailedLocked(r *Record, err error) {
	if s.fatalErr != nil {
		return
	}
	if !s.retryReadLocked(r, err) {
		s.releaseUnreadableLocked(r, err)
		return
	}
	delay := readBackoff(r.readFailures)
	s.logger.Warn("Failed to read tail spool record, retrying",
		zap.Uint64("seq", r.seq), zap.Int("failures", r.readFailures), zap.Duration("backoff", delay), zap.Error(err))
	if s.stopping {
		return
	}
	var t *time.Timer
	t = time.AfterFunc(delay, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.retryTimers, t)
		if !r.done && !s.stopping {
			s.ready = append(s.ready, r)
			s.readyCond.Broadcast()
		}
	})
	s.retryTimers[t] = struct{}{}
}

// releaseUnreadableLocked gives up on a record that cannot be read: its open
// associations settle as drop and the record is committed so its segment can
// be reclaimed.
func (s *Spool) releaseUnreadableLocked(r *Record, err error) {
	if writeErr := s.commitUnreadableLocked(r, err); writeErr != nil {
		s.fatalLocked("commit unreadable record", logPath(s.cfg.Directory), writeErr, zap.Uint64("seq", r.seq))
	}
}

// Open calls this directly so startup I/O failures propagate to its caller.
func (s *Spool) commitUnreadableLocked(r *Record, err error) error {
	if r.done || s.fatalErr != nil {
		return nil
	}
	s.logger.Error("Releasing unreadable tail spool record",
		zap.Uint64("seq", r.seq), zap.Uint32("segment", r.seg.id), zap.Int64("offset", r.off),
		zap.Uint32("length", r.length), zap.Int("associations", len(r.assocs)), zap.Int("kept", r.keeps),
		zap.Error(err))
	for i, st := range r.state {
		if st == unsettled || st == pending {
			if err := s.appendLogLocked(&frame{kind: frameLate, seq: r.seq, idx: uint32(i), keep: false}); err != nil {
				return err
			}
			r.state[i] = dropped
		}
	}
	r.open = 0
	if err := s.appendLogLocked(&frame{kind: frameCommit, seq: r.seq}); err != nil {
		return err
	}
	if err := s.flushLogLocked(); err != nil {
		return err
	}
	s.stats.ReleasedUnreadable++
	s.stats.ReleasedUnreadableBytes += uint64(r.length)
	s.releaseLocked(r)
	return nil
}

// allPermanent reports whether err represents only permanent failures.
// A multi-error from fanout consumers that mixes a permanent error with a
// transient error returns false so the transiently failing destination is
// still retried.
func allPermanent(err error) bool {
	if err == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		hasErr := false
		for _, sub := range joined.Unwrap() {
			if sub != nil {
				hasErr = true
				if !allPermanent(sub) {
					return false
				}
			}
		}
		return hasErr
	}
	if inner := errors.Unwrap(err); inner != nil {
		if !consumererror.IsPermanent(inner) {
			return consumererror.IsPermanent(err)
		}
		return allPermanent(inner)
	}
	return consumererror.IsPermanent(err)
}

// isMultiError reports whether err is a joined multi-error containing more
// than one non-nil error (e.g., from a fanout consumer).
func isMultiError(err error) bool {
	for err != nil {
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			var single error
			nonNil := 0
			for _, sub := range joined.Unwrap() {
				if sub != nil {
					nonNil++
					single = sub
				}
			}
			if nonNil > 1 {
				return true
			}
			if nonNil == 1 {
				err = single
				continue
			}
			return false
		}
		err = errors.Unwrap(err)
	}
	return false
}

type deliveryRetryState struct {
	retryStart    time.Time
	retryDeadline time.Time
	partialKeys   map[spanKey]struct{}
	partialCount  int
}

// deliver reads the record, keeps the spans of kept traces and hands them to
// the next consumer, retrying until it succeeds or the spool stops. It
// reports whether the record was delivered, or the error that prevented
// reading it.
func (s *Spool) deliver(r *Record, keep map[Assoc]struct{}) (bool, error) {
	if s.stopCtx.Err() != nil {
		return false, nil
	}
	var partialKeys map[spanKey]struct{}
	var partialCount int
	var retryStart time.Time
	var retryDeadline time.Time
	if r.delivery != nil {
		retryStart = r.delivery.retryStart
		retryDeadline = r.delivery.retryDeadline
		partialKeys = r.delivery.partialKeys
		partialCount = r.delivery.partialCount
	} else if s.cfg.MaxDeliveryRetryDuration > 0 {
		// Start the delivery deadline before the first ConsumeTraces call so a
		// downstream consumer that blocks on call 1 cannot wedge the worker.
		retryStart = time.Now()
		retryDeadline = retryStart.Add(s.cfg.MaxDeliveryRetryDuration)
	}
	if !retryDeadline.IsZero() && !time.Now().Before(retryDeadline) {
		r.delivery = nil
		s.mu.Lock()
		s.stats.DeliveryFailures++
		s.mu.Unlock()
		s.logger.Error("Tail spool delivery retry duration exceeded, dropping record",
			zap.Uint64("seq", r.seq),
			zap.Duration("elapsed", time.Since(retryStart)),
			zap.Duration("max_delivery_retry_duration", s.cfg.MaxDeliveryRetryDuration))
		return true, nil
	}
	td, err := s.readRecord(r)
	if err != nil {
		return false, err
	}
	spans := filterKept(td, keep)
	if partialKeys != nil && countMatchingSpans(td, partialKeys) == partialCount {
		spans = filterSpansByKeys(td, partialKeys)
	}
	backoff := 50 * time.Millisecond
	for {
		callCtx := s.stopCtx
		var cancel context.CancelFunc
		if !retryDeadline.IsZero() {
			callCtx, cancel = context.WithDeadline(s.stopCtx, retryDeadline)
		}
		err := s.next.ConsumeTraces(callCtx, td)
		if cancel != nil {
			cancel()
		}
		if err == nil {
			r.delivery = nil
			s.mu.Lock()
			s.stats.Delivered++
			s.stats.DeliveredSpans += uint64(spans)
			s.mu.Unlock()
			return true, nil
		}
		if s.stopCtx.Err() != nil {
			return false, nil
		}
		if allPermanent(err) {
			r.delivery = nil
			s.mu.Lock()
			s.stats.DeliveryFailures++
			s.mu.Unlock()
			s.logger.Error("Tail spool delivery permanently rejected, dropping record",
				zap.Uint64("seq", r.seq), zap.Int("spans", spans), zap.Error(err))
			return true, nil
		}
		if !retryDeadline.IsZero() && !time.Now().Before(retryDeadline) {
			r.delivery = nil
			s.mu.Lock()
			s.stats.DeliveryFailures++
			s.mu.Unlock()
			s.logger.Error("Tail spool delivery retry duration exceeded, dropping record",
				zap.Uint64("seq", r.seq),
				zap.Int("spans", spans),
				zap.Duration("elapsed", time.Since(retryStart)),
				zap.Duration("max_delivery_retry_duration", s.cfg.MaxDeliveryRetryDuration),
				zap.Error(err))
			return true, nil
		}
		if !isMultiError(err) {
			if partial, ok := errors.AsType[consumererror.Traces](err); ok {
				remaining := partial.Data()
				if remaining.SpanCount() == 0 {
					r.delivery = nil
					s.mu.Lock()
					s.stats.Delivered++
					s.stats.DeliveredSpans += uint64(spans)
					s.mu.Unlock()
					return true, nil
				}
				if keys, ok := collectSpanKeys(remaining); ok {
					partialKeys = keys
					partialCount = len(keys)
				} else {
					partialKeys = nil
					partialCount = 0
				}
			}
		}
		s.mu.Lock()
		s.stats.DeliveryFailures++
		stopping := s.stopping || s.stopCtx.Err() != nil
		shouldLog := false
		var suppressed uint64
		if !stopping {
			now := time.Now()
			if s.deliveryLogLast.IsZero() || now.Sub(s.deliveryLogLast) >= diskLimitLogInterval {
				s.deliveryLogLast = now
				suppressed = s.deliveryLogSuppr
				s.deliveryLogSuppr = 0
				shouldLog = true
			} else {
				s.deliveryLogSuppr++
			}
		}
		s.mu.Unlock()
		if stopping {
			return false, nil
		}
		if shouldLog {
			s.logger.Warn("Tail spool delivery failed, retrying",
				zap.Uint64("seq", r.seq),
				zap.Duration("backoff", backoff),
				zap.Uint64("suppressed_failures", suppressed),
				zap.Error(err))
		}
		sleepDur := backoff
		if !retryDeadline.IsZero() {
			rem := time.Until(retryDeadline)
			if rem <= 0 {
				r.delivery = nil
				s.mu.Lock()
				s.stats.DeliveryFailures++
				s.mu.Unlock()
				s.logger.Error("Tail spool delivery retry duration exceeded, dropping record",
					zap.Uint64("seq", r.seq),
					zap.Int("spans", spans),
					zap.Duration("elapsed", time.Since(retryStart)),
					zap.Duration("max_delivery_retry_duration", s.cfg.MaxDeliveryRetryDuration),
					zap.Error(err))
				return true, nil
			}
			sleepDur = min(sleepDur, rem)
		}
		if !s.sleepWithStop(sleepDur) {
			return false, nil
		}
		backoff = min(2*backoff, time.Second)
		// Always reconstruct from the pristine stored bytes so downstream
		// processors (e.g. attributes hash/transform) are never applied twice.
		if td, err = s.readRecord(r); err != nil {
			// Preserve retry deadline and partial-failure span subset across
			// read retries so a transient I/O error neither resets the budget
			// nor redelivers spans that already succeeded.
			r.delivery = &deliveryRetryState{
				retryStart:    retryStart,
				retryDeadline: retryDeadline,
				partialKeys:   partialKeys,
				partialCount:  partialCount,
			}
			return false, err
		}
		spans = filterKept(td, keep)
		if partialKeys != nil && countMatchingSpans(td, partialKeys) == partialCount {
			spans = filterSpansByKeys(td, partialKeys)
		}
	}
}

// ReadRecovered decodes a record left by a previous run so the processor can
// process its fragments again. A record that cannot be read is released and
// the error is returned.
func (s *Spool) ReadRecovered(r *Record) (ptrace.Traces, error) {
	for {
		if s.stopCtx.Err() != nil {
			return ptrace.Traces{}, ErrStopped
		}
		td, err := s.readRecord(r)
		if err == nil {
			return td, nil
		}
		s.mu.Lock()
		if s.stopping || s.stopCtx.Err() != nil {
			s.mu.Unlock()
			return ptrace.Traces{}, ErrStopped
		}
		if !s.retryReadLocked(r, err) {
			s.releaseUnreadableLocked(r, err)
			s.mu.Unlock()
			return ptrace.Traces{}, err
		}
		failures := r.readFailures
		s.mu.Unlock()
		delay := readBackoff(failures)
		s.logger.Warn("Failed to read tail spool record, retrying",
			zap.Uint64("seq", r.seq), zap.Int("failures", failures), zap.Duration("backoff", delay), zap.Error(err))
		if !s.sleepWithStop(delay) {
			return ptrace.Traces{}, ErrStopped
		}
	}
}

// ReadRecord decodes the record's stored request.
func (s *Spool) ReadRecord(r *Record) (ptrace.Traces, error) { return s.readRecord(r) }

func (s *Spool) readRecord(r *Record) (ptrace.Traces, error) {
	buf := make([]byte, r.length)
	if _, err := s.readAt(r.seg, buf, r.off); err != nil {
		return ptrace.Traces{}, fmt.Errorf("read record %d: %w", r.seq, err)
	}
	var u ptrace.ProtoUnmarshaler
	td, err := u.UnmarshalTraces(buf)
	if err != nil {
		return ptrace.Traces{}, fmt.Errorf("record %d: %w: %w", r.seq, errUndecodable, err)
	}
	return td, nil
}

// filterKept removes spans of associations not in keep, along with emptied
// scopes and resources, and returns the number of remaining spans.
func filterKept(td ptrace.Traces, keep map[Assoc]struct{}) int {
	var n int
	resource := uint32(0)
	td.ResourceSpans().RemoveIf(func(rs ptrace.ResourceSpans) bool {
		ri := resource
		resource++
		rs.ScopeSpans().RemoveIf(func(ss ptrace.ScopeSpans) bool {
			ss.Spans().RemoveIf(func(span ptrace.Span) bool {
				_, ok := keep[Assoc{ID: span.TraceID(), Resource: ri}]
				return !ok
			})
			n += ss.Spans().Len()
			return ss.Spans().Len() == 0
		})
		return rs.ScopeSpans().Len() == 0
	})
	return n
}

type spanKey struct {
	traceID pcommon.TraceID
	spanID  pcommon.SpanID
}

// collectSpanKeys extracts unique non-empty (TraceID, SpanID) keys from td.
// It returns ok=false if any span lacks a SpanID or keys collide, signaling
// the caller to fall back to the full pristine sampled batch.
func collectSpanKeys(td ptrace.Traces) (map[spanKey]struct{}, bool) {
	keys := make(map[spanKey]struct{}, td.SpanCount())
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, sp := range ss.Spans().All() {
				if sp.SpanID().IsEmpty() {
					return nil, false
				}
				k := spanKey{traceID: sp.TraceID(), spanID: sp.SpanID()}
				if _, dup := keys[k]; dup {
					return nil, false
				}
				keys[k] = struct{}{}
			}
		}
	}
	return keys, len(keys) > 0
}

func countMatchingSpans(td ptrace.Traces, keys map[spanKey]struct{}) int {
	var n int
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, sp := range ss.Spans().All() {
				if _, ok := keys[spanKey{traceID: sp.TraceID(), spanID: sp.SpanID()}]; ok {
					n++
				}
			}
		}
	}
	return n
}

func filterSpansByKeys(td ptrace.Traces, keys map[spanKey]struct{}) int {
	var n int
	td.ResourceSpans().RemoveIf(func(rs ptrace.ResourceSpans) bool {
		rs.ScopeSpans().RemoveIf(func(ss ptrace.ScopeSpans) bool {
			ss.Spans().RemoveIf(func(sp ptrace.Span) bool {
				_, ok := keys[spanKey{traceID: sp.TraceID(), spanID: sp.SpanID()}]
				return !ok
			})
			n += ss.Spans().Len()
			return ss.Spans().Len() == 0
		})
		return rs.ScopeSpans().Len() == 0
	})
	return n
}
