// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package tailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor"

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"time"

	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/cache"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/sampling"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/telemetry"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/pkg/samplingpolicy"
)

// startSpool folds the policies, opens the spool and returns what must be
// restored before new data is processed.
func (tsp *tailSamplingSpanProcessor) startSpool() (*spool.Recovered, error) {
	if tsp.recordPolicy || tsp.useTracestate {
		return nil, errors.New("spool does not support the recordpolicy and usetracestate feature gates")
	}
	tsp.foldPlan = &sampling.FoldPlan{}
	for _, p := range tsp.policies {
		folded, err := sampling.Fold(samplingpolicy.UnwrapThresholdEvaluator(p.evaluator), tsp.foldPlan)
		if err != nil {
			return nil, fmt.Errorf("policy %q: %w", p.name, err)
		}
		p.evaluator = samplingpolicy.AsThresholdEvaluator(folded)
	}

	cfg := tsp.cfg.Spool.withDefaults()
	memoSize := func(cacheSize int) int {
		// Without a cache, decisions live as long as the trace stays in memory.
		if cacheSize > 0 {
			return cacheSize
		}
		return int(tsp.cfg.NumTraces)
	}
	sp, recovered, err := spool.Open(spool.Config{
		Directory:          cfg.Directory,
		SegmentBytes:       cfg.SegmentSize,
		CheckpointBytes:    cfg.CheckpointSize,
		SyncOnRotate:       cfg.SyncOnRotate,
		MaxInflightRecords: cfg.MaxInflightRecords,
		MaxInflightBytes:   cfg.MaxInflightBytes,
		KeepCacheKey:       cache.SpoolKey(tsp.sampledIDCache),
		DropCacheKey:       cache.SpoolKey(tsp.nonSampledIDCache),
		KeepMemo:           memoSize(tsp.cfg.DecisionCache.SampledCacheSize),
		DropMemo:           memoSize(tsp.cfg.DecisionCache.NonSampledCacheSize),
		ActiveLimit:        tsp.cfg.NumTraces,
		BlockOnOverflow:    tsp.cfg.BlockOnOverflow,
		KeepActive:         tsp.cfg.DecisionCache.SampledCacheSize == 0,
		DropActive:         tsp.cfg.DecisionCache.NonSampledCacheSize == 0,

		// Like the work channel of the in-memory processor, so the loop
		// lags the acknowledged requests by as little.
		MaxUnprocessed:           runtime.NumCPU(),
		MinFreeDisk:              cfg.MinFreeDisk,
		MaxDiskBytes:             cfg.MaxDiskBytes,
		MinDeadlineRemaining:     cfg.MinDeadlineRemaining,
		ReadRetries:              cfg.ReadRetries,
		MaxDeliveryRetryDuration: cfg.MaxDeliveryRetryDuration,
		OnFatal: func(err error) {
			componentstatus.ReportStatus(tsp.host, componentstatus.NewFatalErrorEvent(err))
		},
	}, tsp.logger, tsp.nextConsumer)
	if err != nil {
		return nil, err
	}
	tsp.spool = sp
	if err := tsp.registerSpoolTelemetry(sp); err != nil {
		tsp.logger.Warn("Failed to register tail spool telemetry callbacks", zap.Error(err))
	}
	sp.Start()
	tsp.logger.Info("Tail spool opened",
		zap.String("directory", cfg.Directory),
		zap.Int("refeed_records", len(recovered.Refeed)),
		zap.Int("restored_decisions", len(recovered.Memo)))
	return recovered, nil
}

func (tsp *tailSamplingSpanProcessor) registerSpoolTelemetry(sp *spool.Spool) error {
	if tsp.telemetry == nil {
		return nil
	}
	return errors.Join(
		tsp.telemetry.RegisterProcessorTailSamplingSpoolDiskBytesCallback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(sp.Stats().DiskBytes)
			return nil
		}),
		tsp.telemetry.RegisterProcessorTailSamplingSpoolLiveRecordsCallback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(sp.Stats().LiveRecords))
			return nil
		}),
		tsp.telemetry.RegisterProcessorTailSamplingSpoolReadyRecordsCallback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(sp.Stats().ReadyRecords))
			return nil
		}),
		tsp.telemetry.RegisterProcessorTailSamplingSpoolUnprocessedRecordsCallback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(sp.Stats().UnprocessedRecords))
			return nil
		}),
		tsp.telemetry.RegisterProcessorTailSamplingSpoolDroppedBacklogCallback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(sp.Stats().DroppedBacklog))
			return nil
		}),
		tsp.telemetry.RegisterProcessorTailSamplingSpoolRejectedBackpressureCallback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(sp.Stats().RejectedBackpressure))
			return nil
		}),
		tsp.telemetry.RegisterProcessorTailSamplingSpoolDeliveryFailuresCallback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(sp.Stats().DeliveryFailures))
			return nil
		}),
		tsp.telemetry.RegisterProcessorTailSamplingSpoolReleasedUnreadableCallback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(sp.Stats().ReleasedUnreadable))
			return nil
		}),
	)
}

// consumeSpooled registers the request, which is acknowledged once it is
// written; the loop processes it later. Registering waits while the loop
// is behind, and a request the client already gave up on is refused, as a
// retry would register it twice.
func (tsp *tailSamplingSpanProcessor) consumeSpooled(ctx context.Context, td ptrace.Traces) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if td.SpanCount() == 0 {
		return nil
	}

	if tsp.restoring.Load() {
		return fmt.Errorf("%w: spool is restoring", spool.ErrBackpressure)
	}

	// Acquire a queue slot and verify cheap admission gates before marshaling,
	// splitting, or running policy folding.
	adm, err := tsp.spool.Admit(ctx)
	if err != nil {
		return err
	}
	defer adm.Release()

	var m ptrace.ProtoMarshaler
	data, err := m.MarshalTraces(td)
	if err != nil {
		return err
	}
	if sizeErr := tsp.spool.CheckSize(len(data)); sizeErr != nil {
		return sizeErr
	}
	// Copy spans instead of moving them out of td so that a retryable failure
	// in RegisterAdmitted (e.g. MaxDiskBytes backpressure or a write error)
	// leaves the caller's input traces intact for retry.
	var assocs []spool.Assoc
	var batches []traceBatch
	for ri, rss := range td.ResourceSpans().All() {
		for _, b := range splitResourceSpansByTraceCopy(rss, true) {
			b.idx = len(assocs)
			assocs = append(assocs, spool.Assoc{ID: b.id, Resource: uint32(ri)})
			batches = append(batches, tsp.prepareFragment(b))
		}
	}
	if len(assocs) == 0 {
		return nil
	}
	_, err = tsp.spool.RegisterAdmitted(ctx, adm, data, assocs, time.Now(), batches)
	return err
}

// prepareFragment moves the fragment into the Traces it is folded as and
// evaluates the policies on it, before it reaches the loop.
func (tsp *tailSamplingSpanProcessor) prepareFragment(b traceBatch) traceBatch {
	b.frag = ptrace.NewTraces()
	appendToTraces(b.frag, b.rss)
	b.rss = b.frag.ResourceSpans().At(0)
	b.pre = tsp.foldPlan.Prepare(tsp.ctx, b.id, b.frag)
	return b
}

// processNextSpooled processes the oldest registered record not processed
// yet.
func (tsp *tailSamplingSpanProcessor) processNextSpooled(tickChan <-chan time.Time) {
	rec, payload, ok := tsp.spool.Next()
	if !ok {
		return
	}
	tsp.processSpooledRecord(rec, payload.([]traceBatch), tickChan)
}

// spooledFragments splits a stored request into the fragments of the open
// associations, indexed by association.
func (tsp *tailSamplingSpanProcessor) spooledFragments(td ptrace.Traces, open map[spool.Assoc]int) []traceBatch {
	var batch []traceBatch
	for ri, rss := range td.ResourceSpans().All() {
		for _, b := range splitResourceSpansByTrace(rss, true) {
			idx, ok := open[spool.Assoc{ID: b.id, Resource: uint32(ri)}]
			if !ok {
				continue
			}
			b.idx = idx
			batch = append(batch, tsp.prepareFragment(b))
		}
	}
	return batch
}

// processSpooledRecord handles the fragments of one registered request. Its
// traces arrived when it was registered, however long it waited since.
func (tsp *tailSamplingSpanProcessor) processSpooledRecord(rec *spool.Record, batch []traceBatch, tickChan <-chan time.Time) {
	tsp.spool.Begin(rec)
	for _, b := range batch {
		b.rec = rec
		if !tsp.processSpooledFragment(b, tickChan, rec.Arrival(), false) {
			return
		}
	}
	tsp.spool.End(rec)
}

func (tsp *tailSamplingSpanProcessor) processSpooledFragment(b traceBatch, tickChan <-chan time.Time, arrival time.Time, rebuildingPending bool) bool {
	if cache.HasSpoolDecision(tsp.sampledIDCache, b.id, rebuildingPending) {
		tsp.spool.Inherit(b.rec, b.idx, true)
		tsp.telemetry.ProcessorTailSamplingEarlyReleasesFromCacheDecision.Add(tsp.ctx, b.spanCount, attrSampledTrue)
		return true
	}
	if cache.HasSpoolDecision(tsp.nonSampledIDCache, b.id, rebuildingPending) {
		tsp.spool.Inherit(b.rec, b.idx, false)
		tsp.telemetry.ProcessorTailSamplingEarlyReleasesFromCacheDecision.Add(tsp.ctx, b.spanCount, attrSampledFalse)
		return true
	}
	if _, ok := tsp.idToTrace[b.id]; !ok && uint64(len(tsp.idToTrace)) >= tsp.cfg.NumTraces {
		if !tsp.waitForSpace(tickChan) {
			return false
		}
	}
	tsp.processSpooledTrace(b, arrival)
	return true
}

// processSpooledTrace mirrors processTrace, folding the fragment into the
// trace's state instead of storing its spans. A new trace arrived when its
// record was registered, so a decision keeps its deadline however long the
// record waited, including across a restart.
func (tsp *tailSamplingSpanProcessor) processSpooledTrace(b traceBatch, arrival time.Time) {
	id := b.id
	var newTraceIDs int64
	defer func() {
		if newTraceIDs > 0 {
			tsp.telemetry.ProcessorTailSamplingNewTraceIDReceived.Add(tsp.ctx, newTraceIDs)
		}
	}()

	actualData, ok := tsp.idToTrace[id]
	if !ok {
		now := time.Now()
		if arrival.After(now) {
			arrival = now
		}
		actualData = &TraceData{
			arrivalTime: arrival,
			TraceData: samplingpolicy.TraceData{
				SpanCount:       b.spanCount,
				ReceivedBatches: ptrace.NewTraces(),
				Folded:          tsp.foldPlan.NewTrace(),
			},
		}
		tsp.idToTrace[id] = actualData
		tsp.tracesOnMemory.Add(1)
		newTraceIDs++
		actualData.batchID = tsp.decisionBatcher.AddToCurrentBatch(id)
		if waited := now.Sub(arrival); waited >= time.Second {
			left := max(0, tsp.cfg.DecisionWait-waited)
			actualData.batchID = tsp.decisionBatcher.MoveToEarlierBatch(id, actualData.batchID, uint64(left/time.Second))
		}
		if !tsp.blockOnOverflow {
			actualData.deleteElement = tsp.deleteTraceQueue.PushBack(id)
		}
	} else {
		actualData.SpanCount += b.spanCount
	}
	if b.hasRoot && tsp.cfg.DecisionWaitAfterRootReceived > 0 {
		rootWait := tsp.cfg.DecisionWaitAfterRootReceived
		if waited := time.Since(arrival); waited >= time.Second {
			rootWait = max(0, rootWait-waited)
		}
		actualData.batchID = tsp.decisionBatcher.MoveToEarlierBatch(id, actualData.batchID, uint64(rootWait/time.Second))
	}

	finalDecision := actualData.FinalDecision

	if tsp.maxTraceSizeBytes > 0 || telemetry.IsMetricStatCountBytesSampledEnabled() {
		var m ptrace.ProtoMarshaler
		actualData.SizeBytes += uint64(m.ResourceSpansSize(b.rss))
	}

	if finalDecision == samplingpolicy.Unspecified &&
		tsp.maxTraceSizeBytes > 0 &&
		actualData.SizeBytes > tsp.maxTraceSizeBytes {
		tsp.telemetry.ProcessorTailSamplingTracesDroppedTooLarge.Add(tsp.ctx, 1)
		actualData.FinalDecision = samplingpolicy.NotSampled
		actualData.Folded = nil
		tsp.decisionBatcher.RemoveFromBatch(id, actualData.batchID)
		tsp.spool.Attach(&actualData.spooled, b.rec, b.idx)
		tsp.releaseNotSampledTrace(id, actualData)
		return
	}

	switch finalDecision {
	case samplingpolicy.Unspecified:
		tsp.foldPlan.AddPrepared(actualData.Folded, b.frag, b.pre)
		tsp.spool.Attach(&actualData.spooled, b.rec, b.idx)
		return
	case samplingpolicy.Sampled:
		tsp.spool.Inherit(b.rec, b.idx, true)
	case samplingpolicy.NotSampled, samplingpolicy.Dropped:
		tsp.spool.Inherit(b.rec, b.idx, false)
		tsp.releaseNotSampledTrace(id, actualData)
	default:
		tsp.logger.Warn("Unexpected sampling decision", zap.Int("decision", int(finalDecision)))
		tsp.spool.Inherit(b.rec, b.idx, false)
	}

	if !actualData.decisionTime.IsZero() {
		tsp.telemetry.ProcessorTailSamplingSamplingLateSpanAge.Record(tsp.ctx, int64(time.Since(actualData.decisionTime)/time.Second))
	}
}

// restoreSpool rebuilds the decisions and pending traces of the previous
// run before new requests are processed. It returns false if stopped early.
func (tsp *tailSamplingSpanProcessor) restoreSpool(recovered *spool.Recovered, tickChan <-chan time.Time) bool {
	defer tsp.restoring.Store(false)
	start := time.Now()
	var active []spool.MemoEntry
	for _, e := range recovered.Memo {
		c, size := tsp.nonSampledIDCache, tsp.cfg.DecisionCache.NonSampledCacheSize
		if e.Keep {
			c, size = tsp.sampledIDCache, tsp.cfg.DecisionCache.SampledCacheSize
		}
		if size > 0 {
			c.Put(e.ID, cache.DecisionMetadata{})
			continue
		}
		active = append(active, e)
	}
	// Merge decided instances with the original fragment stream at their first
	// admission. A record which only reached Register consumes no space yet.
	sort.SliceStable(active, func(i, j int) bool { return active[i].Enter.Before(active[j].Enter) })
	restoreDecision := func(e spool.MemoEntry) {
		if uint64(len(tsp.idToTrace)) >= tsp.cfg.NumTraces {
			tsp.waitForSpace(tickChan)
		}
		decision := samplingpolicy.NotSampled
		if e.Keep {
			decision = samplingpolicy.Sampled
		}
		td := &TraceData{
			arrivalTime:   start,
			decisionTime:  start,
			FinalDecision: decision,
			TraceData:     samplingpolicy.TraceData{ReceivedBatches: ptrace.NewTraces()},
		}
		tsp.idToTrace[e.ID] = td
		tsp.tracesOnMemory.Add(1)
		td.deleteElement = tsp.deleteTraceQueue.PushBack(e.ID)
	}

	var fragments int
	for _, rr := range recovered.Refeed {
		// An unreadable record has been released by the spool.
		td, err := tsp.spool.ReadRecovered(rr.Record)
		if err != nil {
			if errors.Is(err, spool.ErrStopped) {
				return false
			}
			continue
		}
		open := make(map[spool.Assoc]int, len(rr.Assocs))
		for _, idx := range rr.Assocs {
			open[rr.Record.Assocs()[idx]] = idx
		}
		batch := tsp.spooledFragments(td, open)
		if len(batch) == 0 {
			continue
		}
		fragments += len(batch)
		tsp.spool.Begin(rr.Record)
		for _, b := range batch {
			pos := spool.Position{Seq: rr.Record.Seq(), Index: uint32(b.idx)}
			for len(active) > 0 && active[0].Enter.Before(pos) {
				restoreDecision(active[0])
				active = active[1:]
			}
			b.rec = rr.Record
			if !tsp.processSpooledFragment(b, tickChan, rr.Record.Arrival(), b.idx < rr.ProcessedPrefix) {
				return false
			}
		}
		tsp.spool.End(rr.Record)
	}
	for _, e := range active {
		restoreDecision(e)
	}
	tsp.spool.Flush()
	dur := time.Since(start)
	if tsp.telemetry != nil {
		tsp.telemetry.ProcessorTailSamplingSpoolRestoreDuration.Record(tsp.ctx, dur.Milliseconds())
	}
	tsp.logger.Info("Tail spool restored",
		zap.Int("refeed_records", len(recovered.Refeed)),
		zap.Int("refeed_fragments", fragments),
		zap.Int("pending_traces", len(tsp.idToTrace)),
		zap.Duration("duration", dur))
	return true
}
