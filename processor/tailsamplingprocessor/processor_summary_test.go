// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package tailsamplingprocessor

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/featuregate"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/ottl"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/tailstorageextension"
)

// trackingBatchStorage is a BatchTailStorage test extension that records every
// Take, TakeMany, and Delete call so tests can verify post-decision readback.
type trackingBatchStorage struct {
	component.StartFunc
	component.ShutdownFunc

	mu              sync.Mutex
	inner           tailstorageextension.BatchTailStorage
	takeIDs         []pcommon.TraceID
	takeManyBatches [][]pcommon.TraceID
	deleteIDs       []pcommon.TraceID
	appendErrFn     func(id pcommon.TraceID, td ptrace.Traces) error
	takeManyErrByID map[pcommon.TraceID]error
	takeManyEmptyID map[pcommon.TraceID]bool
	mayPartial      bool
}

func newTrackingBatchStorage() *trackingBatchStorage {
	return &trackingBatchStorage{
		inner: tailstorageextension.NewInMemoryTailStorage().(tailstorageextension.BatchTailStorage),
	}
}

func (s *trackingBatchStorage) MayReturnPartial() bool {
	return s.mayPartial
}

func (s *trackingBatchStorage) Append(id pcommon.TraceID, td ptrace.Traces) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.appendErrFn != nil {
		if err := s.appendErrFn(id, td); err != nil {
			return err
		}
	}
	return s.inner.Append(id, td)
}

func (s *trackingBatchStorage) Take(id pcommon.TraceID) (ptrace.Traces, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.takeIDs = append(s.takeIDs, id)
	return s.inner.Take(id)
}

func (s *trackingBatchStorage) TakeMany(ids []pcommon.TraceID) ([]ptrace.Traces, []error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := append([]pcommon.TraceID(nil), ids...)
	s.takeManyBatches = append(s.takeManyBatches, cp)
	spans, errs := s.inner.TakeMany(ids)
	for i, id := range ids {
		if err, ok := s.takeManyErrByID[id]; ok {
			spans[i] = ptrace.NewTraces()
			errs[i] = err
		} else if s.takeManyEmptyID[id] {
			spans[i] = ptrace.NewTraces()
			errs[i] = nil
		}
	}
	return spans, errs
}

func (s *trackingBatchStorage) Delete(id pcommon.TraceID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleteIDs = append(s.deleteIDs, id)
	return s.inner.Delete(id)
}

type summaryTestHost struct {
	component.Host
	extensions map[component.ID]component.Component
}

func (h *summaryTestHost) GetExtensions() map[component.ID]component.Component {
	return h.extensions
}

func makeSingleSpanTrace(id pcommon.TraceID, name string, code ptrace.StatusCode, attrKey, attrVal string) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetTraceID(id)
	span.SetSpanID(pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, 8})
	span.SetName(name)
	span.Status().SetCode(code)
	if attrKey != "" {
		span.Attributes().PutStr(attrKey, attrVal)
	}
	return td
}

func setFeatureGateForTest(t *testing.T, gateID string, enabled bool) {
	t.Helper()
	var prev bool
	featuregate.GlobalRegistry().VisitAll(func(g *featuregate.Gate) {
		if g.ID() == gateID {
			prev = g.IsEnabled()
		}
	})
	require.NoError(t, featuregate.GlobalRegistry().Set(gateID, enabled))
	t.Cleanup(func() {
		require.NoError(t, featuregate.GlobalRegistry().Set(gateID, prev))
	})
}

func enableTailStorageGate(t *testing.T) {
	t.Helper()
	enableTailStorageOnlyGate(t)
	setFeatureGateForTest(t, metadata.ProcessorTailSamplingTailstorageingestevalFeatureGate.ID(), true)
}

func enableTailStorageOnlyGate(t *testing.T) {
	t.Helper()
	setFeatureGateForTest(t, tailstorageextension.FeatureGateID, true)
}

func TestTailStoragePolicySummarySkipsReadbackOnDroppedTraces(t *testing.T) {
	enableTailStorageGate(t)
	storageID := component.MustNewID("tracking_tail_storage")
	storage := newTrackingBatchStorage()
	host := &summaryTestHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{storageID: storage},
	}

	sink := new(consumertest.TracesSink)
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		TailStorageID:    &storageID,
		PolicyCfgs: []PolicyCfg{
			{
				sharedPolicyCfg: sharedPolicyCfg{Name: "drop-health", Type: Drop},
				DropCfg: DropCfg{
					SubPolicyCfg: []AndSubPolicyCfg{
						{
							sharedPolicyCfg: sharedPolicyCfg{
								Name:               "health-attr",
								Type:               StringAttribute,
								StringAttributeCfg: StringAttributeCfg{Key: "route", Values: []string{"/health"}},
							},
						},
					},
				},
			},
			{
				sharedPolicyCfg: sharedPolicyCfg{
					Name:          "keep-errors",
					Type:          StatusCode,
					StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
				},
			},
		},
	}

	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	sp := p.(*shardedProcessor)
	tsp := sp.shards[0]
	tsp.tickChan = make(chan chan struct{})
	require.NoError(t, sp.Start(t.Context(), host))
	defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()

	require.NotNil(t, tsp.policySummarizer, "expected PolicySummarizer to be enabled for external tail_storage")

	idKept := pcommon.TraceID{1}
	idNotSampled := pcommon.TraceID{2}
	idDropped := pcommon.TraceID{3}

	// Kept trace arrives in two fragments: OK first, then ERROR.
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idKept, "s1", ptrace.StatusCodeOk, "", "")))
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idKept, "s2", ptrace.StatusCodeError, "", "")))
	// Non-sampled trace has only OK spans.
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idNotSampled, "s3", ptrace.StatusCodeOk, "", "")))
	// Explicitly dropped trace has ERROR + /health route.
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idDropped, "s4", ptrace.StatusCodeError, "route", "/health")))

	// Flush workChan by waiting until all 3 traces are tracked, then trigger ticks.
	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 3
	}, 2*time.Second, 5*time.Millisecond)

	// Advance batcher through decision wait slots.
	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
		if sink.SpanCount() == 2 {
			break
		}
	}

	// Only the kept trace's 2 spans should be exported.
	require.Equal(t, 2, sink.SpanCount())

	storage.mu.Lock()
	defer storage.mu.Unlock()
	// Zero single Take calls; exactly one TakeMany containing ONLY idKept.
	assert.Empty(t, storage.takeIDs)
	require.Len(t, storage.takeManyBatches, 1)
	assert.Equal(t, []pcommon.TraceID{idKept}, storage.takeManyBatches[0])

	// Dropped and non-sampled traces must have been deleted from storage without Take/TakeMany.
	assert.Contains(t, storage.deleteIDs, idNotSampled)
	assert.Contains(t, storage.deleteIDs, idDropped)
}

func TestTailStoragePolicySummaryWithRecordPolicy(t *testing.T) {
	enableTailStorageGate(t)
	storageID := component.MustNewID("tracking_tail_storage")
	storage := newTrackingBatchStorage()
	host := &summaryTestHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{storageID: storage},
	}

	sink := new(consumertest.TracesSink)
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		TailStorageID:    &storageID,
		Options:          []Option{withRecordPolicy()},
		PolicyCfgs: []PolicyCfg{
			{
				sharedPolicyCfg: sharedPolicyCfg{
					Name:          "keep-errors",
					Type:          StatusCode,
					StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
				},
			},
		},
	}

	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	sp := p.(*shardedProcessor)
	tsp := sp.shards[0]
	tsp.tickChan = make(chan chan struct{})
	require.NoError(t, sp.Start(t.Context(), host))
	defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()
	require.NotNil(t, tsp.policySummarizer)

	idKept := pcommon.TraceID{10}
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idKept, "err", ptrace.StatusCodeError, "", "")))

	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
		if sink.SpanCount() == 1 {
			break
		}
	}

	require.Equal(t, 1, sink.SpanCount())
	scopeAttrs := sink.AllTraces()[0].ResourceSpans().At(0).ScopeSpans().At(0).Scope().Attributes()
	val, ok := scopeAttrs.Get("tailsampling.policy")
	require.True(t, ok)
	assert.Equal(t, "keep-errors", val.Str())
}

func TestTailStoragePolicySummaryFallbackOnUnsupportedPolicy(t *testing.T) {
	enableTailStorageGate(t)
	storageID := component.MustNewID("tracking_tail_storage")
	storage := newTrackingBatchStorage()
	host := &summaryTestHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{storageID: storage},
	}

	sink := new(consumertest.TracesSink)
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		TailStorageID:    &storageID,
		PolicyCfgs: []PolicyCfg{
			{
				sharedPolicyCfg: sharedPolicyCfg{
					Name: "ottl-now",
					Type: OTTLCondition,
					OTTLConditionCfg: OTTLConditionCfg{
						ErrorMode:      ottl.IgnoreError,
						SpanConditions: []string{`Now() > start_time`},
					},
				},
			},
		},
	}

	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	sp := p.(*shardedProcessor)
	tsp := sp.shards[0]
	tsp.tickChan = make(chan chan struct{})
	require.NoError(t, sp.Start(t.Context(), host))
	defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()

	// Must gracefully fall back to full readback instead of failing startup.
	assert.Nil(t, tsp.policySummarizer)

	id := pcommon.TraceID{20}
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(id, "s", ptrace.StatusCodeOk, "", "")))
	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
		if sink.SpanCount() == 1 {
			break
		}
	}
	require.Equal(t, 1, sink.SpanCount())
}

func TestTailStoragePolicySummaryDynamicPolicyReload(t *testing.T) {
	enableTailStorageGate(t)
	storageID := component.MustNewID("tracking_tail_storage")
	storage := newTrackingBatchStorage()
	host := &summaryTestHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{storageID: storage},
	}

	sink := new(consumertest.TracesSink)
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		TailStorageID:    &storageID,
		PolicyCfgs: []PolicyCfg{
			{
				sharedPolicyCfg: sharedPolicyCfg{
					Name:          "keep-errors",
					Type:          StatusCode,
					StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
				},
			},
		},
	}

	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	sp := p.(*shardedProcessor)
	tsp := sp.shards[0]
	tsp.tickChan = make(chan chan struct{})
	require.NoError(t, sp.Start(t.Context(), host))
	defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()

	// Trace 1 arrives under "keep-errors" with OK status.
	idBefore := pcommon.TraceID{30}
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idBefore, "before", ptrace.StatusCodeOk, "env", "prod")))
	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	// Reload policies to match env=prod instead of ERROR.
	sp.SetSamplingPolicy([]PolicyCfg{
		{
			sharedPolicyCfg: sharedPolicyCfg{
				Name:               "keep-prod",
				Type:               StringAttribute,
				StringAttributeCfg: StringAttributeCfg{Key: "env", Values: []string{"prod"}},
			},
		},
	})

	// Trace 2 arrives under "keep-prod" with env=dev (should be dropped without readback).
	idAfterDrop := pcommon.TraceID{31}
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idAfterDrop, "after-drop", ptrace.StatusCodeOk, "env", "dev")))
	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 2
	}, 2*time.Second, 5*time.Millisecond)

	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
		if sink.SpanCount() == 1 {
			break
		}
	}

	// idBefore must be sampled under the reloaded policy (via fallback TakeMany),
	// while idAfterDrop must be dropped under the reloaded PolicySummarizer without TakeMany.
	require.Equal(t, 1, sink.SpanCount())
	assert.Equal(t, idBefore, sink.AllTraces()[0].ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).TraceID())

	storage.mu.Lock()
	defer storage.mu.Unlock()
	for _, batch := range storage.takeManyBatches {
		assert.NotContains(t, batch, idAfterDrop)
	}
	assert.Contains(t, storage.deleteIDs, idAfterDrop)
}

func TestTailStoragePolicySummaryAppendFailureFallsBackAndCleansCapacity(t *testing.T) {
	enableTailStorageGate(t)

	storageID := component.MustNewID("tracking_tail_storage")
	storage := newTrackingBatchStorage()
	idFirstFail := pcommon.TraceID{40}
	idSecondFail := pcommon.TraceID{41}
	secondAttempts := 0
	storage.appendErrFn = func(id pcommon.TraceID, _ ptrace.Traces) error {
		if id == idFirstFail {
			return errors.New("storage limit reached")
		}
		if id == idSecondFail {
			secondAttempts++
			if secondAttempts == 2 {
				return errors.New("storage limit reached")
			}
		}
		return nil
	}

	host := &summaryTestHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{storageID: storage},
	}

	sink := new(consumertest.TracesSink)
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        10,
		SamplingStrategy: samplingStrategyTraceComplete,
		TailStorageID:    &storageID,
		DecisionCache: DecisionCacheConfig{
			SampledCacheSize:    10,
			NonSampledCacheSize: 10,
		},
		PolicyCfgs: []PolicyCfg{
			{
				sharedPolicyCfg: sharedPolicyCfg{
					Name:          "keep-errors",
					Type:          StatusCode,
					StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
				},
			},
		},
	}

	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	sp := p.(*shardedProcessor)
	tsp := sp.shards[0]
	tsp.tickChan = make(chan chan struct{})
	require.NoError(t, sp.Start(t.Context(), host))
	defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()

	// First fragment fails to persist even though it has ERROR status.
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idFirstFail, "s1", ptrace.StatusCodeError, "", "")))
	// First fragment (OK) persists; second fragment (ERROR) fails to persist.
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idSecondFail, "s2-ok", ptrace.StatusCodeOk, "", "")))
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idSecondFail, "s2-err", ptrace.StatusCodeError, "", "")))

	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 2
	}, 2*time.Second, 5*time.Millisecond)

	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
	}

	// Neither trace should be sampled (unpersisted ERROR spans must not pollute summary).
	assert.Equal(t, 0, sink.SpanCount())
	// Both traces must be evicted from idToTrace so capacity is not leaked.
	assert.Equal(t, int64(0), tsp.tracesOnMemory.Load())
}

func TestTailStoragePolicySummaryDeferredTakeFailureAndEmpty(t *testing.T) {
	enableTailStorageGate(t)

	storageID := component.MustNewID("tracking_tail_storage")
	storage := newTrackingBatchStorage()
	idTakeErr := pcommon.TraceID{50}
	idTakeEmpty := pcommon.TraceID{51}
	idTakeOK := pcommon.TraceID{52}
	storage.takeManyErrByID = map[pcommon.TraceID]error{
		idTakeErr: errors.New("corrupt record"),
	}
	storage.takeManyEmptyID = map[pcommon.TraceID]bool{
		idTakeEmpty: true,
	}

	host := &summaryTestHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{storageID: storage},
	}

	sink := new(consumertest.TracesSink)
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        10,
		SamplingStrategy: samplingStrategyTraceComplete,
		TailStorageID:    &storageID,
		PolicyCfgs: []PolicyCfg{
			{
				sharedPolicyCfg: sharedPolicyCfg{
					Name:          "keep-errors",
					Type:          StatusCode,
					StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
				},
			},
		},
	}

	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	sp := p.(*shardedProcessor)
	tsp := sp.shards[0]
	tsp.tickChan = make(chan chan struct{})
	require.NoError(t, sp.Start(t.Context(), host))
	defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()

	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idTakeErr, "err", ptrace.StatusCodeError, "", "")))
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idTakeEmpty, "empty", ptrace.StatusCodeError, "", "")))
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idTakeOK, "ok", ptrace.StatusCodeError, "", "")))

	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 3
	}, 2*time.Second, 5*time.Millisecond)

	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
	}

	// Only idTakeOK should be exported; idTakeErr and idTakeEmpty must be evicted
	// (only idTakeOK remains in idToTrace since NopCache is used).
	require.Equal(t, 1, sink.SpanCount())
	assert.Equal(t, idTakeOK, sink.AllTraces()[0].ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).TraceID())
	assert.Equal(t, int64(1), tsp.tracesOnMemory.Load())

	// A late OK span for idTakeEmpty must NOT be forwarded as Sampled because
	// idTakeEmpty was dropped instead of retaining a dirty Sampled FinalDecision.
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idTakeEmpty, "late-ok", ptrace.StatusCodeOk, "", "")))
	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 2
	}, 2*time.Second, 5*time.Millisecond)
	assert.Equal(t, 1, sink.SpanCount())
}

func TestTailStoragePolicySummaryDisabledForPartialReadAndQuotaPolicies(t *testing.T) {
	enableTailStorageGate(t)

	t.Run("partial_read_storage", func(t *testing.T) {
		storageID := component.MustNewID("tracking_tail_storage")
		storage := newTrackingBatchStorage()
		storage.mayPartial = true
		host := &summaryTestHost{
			Host:       componenttest.NewNopHost(),
			extensions: map[component.ID]component.Component{storageID: storage},
		}
		cfg := Config{
			DecisionWait:     time.Second,
			NumTraces:        10,
			SamplingStrategy: samplingStrategyTraceComplete,
			TailStorageID:    &storageID,
			PolicyCfgs: []PolicyCfg{
				{sharedPolicyCfg: sharedPolicyCfg{Name: "err", Type: StatusCode, StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}}}},
			},
		}
		p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), new(consumertest.TracesSink), cfg)
		require.NoError(t, err)
		sp := p.(*shardedProcessor)
		require.NoError(t, sp.Start(t.Context(), host))
		defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()
		assert.Nil(t, sp.shards[0].policySummarizer)
	})

	t.Run("quota_policy_rate_limiting", func(t *testing.T) {
		storageID := component.MustNewID("tracking_tail_storage")
		storage := newTrackingBatchStorage()
		host := &summaryTestHost{
			Host:       componenttest.NewNopHost(),
			extensions: map[component.ID]component.Component{storageID: storage},
		}
		cfg := Config{
			DecisionWait:     time.Second,
			NumTraces:        10,
			SamplingStrategy: samplingStrategyTraceComplete,
			TailStorageID:    &storageID,
			PolicyCfgs: []PolicyCfg{
				{sharedPolicyCfg: sharedPolicyCfg{Name: "rl", Type: RateLimiting, RateLimitingCfg: RateLimitingCfg{SpansPerSecond: 10}}},
			},
		}
		p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), new(consumertest.TracesSink), cfg)
		require.NoError(t, err)
		sp := p.(*shardedProcessor)
		require.NoError(t, sp.Start(t.Context(), host))
		defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()
		assert.Nil(t, sp.shards[0].policySummarizer)
	})
}

func TestTailStoragePolicySummaryWithDecisionCacheNoDuplicateDelete(t *testing.T) {
	enableTailStorageGate(t)

	storageID := component.MustNewID("tracking_tail_storage")
	storage := newTrackingBatchStorage()
	host := &summaryTestHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{storageID: storage},
	}

	sink := new(consumertest.TracesSink)
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        10,
		SamplingStrategy: samplingStrategyTraceComplete,
		TailStorageID:    &storageID,
		DecisionCache: DecisionCacheConfig{
			SampledCacheSize:    10,
			NonSampledCacheSize: 10,
		},
		PolicyCfgs: []PolicyCfg{
			{sharedPolicyCfg: sharedPolicyCfg{Name: "err", Type: StatusCode, StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}}}},
		},
	}

	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	sp := p.(*shardedProcessor)
	tsp := sp.shards[0]
	tsp.tickChan = make(chan chan struct{})
	require.NoError(t, sp.Start(t.Context(), host))
	defer func() { require.NoError(t, sp.Shutdown(t.Context())) }()

	idDrop := pcommon.TraceID{60}
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idDrop, "ok", ptrace.StatusCodeOk, "", "")))
	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
	}

	storage.mu.Lock()
	defer storage.mu.Unlock()
	assert.Empty(t, storage.takeManyBatches)
	deleteCount := 0
	for _, id := range storage.deleteIDs {
		if id == idDrop {
			deleteCount++
		}
	}
	assert.Equal(t, 1, deleteCount, "dropped trace should be deleted from storage exactly once")
}

func TestTailStoragePolicySummaryFeatureGateDisabled(t *testing.T) {
	enableTailStorageOnlyGate(t)
	setFeatureGateForTest(t, metadata.ProcessorTailSamplingTailstorageingestevalFeatureGate.ID(), false)

	storageID := component.MustNewID("tracking_tail_storage")
	storage := newTrackingBatchStorage()
	host := &summaryTestHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{storageID: storage},
	}

	sink := new(consumertest.TracesSink)
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        10,
		SamplingStrategy: samplingStrategyTraceComplete,
		TailStorageID:    &storageID,
		PolicyCfgs: []PolicyCfg{
			{sharedPolicyCfg: sharedPolicyCfg{Name: "err", Type: StatusCode, StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}}}},
		},
	}

	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	sp := p.(*shardedProcessor)
	tsp := sp.shards[0]
	tsp.tickChan = make(chan chan struct{})
	require.NoError(t, sp.Start(t.Context(), host))
	shutDown := false
	defer func() {
		if !shutDown {
			require.NoError(t, sp.Shutdown(t.Context()))
		}
	}()

	// With the feature gate off (default alpha), PolicySummarizer stays disabled
	// and dropped traces go through the original full-readback path.
	assert.Nil(t, tsp.policySummarizer)

	idDrop := pcommon.TraceID{70}
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idDrop, "ok", ptrace.StatusCodeOk, "", "")))
	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
	}

	assert.Equal(t, 0, sink.SpanCount())
	storage.mu.Lock()
	require.Len(t, storage.takeManyBatches, 1)
	assert.Equal(t, []pcommon.TraceID{idDrop}, storage.takeManyBatches[0])
	storage.mu.Unlock()

	// Dynamic policy reload must also keep policySummarizer disabled when the gate is off.
	sp.SetSamplingPolicy([]PolicyCfg{
		{sharedPolicyCfg: sharedPolicyCfg{Name: "err2", Type: StatusCode, StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}}}},
	})
	idDrop2 := pcommon.TraceID{71}
	require.NoError(t, sp.ConsumeTraces(t.Context(), makeSingleSpanTrace(idDrop2, "ok2", ptrace.StatusCodeOk, "", "")))
	require.Eventually(t, func() bool {
		return tsp.tracesOnMemory.Load() == 2
	}, 2*time.Second, 5*time.Millisecond)

	for range 3 {
		done := make(chan struct{})
		tsp.tickChan <- done
		<-done
	}

	assert.Equal(t, 0, sink.SpanCount())
	storage.mu.Lock()
	require.Len(t, storage.takeManyBatches, 2)
	assert.Equal(t, []pcommon.TraceID{idDrop2}, storage.takeManyBatches[1])
	storage.mu.Unlock()

	require.NoError(t, sp.Shutdown(t.Context()))
	shutDown = true
	assert.Nil(t, tsp.policySummarizer)
}
