// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package tailsamplingprocessor

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/featuregate"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/processortest"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/sampling"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/pkg/samplingpolicy"
)

// withManualTicks makes ingestion synchronous and ticks explicit while
// keeping the real decision batcher, so decision_wait counts ticks.
func withManualTicks(c *testTSPController) Option {
	return func(tsp *tailSamplingSpanProcessor) {
		tsp.tickChan = make(chan chan struct{})
		c.tickChan = tsp.tickChan
		tsp.workChan = make(chan []traceBatch)
		tsp.tickerFrequency = time.Hour
	}
}

type spanCounter struct {
	mu    sync.Mutex
	spans map[pcommon.SpanID]int
	body  map[pcommon.SpanID]string
}

func newSpanCounter() *spanCounter {
	return &spanCounter{spans: map[pcommon.SpanID]int{}, body: map[pcommon.SpanID]string{}}
}

func (*spanCounter) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (s *spanCounter) ConsumeTraces(_ context.Context, td ptrace.Traces) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, span := range ss.Spans().All() {
				s.spans[span.SpanID()]++
				s.body[span.SpanID()] = fmt.Sprintf("%v|%s|%v|%v|%d", rs.Resource().Attributes().AsRaw(), ss.Scope().Name(),
					span.Name(), span.Attributes().AsRaw(), span.Status().Code())
			}
		}
	}
	return nil
}

func (s *spanCounter) snapshot() (map[pcommon.SpanID]int, map[pcommon.SpanID]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	spans := make(map[pcommon.SpanID]int, len(s.spans))
	for k, v := range s.spans {
		spans[k] = v
	}
	body := make(map[pcommon.SpanID]string, len(s.body))
	for k, v := range s.body {
		body[k] = v
	}
	return spans, body
}

// genSteps produces requests grouped by tick. Spans of one trace spread over
// several requests and ticks, some after the trace is decided.
func genSteps(r *rand.Rand, numTraces, numSteps int) [][]ptrace.Traces {
	type genSpan struct {
		trace   pcommon.TraceID
		span    pcommon.SpanID
		root    bool
		service int
	}
	perStep := make([][]genSpan, numSteps)
	var spanSeq uint64
	for range numTraces {
		var id pcommon.TraceID
		for i := range id {
			id[i] = byte(r.IntN(256))
		}
		first := r.IntN(numSteps)
		n := 1 + r.IntN(8)
		for k := range n {
			step := min(numSteps-1, first+r.IntN(4))
			spanSeq++
			var sid pcommon.SpanID
			for i := range 8 {
				sid[i] = byte(spanSeq >> (8 * i))
			}
			perStep[step] = append(perStep[step], genSpan{trace: id, span: sid, root: k == 0, service: r.IntN(3)})
		}
	}

	steps := make([][]ptrace.Traces, numSteps)
	for s, spans := range perStep {
		r.Shuffle(len(spans), func(i, j int) { spans[i], spans[j] = spans[j], spans[i] })
		for len(spans) > 0 {
			n := min(len(spans), 1+r.IntN(12))
			td := ptrace.NewTraces()
			for _, gs := range spans[:n] {
				rs := td.ResourceSpans().AppendEmpty()
				rs.Resource().Attributes().PutStr("service.name", fmt.Sprintf("svc-%d", gs.service))
				ss := rs.ScopeSpans().AppendEmpty()
				ss.Scope().SetName("scope")
				span := ss.Spans().AppendEmpty()
				span.SetTraceID(gs.trace)
				span.SetSpanID(gs.span)
				if !gs.root {
					span.SetParentSpanID(pcommon.SpanID{1})
				}
				span.SetName(fmt.Sprintf("op-%d", r.IntN(5)))
				start := time.Unix(1700000000, 0).Add(time.Duration(r.IntN(300)) * time.Millisecond)
				span.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
				span.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Duration(r.IntN(150)) * time.Millisecond)))
				if r.IntN(20) == 0 {
					span.Status().SetCode(ptrace.StatusCodeError)
				}
				span.Attributes().PutInt("http.status_code", int64(200+100*r.IntN(4)))
				span.Attributes().PutStr("env", []string{"prod", "dev", "test"}[r.IntN(3)])
				span.Attributes().PutBool("debug", r.IntN(10) == 0)
				span.Attributes().PutStr("payload", string(make([]byte, r.IntN(200))))
			}
			spans = spans[n:]
			steps[s] = append(steps[s], td)
		}
	}
	return steps
}

func spoolOf(p processor.Traces) *spool.Spool {
	return p.(*shardedProcessor).shards[0].spool
}

// waitSpoolTaken waits until the loop has taken every registered record. A
// tick requested afterwards runs once the last one is processed.
func waitSpoolTaken(t *testing.T, p processor.Traces) {
	sp := spoolOf(p)
	require.Eventually(t, func() bool { return sp.Stats().UnprocessedRecords == 0 }, 10*time.Second, 100*time.Microsecond)
}

func newDiffProcessor(t *testing.T, cfg Config, next consumer.Traces) (processor.Traces, *testTSPController) {
	c := newTestTSPController()
	cfg.Options = append([]Option{withManualTicks(c)}, cfg.Options...)
	p, err := newTracesProcessor(context.Background(), processortest.NewNopSettings(metadata.Type), next, cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background(), componenttest.NewNopHost()))
	return p, c
}

func onlinePolicies() []PolicyCfg {
	return []PolicyCfg{
		{sharedPolicyCfg: sharedPolicyCfg{Name: "errors", Type: StatusCode, StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}}}},
		{sharedPolicyCfg: sharedPolicyCfg{Name: "slow", Type: Latency, LatencyCfg: LatencyCfg{ThresholdMs: 100}}},
		{sharedPolicyCfg: sharedPolicyCfg{Name: "sample", Type: Probabilistic, ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 10}}},
	}
}

func richPolicies() []PolicyCfg {
	return []PolicyCfg{
		{sharedPolicyCfg: sharedPolicyCfg{Name: "prod-5xx", Type: And}, AndCfg: AndCfg{SubPolicyCfg: []AndSubPolicyCfg{
			{sharedPolicyCfg: sharedPolicyCfg{Name: "prod", Type: StringAttribute, StringAttributeCfg: StringAttributeCfg{Key: "env", Values: []string{"prod"}}}},
			{sharedPolicyCfg: sharedPolicyCfg{Name: "5xx", Type: NumericAttribute, NumericAttributeCfg: NumericAttributeCfg{Key: "http.status_code", MinValue: 500, MaxValue: 599}}},
		}}},
		{sharedPolicyCfg: sharedPolicyCfg{Name: "drop-debug", Type: Drop}, DropCfg: DropCfg{SubPolicyCfg: []AndSubPolicyCfg{
			{sharedPolicyCfg: sharedPolicyCfg{Name: "debug", Type: BooleanAttribute, BooleanAttributeCfg: BooleanAttributeCfg{Key: "debug", Value: true}}},
			{sharedPolicyCfg: sharedPolicyCfg{Name: "big", Type: SpanCount, SpanCountCfg: SpanCountCfg{MinSpans: 4}}},
		}}},
		{sharedPolicyCfg: sharedPolicyCfg{Name: "not-svc0", Type: Not}, NotCfg: NotCfg{SubPolicy: NotSubPolicyCfg{
			sharedPolicyCfg: sharedPolicyCfg{Name: "svc0", Type: StringAttribute, StringAttributeCfg: StringAttributeCfg{Key: "service.name", Values: []string{"svc-0"}}},
		}}},
		{sharedPolicyCfg: sharedPolicyCfg{Name: "ottl", Type: OTTLCondition, OTTLConditionCfg: OTTLConditionCfg{
			ErrorMode: "ignore", SpanConditions: []string{`name == "op-3" and attributes["env"] == "test"`},
		}}},
		{sharedPolicyCfg: sharedPolicyCfg{Name: "composite", Type: Composite}, CompositeCfg: CompositeCfg{
			MaxTotalSpansPerSecond: 1 << 40,
			PolicyOrder:            []string{"slow-200", "errors"},
			SubPolicyCfg: []CompositeSubPolicyCfg{
				{sharedPolicyCfg: sharedPolicyCfg{Name: "slow-200", Type: Latency, LatencyCfg: LatencyCfg{ThresholdMs: 200}}},
				{sharedPolicyCfg: sharedPolicyCfg{Name: "errors", Type: StatusCode, StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}}}},
			},
			RateAllocation: []RateAllocationCfg{{Policy: "slow-200", Percent: 50}, {Policy: "errors", Percent: 50}},
		}},
	}
}

func TestSpoolMatchesInMemoryProcessor(t *testing.T) {
	base := Config{
		DecisionWait:     2 * time.Second,
		NumTraces:        1000,
		SamplingStrategy: samplingStrategyTraceComplete,
		PolicyCfgs:       onlinePolicies(),
	}
	cases := []struct {
		name   string
		mutate func(*Config)
		// pressure means the decision caches or num_traces evict entries.
		// The restart then only approximates their order, so the outputs
		// may differ for traces at the eviction boundary.
		pressure bool
	}{
		{name: "online", mutate: func(*Config) {}},
		{name: "capacity eviction", pressure: true, mutate: func(c *Config) {
			c.NumTraces = 40
		}},
		{name: "small caches and size limit", pressure: true, mutate: func(c *Config) {
			c.DecisionCache = DecisionCacheConfig{SampledCacheSize: 30, NonSampledCacheSize: 30}
			c.MaximumTraceSizeBytes = 1200
			c.DecisionWaitAfterRootReceived = time.Second
		}},
		{name: "caches and size limit", mutate: func(c *Config) {
			c.DecisionCache = DecisionCacheConfig{SampledCacheSize: 1000, NonSampledCacheSize: 1000}
			c.MaximumTraceSizeBytes = 1200
			c.DecisionWaitAfterRootReceived = time.Second
		}},
		{name: "rich policies", mutate: func(c *Config) {
			c.PolicyCfgs = richPolicies()
			c.DecisionCache = DecisionCacheConfig{SampledCacheSize: 1000}
		}},
		{name: "rich policies first match", mutate: func(c *Config) {
			c.PolicyCfgs = richPolicies()
			c.SampleOnFirstMatch = true
		}},
	}
	for _, tc := range cases {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s restart=%v", tc.name, restart), func(t *testing.T) {
				for seed := range uint64(5) {
					cfg := base
					tc.mutate(&cfg)
					runSpoolDiff(t, cfg, seed, restart, !(restart && tc.pressure))
				}
			})
		}
	}
}

func TestSpoolConfigValidation(t *testing.T) {
	valid := func() Config {
		return Config{
			DecisionWait:     time.Second,
			NumTraces:        10,
			SamplingStrategy: samplingStrategyTraceComplete,
			PolicyCfgs:       onlinePolicies(),
			Spool:            &SpoolConfig{Directory: t.TempDir()},
		}
	}
	require.NoError(t, func() error { c := valid(); return c.Validate() }())

	cases := map[string]func(*Config){
		"directory":    func(c *Config) { c.Spool.Directory = "" },
		"shards":       func(c *Config) { c.NumShards = 2 },
		"span ingest":  func(c *Config) { c.SamplingStrategy = samplingStrategySpanIngest },
		"read retries": func(c *Config) { c.Spool.ReadRetries = -1 },
		"block without sampled cache": func(c *Config) {
			c.BlockOnOverflow = true
			c.DecisionCache.NonSampledCacheSize = 10
		},
		"block without non-sampled cache": func(c *Config) {
			c.BlockOnOverflow = true
			c.DecisionCache.SampledCacheSize = 10
		},
	}
	for name, mutate := range cases {
		c := valid()
		mutate(&c)
		require.Error(t, c.Validate(), name)
	}
}

func TestSpoolClockConditions(t *testing.T) {
	for _, tc := range []struct {
		condition     string
		event, reject bool
	}{
		{`end_time > Now()`, false, true},
		{`UUIDv7() == name`, false, true},
		{`UUID() == name`, false, true},
		{`Year(Now ()) > 0`, true, true},
		{`Year(Time("01-10","%m-%d","UTC")) == 2026`, false, true},
		{`Year(Time("0000-01-10","%F","UTC")) == 2026`, false, true},
		{`Year(Time(name,"%Y-%m-%d","UTC")) == 2026`, false, true},
		{`Year(Time("2026-01-10","%Y-%m-%d","UTC")) == 2026`, false, false},
		{`name == "Now("`, true, false},
	} {
		t.Run(tc.condition, func(t *testing.T) {
			cond := OTTLConditionCfg{}
			if tc.event {
				cond.SpanEventConditions = []string{tc.condition}
			} else {
				cond.SpanConditions = []string{tc.condition}
			}
			policy := sharedPolicyCfg{Name: "condition", Type: OTTLCondition, OTTLConditionCfg: cond}
			cfg := Config{
				DecisionWait: time.Second, NumTraces: 10, SamplingStrategy: samplingStrategyTraceComplete,
				Spool: &SpoolConfig{Directory: t.TempDir()},
				PolicyCfgs: []PolicyCfg{{
					sharedPolicyCfg: sharedPolicyCfg{Name: "outer", Type: And},
					AndCfg:          AndCfg{SubPolicyCfg: []AndSubPolicyCfg{{sharedPolicyCfg: policy}}},
				}},
			}
			for _, spooled := range []bool{true, false} {
				if !spooled {
					cfg.Spool = nil
				}
				p, err := newTracesProcessor(context.Background(), processortest.NewNopSettings(metadata.Type), newSpanCounter(), cfg)
				require.NoError(t, err)
				err = p.Start(context.Background(), componenttest.NewNopHost())
				if spooled && tc.reject {
					require.ErrorContains(t, err, "decision time")
					require.ErrorContains(t, err, "outer")
					continue
				}
				require.NoError(t, err)
				require.NoError(t, p.Shutdown(context.Background()))
			}
		})
	}
}

type clockPolicyExtension struct{ extension }

func (*clockPolicyExtension) NewEvaluator(string, map[string]any) (samplingpolicy.Evaluator, error) {
	return sampling.NewOTTLConditionFilter(processortest.NewNopSettings(metadata.Type).TelemetrySettings, []string{"end_time > Now ()"}, nil, "ignore")
}

type clockExtensionHost struct{}

func (clockExtensionHost) GetExtensions() map[component.ID]component.Component {
	return map[component.ID]component.Component{testExtensionID: &clockPolicyExtension{}}
}

func TestSpoolClockConditionFromExtension(t *testing.T) {
	cfg := Config{DecisionWait: time.Second, NumTraces: 10, SamplingStrategy: samplingStrategyTraceComplete,
		Spool:      &SpoolConfig{Directory: t.TempDir()},
		PolicyCfgs: []PolicyCfg{{sharedPolicyCfg: sharedPolicyCfg{Name: "extension-policy", Type: PolicyType(testExtensionID.String())}}}}
	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), newSpanCounter(), cfg)
	require.NoError(t, err)
	err = p.Start(t.Context(), clockExtensionHost{})
	require.ErrorContains(t, err, "extension-policy")
	require.ErrorContains(t, err, "Now")
}

func newAlwaysSampleSpool(t *testing.T, sink *spanCounter, opts ...func(*Config)) (processor.Traces, *testTSPController) {
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        1000,
		SamplingStrategy: samplingStrategyTraceComplete,
		PolicyCfgs:       []PolicyCfg{{sharedPolicyCfg: sharedPolicyCfg{Name: "all", Type: AlwaysSample}}},
		Spool:            &SpoolConfig{Directory: t.TempDir()},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return newDiffProcessor(t, cfg, sink)
}

func TestSpoolDeliversDataModifiedUpstream(t *testing.T) {
	sink := newSpanCounter()
	p, c := newAlwaysSampleSpool(t, sink)
	defer func() { require.NoError(t, p.Shutdown(context.Background())) }()

	td := ptrace.NewTraces()
	for i := range 2 {
		span := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.SetTraceID(pcommon.TraceID{1})
		span.SetSpanID(pcommon.SpanID{byte(i + 1)})
		span.Attributes().PutStr("k", "received")
	}
	// What a processor in front of tail_sampling does to the same object.
	td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("k", "modified")
	td.ResourceSpans().RemoveIf(func(rs ptrace.ResourceSpans) bool {
		return rs.ScopeSpans().At(0).Spans().At(0).SpanID() == pcommon.SpanID{2}
	})

	require.NoError(t, p.ConsumeTraces(context.Background(), td))
	waitSpoolTaken(t, p)
	for range 2 {
		c.waitForTick()
	}
	require.Eventually(t, func() bool {
		spans, _ := sink.snapshot()
		return len(spans) > 0
	}, 5*time.Second, time.Millisecond)
	spans, body := sink.snapshot()
	require.Equal(t, map[pcommon.SpanID]int{{1}: 1}, spans)
	require.Contains(t, body[pcommon.SpanID{1}], "k:modified")
}

func TestSpoolRejectsExpiredRequest(t *testing.T) {
	p, _ := newAlwaysSampleSpool(t, newSpanCounter())
	defer func() { require.NoError(t, p.Shutdown(context.Background())) }()

	td := ptrace.NewTraces()
	td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetTraceID(pcommon.TraceID{1})
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	require.ErrorIs(t, p.ConsumeTraces(expired, td), context.DeadlineExceeded)
	require.Zero(t, spoolOf(p).Stats().Registered)
}

func runSpoolDiff(t *testing.T, cfg Config, seed uint64, restart, exact bool) {
	r := rand.New(rand.NewPCG(seed, 42))
	steps := genSteps(r, 300, 12)
	numBatches := int(cfg.DecisionWait.Seconds())

	// cfg.Spool only carries options for the spooled side.
	spoolCfg := cfg
	spoolCfg.Spool = &SpoolConfig{}
	if cfg.Spool != nil {
		*spoolCfg.Spool = *cfg.Spool
	}
	spoolCfg.Spool.Directory, spoolCfg.Spool.SegmentSize, spoolCfg.Spool.CheckpointSize = t.TempDir(), 16<<10, 32<<10
	cfg.Spool = nil
	// The in-memory processor splits requests and decides traces in map
	// order; the spool's fixed order is one of those, which makes the outputs
	// comparable span by span.
	cfg.Options = append(cfg.Options, func(tsp *tailSamplingSpanProcessor) { tsp.fixedOrder = true })

	wantSink := newSpanCounter()
	official, oc := newDiffProcessor(t, cfg, wantSink)

	gotSink := newSpanCounter()
	spooled, sc := newDiffProcessor(t, spoolCfg, gotSink)

	for i, step := range steps {
		for _, td := range step {
			cp := ptrace.NewTraces()
			td.CopyTo(cp)
			require.NoError(t, official.ConsumeTraces(context.Background(), cp))
			require.NoError(t, spooled.ConsumeTraces(context.Background(), td))
		}
		waitSpoolTaken(t, spooled)
		oc.waitForTick()
		sc.waitForTick()
		if restart && i == len(steps)/2 {
			// Pending traces get a full decision_wait after the restart, so
			// both sides first decide everything pending.
			require.NoError(t, spooled.Shutdown(context.Background()))
			spooled, sc = newDiffProcessor(t, spoolCfg, gotSink)
			for range numBatches + 1 {
				oc.waitForTick()
				sc.waitForTick()
			}
		}
	}
	for range numBatches + 1 {
		oc.waitForTick()
		sc.waitForTick()
	}

	sp := spooled.(*shardedProcessor).shards[0].spool
	require.Eventually(t, func() bool {
		st := sp.Stats()
		return st.ReadyRecords == 0 && st.LiveRecords == 0
	}, 10*time.Second, 5*time.Millisecond)
	require.NoError(t, official.Shutdown(context.Background()))
	require.NoError(t, spooled.Shutdown(context.Background()))

	want, wantBody := wantSink.snapshot()
	got, gotBody := gotSink.snapshot()
	require.NotEmpty(t, want)
	if !exact {
		var diff int
		for sid, n := range want {
			if got[sid] != n {
				diff++
			}
		}
		for sid := range got {
			if _, ok := want[sid]; !ok {
				diff++
			}
		}
		t.Logf("seed %d: %d of %d delivered spans differ after a restart under eviction pressure", seed, diff, len(want))
		return
	}
	require.Equal(t, want, got, "seed %d: span multiplicity differs", seed)
	require.Equal(t, wantBody, gotBody, "seed %d: span content differs", seed)
}

func TestSpoolConfigNegativeValuesRejected(t *testing.T) {
	base := func() Config {
		return Config{
			DecisionWait:            time.Second,
			NumTraces:               100,
			ExpectedNewTracesPerSec: 10,
			SamplingStrategy:        samplingStrategyTraceComplete,
			Spool:                   &SpoolConfig{Directory: t.TempDir()},
		}
	}
	cases := []struct {
		name   string
		mutate func(*SpoolConfig)
	}{
		{"segment_size", func(s *SpoolConfig) { s.SegmentSize = -1 }},
		{"checkpoint_size", func(s *SpoolConfig) { s.CheckpointSize = -1 }},
		{"max_inflight_records", func(s *SpoolConfig) { s.MaxInflightRecords = -1 }},
		{"max_inflight_bytes", func(s *SpoolConfig) { s.MaxInflightBytes = -1 }},
		{"min_free_disk", func(s *SpoolConfig) { s.MinFreeDisk = -1 }},
		{"max_disk_bytes", func(s *SpoolConfig) { s.MaxDiskBytes = -1 }},
		{"max_disk_bytes_lt_segment_size", func(s *SpoolConfig) { s.SegmentSize = 1024; s.MaxDiskBytes = 512 }},
		{"min_deadline_remaining", func(s *SpoolConfig) { s.MinDeadlineRemaining = -time.Millisecond }},
		{"read_retries", func(s *SpoolConfig) { s.ReadRetries = -1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(cfg.Spool)
			require.Error(t, cfg.Validate())
		})
	}
}

func TestSpoolDropPolicyLateSpanNoWarning(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	set := processortest.NewNopSettings(metadata.Type)
	set.Logger = zap.New(core)

	var c testTSPController
	cfg := Config{
		DecisionWait:            time.Second,
		NumTraces:               100,
		ExpectedNewTracesPerSec: 10,
		SamplingStrategy:        samplingStrategyTraceComplete,
		PolicyCfgs: []PolicyCfg{{
			sharedPolicyCfg: sharedPolicyCfg{
				Name: "drop-all",
				Type: Drop,
			},
			DropCfg: DropCfg{
				SubPolicyCfg: []AndSubPolicyCfg{{
					sharedPolicyCfg: sharedPolicyCfg{Name: "all", Type: AlwaysSample},
				}},
			},
		}},
		Spool:   &SpoolConfig{Directory: t.TempDir()},
		Options: []Option{withManualTicks(&c)},
	}
	sink := newSpanCounter()
	p, err := newTracesProcessor(t.Context(), set, sink, cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.Shutdown(t.Context())) })

	tid := pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	mkSpan := func(sid byte) ptrace.Traces {
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(tid)
		sp.SetSpanID(pcommon.SpanID{sid})
		return td
	}

	require.NoError(t, p.ConsumeTraces(t.Context(), mkSpan(1)))
	waitSpoolTaken(t, p)
	c.waitForTick()
	c.waitForTick()

	// Late span arriving after Drop decision with non_sampled_cache_size == 0.
	require.NoError(t, p.ConsumeTraces(t.Context(), mkSpan(2)))
	waitSpoolTaken(t, p)
	require.Empty(t, logs.FilterMessage("Unexpected sampling decision").All())
}

func TestShutdownDuringRestoreSpoolDoesNotEnterIter(t *testing.T) {
	dir := t.TempDir()
	mkCfg := func(c *testTSPController) Config {
		return Config{
			DecisionWait:            time.Second,
			NumTraces:               100,
			ExpectedNewTracesPerSec: 10,
			SamplingStrategy:        samplingStrategyTraceComplete,
			PolicyCfgs: []PolicyCfg{{
				sharedPolicyCfg: sharedPolicyCfg{
					Name:          "errors",
					Type:          StatusCode,
					StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
				},
			}},
			Spool:   &SpoolConfig{Directory: dir},
			Options: []Option{withManualTicks(c)},
		}
	}
	mkSpan := func(tidByte, sidByte byte, isErr bool) ptrace.Traces {
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(pcommon.TraceID{tidByte})
		sp.SetSpanID(pcommon.SpanID{sidByte})
		if isErr {
			sp.Status().SetCode(ptrace.StatusCodeError)
		}
		return td
	}

	// Run 1: ingest two fragments of trace 1 (normal + ERROR) and shut down before decision.
	var c1 testTSPController
	p1, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), newSpanCounter(), mkCfg(&c1))
	require.NoError(t, err)
	require.NoError(t, p1.Start(t.Context(), componenttest.NewNopHost()))
	require.NoError(t, p1.ConsumeTraces(t.Context(), mkSpan(1, 1, false)))
	require.NoError(t, p1.ConsumeTraces(t.Context(), mkSpan(1, 2, true)))
	waitSpoolTaken(t, p1)
	require.NoError(t, p1.Shutdown(t.Context()))

	// Run 2: pre-cancel BeginStop before loop runs restoreSpool, also wake spoolWake with a new record,
	// then shut down. loop() must exit without entering iter() or advancing WAL watermarks.
	var c2 testTSPController
	p2, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), newSpanCounter(), mkCfg(&c2))
	require.NoError(t, err)
	tsp2 := p2.(*shardedProcessor).shards[0]
	recovered, err := tsp2.startSpool()
	require.NoError(t, err)
	tsp2.recovered = recovered
	tsp2.doneChan = make(chan struct{})
	tsp2.spool.BeginStop()
	require.NoError(t, p2.ConsumeTraces(t.Context(), mkSpan(2, 3, false)))
	close(tsp2.workChan)
	go tsp2.loop()
	<-tsp2.doneChan
	require.NoError(t, tsp2.spool.Stop())

	// Run 3: full recovery and decision must still sample both spans of trace 1 cleanly.
	var c3 testTSPController
	sink3 := newSpanCounter()
	p3, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink3, mkCfg(&c3))
	require.NoError(t, err)
	require.NoError(t, p3.Start(t.Context(), componenttest.NewNopHost()))
	waitSpoolTaken(t, p3)
	c3.waitForTick()
	c3.waitForTick()
	sp3 := p3.(*shardedProcessor).shards[0].spool
	require.Eventually(t, func() bool {
		st := sp3.Stats()
		return st.ReadyRecords == 0 && st.LiveRecords == 0
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, p3.Shutdown(t.Context()))

	got, _ := sink3.snapshot()
	require.Equal(t, 1, got[pcommon.SpanID{1}])
	require.Equal(t, 1, got[pcommon.SpanID{2}])
	require.Zero(t, got[pcommon.SpanID{3}])
}

func TestSpoolEmptyTracesIgnored(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		DecisionWait:     2 * time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		Spool:            &SpoolConfig{Directory: dir},
		PolicyCfgs: []PolicyCfg{{
			sharedPolicyCfg: sharedPolicyCfg{Name: "always", Type: AlwaysSample},
		}},
	}
	sink := newSpanCounter()
	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.Shutdown(t.Context())) })

	// Empty Traces (0 spans) and ResourceSpans with empty ScopeSpans must be ignored.
	require.NoError(t, p.ConsumeTraces(t.Context(), ptrace.NewTraces()))
	emptyRS := ptrace.NewTraces()
	emptyRS.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	require.NoError(t, p.ConsumeTraces(t.Context(), emptyRS))

	sp := p.(*shardedProcessor).shards[0].spool
	require.EqualValues(t, 0, sp.Stats().Registered)
	require.Equal(t, 0, sp.Stats().LiveRecords)
}

func TestSpoolBlockOnOverflowRejectsZeroNumTraces(t *testing.T) {
	cfg := Config{
		DecisionWait:     2 * time.Second,
		NumTraces:        0,
		BlockOnOverflow:  true,
		SamplingStrategy: samplingStrategyTraceComplete,
		DecisionCache: DecisionCacheConfig{
			SampledCacheSize:    100,
			NonSampledCacheSize: 100,
		},
		Spool: &SpoolConfig{Directory: t.TempDir()},
	}
	require.ErrorContains(t, cfg.Validate(), "num_traces")
}

func TestSpoolBackpressureDoesNotMutateInputTraces(t *testing.T) {
	cfg := Config{
		DecisionWait:     2 * time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		PolicyCfgs: []PolicyCfg{{
			sharedPolicyCfg: sharedPolicyCfg{Name: "always", Type: AlwaysSample},
		}},
		Spool: &SpoolConfig{
			Directory:   t.TempDir(),
			MinFreeDisk: 1 << 60, // Guaranteed to trigger ErrBackpressure in Admit.
		},
	}
	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), newSpanCounter(), cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.Shutdown(t.Context())) })

	tid := pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	sid := pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, 8}
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(tid)
	sp.SetSpanID(sid)
	sp.SetName("keep-me")

	err = p.ConsumeTraces(t.Context(), td)
	require.ErrorIs(t, err, spool.ErrBackpressure)
	// Input trace spans must remain intact when rejected before registration.
	require.Equal(t, 1, td.SpanCount())
	got := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	require.Equal(t, tid, got.TraceID())
	require.Equal(t, sid, got.SpanID())
	require.Equal(t, "keep-me", got.Name())
}

func TestSpoolEvictedTraceIDReentryNotDecidedEarlyByStaleBatch(t *testing.T) {
	var c testTSPController
	cfg := Config{
		DecisionWait:     2 * time.Second,
		NumTraces:        1,
		SamplingStrategy: samplingStrategyTraceComplete,
		PolicyCfgs: []PolicyCfg{{
			sharedPolicyCfg: sharedPolicyCfg{
				Name:          "err",
				Type:          StatusCode,
				StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
			},
		}},
		Spool:   &SpoolConfig{Directory: t.TempDir()},
		Options: []Option{withManualTicks(&c)},
	}
	sink := newSpanCounter()
	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.Shutdown(t.Context())) })

	mkSpan := func(tid pcommon.TraceID, sid byte, isErr bool) ptrace.Traces {
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(tid)
		sp.SetSpanID(pcommon.SpanID{sid})
		if isErr {
			sp.Status().SetCode(ptrace.StatusCodeError)
		}
		return td
	}

	tidA := pcommon.TraceID{0xA}
	tidB := pcommon.TraceID{0xB}

	// Tick 0: A enters (scheduled for batch 0+2=2).
	require.NoError(t, p.ConsumeTraces(t.Context(), mkSpan(tidA, 1, false)))
	waitSpoolTaken(t, p)

	// Advance 1 tick so B and the re-entering A belong to batch 1+2=3, while stale A was in batch 2.
	c.waitForTick()

	// B evicts A (NumTraces=1); then A re-enters with an OK span.
	require.NoError(t, p.ConsumeTraces(t.Context(), mkSpan(tidB, 2, false)))
	waitSpoolTaken(t, p)
	require.NoError(t, p.ConsumeTraces(t.Context(), mkSpan(tidA, 3, false)))
	waitSpoolTaken(t, p)

	// Tick 2 fires: stale batch for old A must NOT decide the new A early!
	c.waitForTick()

	// Now an ERROR span for the new A arrives before batch 3 fires.
	require.NoError(t, p.ConsumeTraces(t.Context(), mkSpan(tidA, 4, true)))
	waitSpoolTaken(t, p)

	// Advance ticks so batch 3 decides the new A as sampled.
	c.waitForTick()
	c.waitForTick()
	require.Eventually(t, func() bool {
		spans, _ := sink.snapshot()
		return len(spans) == 2
	}, 5*time.Second, 10*time.Millisecond)
}

func TestSpoolRegisterAdmittedFailureDoesNotMutateInputTraces(t *testing.T) {
	var c testTSPController
	// Create a trace payload to measure its exact marshaled size.
	mkTrace := func(tid byte, sid byte, name string) ptrace.Traces {
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(pcommon.TraceID{tid, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
		sp.SetSpanID(pcommon.SpanID{sid, 1, 2, 3, 4, 5, 6, 7})
		sp.SetName(name)
		return td
	}
	sample := mkTrace(1, 1, "first-span")
	raw, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(sample)
	require.NoError(t, err)

	// Allow 2 traces across 2 segments on disk, reject the 3rd inside
	// RegisterAdmitted (MaxDiskBytes), while CheckSize passes because each
	// individual request fits within MaxDiskBytes.
	maxDisk := 2*int64(len(raw)) + int64(len(raw))/2
	sink := newSpanCounter()
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		PolicyCfgs: []PolicyCfg{{
			sharedPolicyCfg: sharedPolicyCfg{Name: "always", Type: AlwaysSample},
		}},
		Spool: &SpoolConfig{
			Directory:    t.TempDir(),
			SegmentSize:  int64(len(raw)),
			MaxDiskBytes: maxDisk,
		},
		Options: []Option{withManualTicks(&c)},
	}
	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.Shutdown(t.Context())) })

	// 1st and 2nd requests fill seg 1 (sealed) and seg 2 (active) and stay pending.
	require.NoError(t, p.ConsumeTraces(t.Context(), sample))
	waitSpoolTaken(t, p)
	require.NoError(t, p.ConsumeTraces(t.Context(), mkTrace(2, 2, "second-span")))
	waitSpoolTaken(t, p)

	// 3rd request passes Admit and CheckSize, then fails in RegisterAdmitted due to MaxDiskBytes.
	td3 := mkTrace(3, 3, "retry-me")
	wantTID := td3.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).TraceID()
	wantSID := td3.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SpanID()

	err = p.ConsumeTraces(t.Context(), td3)
	require.ErrorIs(t, err, spool.ErrBackpressure)

	// Input td3 must remain completely intact (not zeroed by MoveTo).
	require.Equal(t, 1, td3.SpanCount())
	got := td3.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	require.Equal(t, wantTID, got.TraceID())
	require.Equal(t, wantSID, got.SpanID())
	require.Equal(t, "retry-me", got.Name())

	// Drain 1st & 2nd requests so sealed seg 1 is reclaimed and disk space frees,
	// then retry using the EXACT same td3.
	for range 3 {
		c.waitForTick()
	}
	require.Eventually(t, func() bool {
		return spoolOf(p).Stats().LiveRecords == 0
	}, 5*time.Second, 10*time.Millisecond)

	require.NoError(t, p.ConsumeTraces(t.Context(), td3))
	waitSpoolTaken(t, p)
	for range 3 {
		c.waitForTick()
	}
	require.Eventually(t, func() bool {
		spans, _ := sink.snapshot()
		return spans[wantSID] == 1
	}, 5*time.Second, 10*time.Millisecond)
}

func TestSpoolValidateRejectsIncompatibleFeatureGates(t *testing.T) {
	for _, gate := range []*featuregate.Gate{
		metadata.ProcessorTailsamplingprocessorRecordpolicyFeatureGate,
		metadata.ProcessorTailsamplingprocessorUsetracestateFeatureGate,
	} {
		t.Run(gate.ID(), func(t *testing.T) {
			prev := gate.IsEnabled()
			require.NoError(t, featuregate.GlobalRegistry().Set(gate.ID(), true))
			t.Cleanup(func() {
				require.NoError(t, featuregate.GlobalRegistry().Set(gate.ID(), prev))
			})
			cfg := Config{
				DecisionWait:     time.Second,
				NumTraces:        10,
				SamplingStrategy: samplingStrategyTraceComplete,
				Spool:            &SpoolConfig{Directory: t.TempDir()},
			}
			require.ErrorContains(t, cfg.Validate(), "recordpolicy and usetracestate")
		})
	}
}

func TestSpoolRestoringRejectsThenAccepts(t *testing.T) {
	var c testTSPController
	sink := newSpanCounter()
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		PolicyCfgs: []PolicyCfg{{
			sharedPolicyCfg: sharedPolicyCfg{Name: "always", Type: AlwaysSample},
		}},
		Spool:   &SpoolConfig{Directory: t.TempDir()},
		Options: []Option{withManualTicks(&c)},
	}
	p, err := newTracesProcessor(t.Context(), processortest.NewNopSettings(metadata.Type), sink, cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.Shutdown(t.Context())) })

	tsp := p.(*shardedProcessor).shards[0]
	tsp.restoring.Store(true)

	tid := pcommon.TraceID{0x11, 0x22}
	sid := pcommon.SpanID{0x33, 0x44}
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(tid)
	sp.SetSpanID(sid)
	sp.SetName("during-restore")

	// While restoring, ConsumeTraces must fast-reject with ErrBackpressure without mutating td.
	err = p.ConsumeTraces(t.Context(), td)
	require.ErrorIs(t, err, spool.ErrBackpressure)
	require.Equal(t, 1, td.SpanCount())
	require.Equal(t, tid, td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).TraceID())
	require.Equal(t, sid, td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SpanID())

	// Once restoration finishes, the same td is accepted and delivered cleanly.
	tsp.restoring.Store(false)
	require.NoError(t, p.ConsumeTraces(t.Context(), td))
	waitSpoolTaken(t, p)
	for range 3 {
		c.waitForTick()
	}
	require.Eventually(t, func() bool {
		spans, _ := sink.snapshot()
		return spans[sid] == 1
	}, 5*time.Second, 10*time.Millisecond)
}

func TestSpoolTelemetryCallbacksAndShutdown(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	set := processortest.NewNopSettings(metadata.Type)
	set.MeterProvider = mp

	var c testTSPController
	cfg := Config{
		DecisionWait:     time.Second,
		NumTraces:        100,
		SamplingStrategy: samplingStrategyTraceComplete,
		PolicyCfgs: []PolicyCfg{{
			sharedPolicyCfg: sharedPolicyCfg{Name: "always", Type: AlwaysSample},
		}},
		Spool:   &SpoolConfig{Directory: t.TempDir()},
		Options: []Option{withManualTicks(&c)},
	}
	p, err := newTracesProcessor(t.Context(), set, newSpanCounter(), cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))

	// Wait for initial restoreSpool to record restore_duration.
	c.waitForTick()

	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(pcommon.TraceID{0xAA})
	sp.SetSpanID(pcommon.SpanID{0xBB})
	require.NoError(t, p.ConsumeTraces(t.Context(), td))
	waitSpoolTaken(t, p)

	collectSpoolMetrics := func() map[string]int64 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &rm))
		got := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				switch d := m.Data.(type) {
				case metricdata.Gauge[int64]:
					if len(d.DataPoints) > 0 {
						got[m.Name] = d.DataPoints[0].Value
					}
				case metricdata.Sum[int64]:
					if len(d.DataPoints) > 0 {
						got[m.Name] = d.DataPoints[0].Value
					}
				}
			}
		}
		return got
	}

	got := collectSpoolMetrics()
	for _, name := range []string{
		"otelcol_processor_tail_sampling_spool_disk_bytes",
		"otelcol_processor_tail_sampling_spool_live_records",
		"otelcol_processor_tail_sampling_spool_ready_records",
		"otelcol_processor_tail_sampling_spool_unprocessed_records",
		"otelcol_processor_tail_sampling_spool_dropped_backlog",
		"otelcol_processor_tail_sampling_spool_rejected_backpressure",
		"otelcol_processor_tail_sampling_spool_delivery_failures",
		"otelcol_processor_tail_sampling_spool_released_unreadable",
		"otelcol_processor_tail_sampling_spool_restore_duration",
	} {
		require.Contains(t, got, name, "missing spool metric %s", name)
	}
	require.Positive(t, got["otelcol_processor_tail_sampling_spool_disk_bytes"])
	require.EqualValues(t, 1, got["otelcol_processor_tail_sampling_spool_live_records"])
	require.GreaterOrEqual(t, got["otelcol_processor_tail_sampling_spool_restore_duration"], int64(0))

	// After Shutdown, async spool callbacks must be unregistered so collecting
	// does not read from a stopped spool or emit the async gauges.
	require.NoError(t, p.Shutdown(t.Context()))
	after := collectSpoolMetrics()
	require.NotContains(t, after, "otelcol_processor_tail_sampling_spool_disk_bytes")
	require.NotContains(t, after, "otelcol_processor_tail_sampling_spool_live_records")
}
