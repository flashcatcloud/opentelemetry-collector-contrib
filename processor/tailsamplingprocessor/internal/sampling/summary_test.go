// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package sampling

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/ottl"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/pkg/samplingpolicy"
)

type summaryLeafCase struct {
	name string
	make func(t *testing.T) samplingpolicy.Evaluator
}

func int64Ptr(v int64) *int64 { return &v }

func summaryLeafCases() []summaryLeafCase {
	set := componenttest.NewNopTelemetrySettings()
	must := func(e samplingpolicy.Evaluator, err error) func(*testing.T) samplingpolicy.Evaluator {
		return func(t *testing.T) samplingpolicy.Evaluator {
			require.NoError(t, err)
			return e
		}
	}
	plain := func(f func() samplingpolicy.Evaluator) func(*testing.T) samplingpolicy.Evaluator {
		return func(*testing.T) samplingpolicy.Evaluator { return f() }
	}
	ottlCase := func(span, event []string, mode ottl.ErrorMode) func(*testing.T) samplingpolicy.Evaluator {
		return func(t *testing.T) samplingpolicy.Evaluator {
			e, err := NewOTTLConditionFilter(set, span, event, mode)
			require.NoError(t, err)
			return e
		}
	}
	return []summaryLeafCase{
		{"status_error", must(NewStatusCodeFilter(set, []string{"ERROR"}))},
		{"status_ok_unset", must(NewStatusCodeFilter(set, []string{"OK", "UNSET"}))},
		{"string", must(NewStringAttributeFilter(set, "svc", []string{"b"}, false, 0, false))},
		{"string_invert", must(NewStringAttributeFilter(set, "svc", []string{"b"}, false, 0, true))},
		{"string_regex", must(NewStringAttributeFilter(set, "svc", []string{"^[ab]$"}, true, 8, false))},
		{"string_regex_invert", must(NewStringAttributeFilter(set, "svc", []string{"^[ab]$"}, true, 8, true))},
		{"numeric", plain(func() samplingpolicy.Evaluator {
			return NewNumericAttributeFilter(set, "n", int64Ptr(3), int64Ptr(5), false)
		})},
		{"numeric_min_only", plain(func() samplingpolicy.Evaluator { return NewNumericAttributeFilter(set, "n", int64Ptr(4), nil, false) })},
		{"numeric_invert", plain(func() samplingpolicy.Evaluator {
			return NewNumericAttributeFilter(set, "n", int64Ptr(3), int64Ptr(5), true)
		})},
		{"boolean", plain(func() samplingpolicy.Evaluator { return NewBooleanAttributeFilter(set, "flag", false, false) })},
		{"boolean_invert", plain(func() samplingpolicy.Evaluator { return NewBooleanAttributeFilter(set, "flag", true, true) })},
		{"trace_state", plain(func() samplingpolicy.Evaluator { return NewTraceStateFilter(set, "k", []string{"v1"}) })},
		{"trace_flags", plain(func() samplingpolicy.Evaluator { return NewTraceFlags(set) })},
		{"latency", plain(func() samplingpolicy.Evaluator { return NewLatency(set, 40, 0) })},
		{"latency_upper", plain(func() samplingpolicy.Evaluator { return NewLatency(set, 20, 60) })},
		{"ottl_span", ottlCase([]string{`attributes["svc"] == "c" and status.code == STATUS_CODE_ERROR`}, nil, ottl.PropagateError)},
		{"ottl_event", ottlCase(nil, []string{`name == "boom"`}, ottl.PropagateError)},
		{"ottl_error_propagate", ottlCase([]string{`Len(attributes["mix"]) > 3`}, nil, ottl.PropagateError)},
		{"ottl_error_ignore", ottlCase([]string{`Len(attributes["mix"]) > 3`}, nil, ottl.IgnoreError)},
	}
}

// randomTrace returns the fragments of one trace in arrival order. Each
// fragment is a single ResourceSpans, as produced by the processor's split.
func randomTrace(r *rand.Rand, id pcommon.TraceID) []ptrace.Traces {
	base := uint64(1_700_000_000_000_000_000)
	frags := make([]ptrace.Traces, 1+r.IntN(4))
	for i := range frags {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		putRandomAttrs(r, rs.Resource().Attributes())
		for range 1 + r.IntN(2) {
			ss := rs.ScopeSpans().AppendEmpty()
			for range 1 + r.IntN(4) {
				span := ss.Spans().AppendEmpty()
				span.SetTraceID(id)
				span.Status().SetCode(ptrace.StatusCode(r.IntN(3)))
				start := base + uint64(r.IntN(100))*uint64(time.Millisecond)
				if r.IntN(10) == 0 {
					start = 0
				}
				span.SetStartTimestamp(pcommon.Timestamp(start))
				span.SetEndTimestamp(pcommon.Timestamp(base + uint64(r.IntN(100))*uint64(time.Millisecond)))
				span.SetFlags(uint32(r.IntN(2)))
				switch r.IntN(3) {
				case 0:
					span.TraceState().FromRaw("k=v1")
				case 1:
					span.TraceState().FromRaw("k=v2,x=y")
				}
				putRandomAttrs(r, span.Attributes())
				for range r.IntN(2) {
					span.Events().AppendEmpty().SetName([]string{"boom", "calm"}[r.IntN(2)])
				}
			}
		}
		frags[i] = td
	}
	return frags
}

func putRandomAttrs(r *rand.Rand, m pcommon.Map) {
	if r.IntN(3) > 0 {
		m.PutStr("svc", []string{"a", "b", "c", ""}[r.IntN(4)])
	}
	if r.IntN(2) == 0 {
		m.PutInt("n", int64(r.IntN(8)))
	}
	if r.IntN(2) == 0 {
		m.PutBool("flag", r.IntN(2) == 0)
	}
	switch r.IntN(4) {
	case 0:
		m.PutStr("mix", "abcd")
	case 1:
		m.PutInt("mix", 7)
	}
}

func wholeTrace(frags []ptrace.Traces) ptrace.Traces {
	td := ptrace.NewTraces()
	for _, f := range frags {
		f.ResourceSpans().At(0).CopyTo(td.ResourceSpans().AppendEmpty())
	}
	return td
}

func summarizeTrace(t *testing.T, summarizer *PolicySummarizer, id pcommon.TraceID, frags []ptrace.Traces) *TraceSummary {
	ts := summarizer.NewTrace()
	for _, f := range frags {
		cp := ptrace.NewTraces()
		f.CopyTo(cp)
		summarizer.Add(t.Context(), id, ts, cp)
	}
	return ts
}

func TestSummaryLeafMatchesWholeTrace(t *testing.T) {
	for _, tc := range summaryLeafCases() {
		t.Run(tc.name, func(t *testing.T) {
			official := tc.make(t)
			summarizer := &PolicySummarizer{}
			summarized, err := Summarize(tc.make(t), summarizer)
			require.NoError(t, err)
			require.Equal(t, 1, summarizer.Len())

			r := rand.New(rand.NewPCG(1, uint64(len(tc.name))))
			seen := map[string]int{}
			for i := range 3000 {
				var id pcommon.TraceID
				id[0], id[15] = byte(i), byte(i>>8)
				frags := randomTrace(r, id)

				want, wantErr := official.Evaluate(t.Context(), id, &samplingpolicy.TraceData{ReceivedBatches: wholeTrace(frags)})
				ps := summarizeTrace(t, summarizer, id, frags)
				got, gotErr := summarized.Evaluate(t.Context(), id, &samplingpolicy.TraceData{IngestSummary: ps})

				require.Equal(t, want, got, "trace %d", i)
				require.Equal(t, fmt.Sprint(wantErr), fmt.Sprint(gotErr), "trace %d", i)
				seen[fmt.Sprint(want, wantErr != nil)]++
			}
			// Each case must exercise more than one outcome to be meaningful.
			require.Greater(t, len(seen), 1, "outcomes %v", seen)
		})
	}
}

func TestSummaryTreeMatchesWholeTrace(t *testing.T) {
	logger := zap.NewNop()
	leaves := summaryLeafCases()
	pick := func(t *testing.T, names ...string) []samplingpolicy.Evaluator {
		var out []samplingpolicy.Evaluator
		for _, n := range names {
			for _, l := range leaves {
				if l.name == n {
					out = append(out, l.make(t))
				}
			}
		}
		require.Len(t, out, len(names))
		return out
	}
	trees := map[string]func(t *testing.T) samplingpolicy.Evaluator{
		"and": func(t *testing.T) samplingpolicy.Evaluator {
			return NewAnd(logger, pick(t, "status_error", "latency_upper", "string_invert"))
		},
		"and_not": func(t *testing.T) samplingpolicy.Evaluator {
			subs := pick(t, "numeric", "boolean")
			return NewAnd(logger, []samplingpolicy.Evaluator{subs[0], NewNot(logger, subs[1])})
		},
		"drop": func(t *testing.T) samplingpolicy.Evaluator {
			return NewDrop(logger, pick(t, "trace_flags", "ottl_event"))
		},
		"composite": func(t *testing.T) samplingpolicy.Evaluator {
			subs := pick(t, "status_error", "latency", "ottl_span")
			params := make([]SubPolicyEvalParams, len(subs))
			for i, s := range subs {
				params[i] = SubPolicyEvalParams{Evaluator: s, MaxSpansPerSecond: 1 << 40, Name: fmt.Sprint(i)}
			}
			return NewComposite(logger, 1<<40, params, MonotonicClock{}, false)
		},
	}
	for name, build := range trees {
		t.Run(name, func(t *testing.T) {
			official := build(t)
			summarizer := &PolicySummarizer{}
			summarized, err := Summarize(build(t), summarizer)
			require.NoError(t, err)
			r := rand.New(rand.NewPCG(7, uint64(len(name))))
			for i := range 3000 {
				var id pcommon.TraceID
				id[0], id[15] = byte(i), byte(i>>8)
				frags := randomTrace(r, id)
				whole := wholeTrace(frags)
				var spans int64
				for _, rs := range whole.ResourceSpans().All() {
					for _, ss := range rs.ScopeSpans().All() {
						spans += int64(ss.Spans().Len())
					}
				}
				want, wantErr := official.Evaluate(t.Context(), id, &samplingpolicy.TraceData{ReceivedBatches: whole, SpanCount: spans})
				ps := summarizeTrace(t, summarizer, id, frags)
				got, gotErr := summarized.Evaluate(t.Context(), id, &samplingpolicy.TraceData{IngestSummary: ps, SpanCount: spans})
				require.Equal(t, want, got, "trace %d", i)
				require.Equal(t, fmt.Sprint(wantErr), fmt.Sprint(gotErr), "trace %d", i)
			}
		})
	}
}

func TestSummaryTracesSizeMatchesBytesLimiting(t *testing.T) {
	summarizer := &PolicySummarizer{}
	_, err := Summarize(NewBytesLimiting(componenttest.NewNopTelemetrySettings(), 1<<20), summarizer)
	require.NoError(t, err)
	r := rand.New(rand.NewPCG(3, 4))
	for i := range 500 {
		var id pcommon.TraceID
		id[0] = byte(i)
		frags := randomTrace(r, id)
		ps := summarizeTrace(t, summarizer, id, frags)
		want := calculateTraceSize(&samplingpolicy.TraceData{ReceivedBatches: wholeTrace(frags)})
		require.Equal(t, want, calculateTraceSize(&samplingpolicy.TraceData{IngestSummary: ps}))
	}
}

func TestSummarySumsTracesSizeOnlyForBytesLimiting(t *testing.T) {
	set := componenttest.NewNopTelemetrySettings()
	status, err := NewStatusCodeFilter(set, []string{"ERROR"})
	require.NoError(t, err)
	unsized := &PolicySummarizer{}
	_, err = Summarize(NewAnd(zap.NewNop(), []samplingpolicy.Evaluator{status, NewProbabilisticSampler(set, "", 10)}), unsized)
	require.NoError(t, err)
	sized := &PolicySummarizer{}
	_, err = Summarize(NewAnd(zap.NewNop(), []samplingpolicy.Evaluator{status, NewBytesLimiting(set, 1<<20)}), sized)
	require.NoError(t, err)

	id := pcommon.TraceID{1}
	frags := randomTrace(rand.New(rand.NewPCG(5, 6)), id)
	require.Zero(t, summarizeTrace(t, unsized, id, frags).tracesSize)
	require.Positive(t, summarizeTrace(t, sized, id, frags).tracesSize)
}

func TestSummaryPrepareConcurrently(t *testing.T) {
	summarizer := &PolicySummarizer{}
	for _, tc := range summaryLeafCases() {
		_, err := Summarize(tc.make(t), summarizer)
		require.NoError(t, err)
	}
	_, err := Summarize(NewBytesLimiting(componenttest.NewNopTelemetrySettings(), 1<<20), summarizer)
	require.NoError(t, err)

	r := rand.New(rand.NewPCG(9, 10))
	ids := make([]pcommon.TraceID, 300)
	traces := make([][]ptrace.Traces, len(ids))
	for i := range ids {
		ids[i][0], ids[i][15] = byte(i), byte(i>>8)
		traces[i] = randomTrace(r, ids[i])
	}
	prepared := make([][]Prepared, len(ids))
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := w; i < len(ids); i += 8 {
				for _, f := range traces[i] {
					prepared[i] = append(prepared[i], summarizer.Prepare(t.Context(), ids[i], f))
				}
			}
		})
	}
	wg.Wait()

	for i, id := range ids {
		ps := summarizer.NewTrace()
		for j, f := range traces[i] {
			summarizer.AddPrepared(ps, f, prepared[i][j])
		}
		require.Equal(t, summarizeTrace(t, summarizer, id, traces[i]), ps, "trace %d", i)
	}
}

func TestSummaryRejectsUnsupported(t *testing.T) {
	set := componenttest.NewNopTelemetrySettings()
	summarizer := &PolicySummarizer{}

	_, err := Summarize(NewComposite(zap.NewNop(), 10, nil, MonotonicClock{}, true), summarizer)
	require.ErrorContains(t, err, "composite sub-policy recording")

	_, err = Summarize(&budgetLimiter{}, summarizer)
	require.ErrorContains(t, err, "budget limiting")

	_, err = Summarize(extensionEvaluator{&alwaysSample{}}, summarizer)
	require.ErrorContains(t, err, "not supported")

	for _, cond := range []string{
		`Now() > start_time`,
		`Time("2026-01-01", "%Y-%m-%d") > start_time`,
		`UUID() == "abc"`,
		`UUIDv7() == "abc"`,
	} {
		ev, err := NewOTTLConditionFilter(set, []string{cond}, nil, ottl.IgnoreError)
		require.NoError(t, err)
		_, err = Summarize(ev, summarizer)
		require.ErrorContains(t, err, "different results at arrival and decision time", cond)
	}
}

func TestSummaryDoesNotMutateOriginalTreeOnFailure(t *testing.T) {
	set := componenttest.NewNopTelemetrySettings()
	status, err := NewStatusCodeFilter(set, []string{"ERROR"})
	require.NoError(t, err)
	badOTTL, err := NewOTTLConditionFilter(set, []string{`Now() > start_time`}, nil, ottl.IgnoreError)
	require.NoError(t, err)

	andEval := NewAnd(zap.NewNop(), []samplingpolicy.Evaluator{status, badOTTL}).(*And)
	summarizer := &PolicySummarizer{}
	_, err = Summarize(andEval, summarizer)
	require.Error(t, err)

	// Original subpolicies slice must not have been mutated in place.
	_, isSummaryLeaf := samplingpolicy.UnwrapThresholdEvaluator(andEval.subpolicies[0]).(*summaryLeaf)
	require.False(t, isSummaryLeaf)

	// Summarizing an already-summarized leaf must be idempotent.
	s1 := &PolicySummarizer{}
	leaf1, err := Summarize(status, s1)
	require.NoError(t, err)
	s2 := &PolicySummarizer{}
	leaf2, err := Summarize(leaf1, s2)
	require.NoError(t, err)
	require.Equal(t, 1, s2.Len())
	require.NotNil(t, leaf2)
}

func TestUsesSamplingQuota(t *testing.T) {
	set := componenttest.NewNopTelemetrySettings()
	status, err := NewStatusCodeFilter(set, []string{"ERROR"})
	require.NoError(t, err)
	rl := NewRateLimiting(set, 10)
	bl := NewBytesLimiting(set, 1024)
	comp := NewComposite(zap.NewNop(), 10, nil, MonotonicClock{}, false)

	require.False(t, UsesSamplingQuota(status))
	require.True(t, UsesSamplingQuota(rl))
	require.True(t, UsesSamplingQuota(bl))
	require.True(t, UsesSamplingQuota(comp))
	require.True(t, UsesSamplingQuota(NewAnd(zap.NewNop(), []samplingpolicy.Evaluator{status, rl})))
	require.True(t, UsesSamplingQuota(NewNot(zap.NewNop(), bl)))
	require.True(t, UsesSamplingQuota(NewDrop(zap.NewNop(), []samplingpolicy.Evaluator{status, rl})))
}

type extensionEvaluator struct{ *alwaysSample }
