// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package sampling // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/sampling"

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/pkg/samplingpolicy"
)

// TraceSummary is the ingest-time policy summary of a single trace accumulated
// across its arriving span fragments.
type TraceSummary struct {
	leaves     []leafSummary
	tracesSize int64
}

type leafSummary struct {
	decision samplingpolicy.Decision
	err      error
	// done reports that later fragments can no longer change the verdict.
	done bool
	// lo and hi hold running bounds for order-dependent leaves such as latency.
	lo, hi uint64
}

// PolicySummarizer accumulates the verdicts of span-reading leaf policies one
// trace fragment at a time, so a pending trace keeps a fixed-size TraceSummary
// instead of requiring all spans to be read back at decision time.
//
// The built-in span-reading leaves return the first decisive result found
// while walking ReceivedBatches in arrival order. Evaluating each fragment on
// its own in the same order and keeping the first result that differs from
// the empty-trace result therefore reproduces the whole-trace verdict.
// Latency carries running bounds across spans and is summarized explicitly.
//
// The other leaves evaluate fragments in Prepare, which callers may invoke
// concurrently, so they must be safe for concurrent use.
type PolicySummarizer struct {
	leaves []*summaryLeaf
	// sized is set when a policy reads TraceSummary.tracesSize.
	sized bool
}

// Len returns the number of summarized leaves.
func (s *PolicySummarizer) Len() int { return len(s.leaves) }

// NewTrace returns the initial TraceSummary of a trace that has not received
// any fragment yet.
func (s *PolicySummarizer) NewTrace() *TraceSummary {
	ts := &TraceSummary{leaves: make([]leafSummary, len(s.leaves))}
	for i, l := range s.leaves {
		ts.leaves[i].decision = l.empty
	}
	return ts
}

// Prepared holds what a fragment yields on its own, before it is merged into
// its trace's PolicySummary.
type Prepared struct {
	size int64
	// verdicts holds each leaf's verdict on the fragment, except latency's.
	verdicts []leafVerdict
}

type leafVerdict struct {
	decision samplingpolicy.Decision
	err      error
}

// Prepare evaluates the summarized leaves on frag so callers may run this work
// concurrently and let AddPrepared only merge the verdicts. frag must hold the
// spans of a single trace.
func (s *PolicySummarizer) Prepare(ctx context.Context, id pcommon.TraceID, frag ptrace.Traces) Prepared {
	pre := Prepared{verdicts: make([]leafVerdict, len(s.leaves))}
	if s.sized {
		var sizer ptrace.ProtoMarshaler
		pre.size = int64(sizer.TracesSize(frag))
	}
	td := &samplingpolicy.TraceData{ReceivedBatches: frag}
	for i, l := range s.leaves {
		if l.latency == nil {
			v := &pre.verdicts[i]
			v.decision, v.err = l.inner.Evaluate(ctx, id, td)
		}
	}
	return pre
}

// Add summarizes one fragment of the trace into ts. frag must hold the spans
// of a single trace, in the order the processor appends them to ReceivedBatches.
func (s *PolicySummarizer) Add(ctx context.Context, id pcommon.TraceID, ts *TraceSummary, frag ptrace.Traces) {
	s.AddPrepared(ts, frag, s.Prepare(ctx, id, frag))
}

// AddPrepared merges a previously Prepared fragment into ts.
func (s *PolicySummarizer) AddPrepared(ts *TraceSummary, frag ptrace.Traces, pre Prepared) {
	ts.tracesSize += pre.size
	for i, l := range s.leaves {
		st := &ts.leaves[i]
		if st.done {
			continue
		}
		if l.latency != nil {
			l.latency.summarize(st, frag)
			continue
		}
		if v := pre.verdicts[i]; v.err != nil || v.decision != l.empty {
			st.decision, st.err, st.done = v.decision, v.err, true
		}
	}
}

// summaryLeaf replaces a span-reading leaf in the policy tree. When
// TraceData.IngestSummary is not a *TraceSummary it transparently defers to the
// original evaluator.
type summaryLeaf struct {
	inner   samplingpolicy.Evaluator
	latency *latency
	idx     int
	empty   samplingpolicy.Decision
}

var _ samplingpolicy.Evaluator = (*summaryLeaf)(nil)

func (l *summaryLeaf) Evaluate(ctx context.Context, id pcommon.TraceID, td *samplingpolicy.TraceData) (samplingpolicy.Decision, error) {
	ts, ok := td.IngestSummary.(*TraceSummary)
	if !ok || ts == nil {
		return l.inner.Evaluate(ctx, id, td)
	}
	st := ts.leaves[l.idx]
	return st.decision, st.err
}

func (l *summaryLeaf) IsStateful() bool { return l.inner.IsStateful() }

// UsesSamplingQuota reports whether e (or any nested sub-policy) mutates a
// rate/byte quota limiter during Evaluate (rate_limiting, bytes_limiting, or
// composite). Deferred readback skips policy summarization for such trees so a
// subsequent storage readback failure cannot burn quota for an unexported trace.
func UsesSamplingQuota(e samplingpolicy.Evaluator) bool {
	switch v := e.(type) {
	case *rateLimiting, *bytesLimiting, *Composite, *budgetLimiter:
		return true
	case *And:
		for _, sub := range v.subpolicies {
			if UsesSamplingQuota(samplingpolicy.UnwrapThresholdEvaluator(sub)) {
				return true
			}
		}
	case *not:
		return UsesSamplingQuota(v.subPolicyEvaluator)
	case *Drop:
		for _, sub := range v.subpolicies {
			if UsesSamplingQuota(sub) {
				return true
			}
		}
	case *summaryLeaf:
		return UsesSamplingQuota(v.inner)
	}
	return false
}

// Summarize rewrites e so that its span-reading leaves read from
// TraceData.Summary, registering them in summarizer. It returns a new policy
// tree without mutating e in place, so a failed call leaves existing
// evaluators untouched. It returns an error if e contains an evaluator whose
// verdict cannot be summarized incrementally.
func Summarize(e samplingpolicy.Evaluator, summarizer *PolicySummarizer) (samplingpolicy.Evaluator, error) {
	switch v := e.(type) {
	case *summaryLeaf:
		return Summarize(v.inner, summarizer)
	case *batchAnd:
		return nil, errors.New("batch-aware and policies are not supported by policy summarization")
	case *And:
		subs := make([]samplingpolicy.ThresholdEvaluator, len(v.subpolicies))
		for i, sub := range v.subpolicies {
			rewritten, err := Summarize(samplingpolicy.UnwrapThresholdEvaluator(sub), summarizer)
			if err != nil {
				return nil, err
			}
			subs[i] = samplingpolicy.AsThresholdEvaluator(rewritten)
		}
		cp := *v
		cp.subpolicies = subs
		return &cp, nil
	case *not:
		rewritten, err := Summarize(v.subPolicyEvaluator, summarizer)
		if err != nil {
			return nil, err
		}
		cp := *v
		cp.subPolicyEvaluator = rewritten
		return &cp, nil
	case *Drop:
		subs := make([]samplingpolicy.Evaluator, len(v.subpolicies))
		for i, sub := range v.subpolicies {
			rewritten, err := Summarize(sub, summarizer)
			if err != nil {
				return nil, err
			}
			subs[i] = rewritten
		}
		cp := *v
		cp.subpolicies = subs
		return &cp, nil
	case *Composite:
		if v.recordSubPolicy {
			return nil, errors.New("composite sub-policy recording is not supported by policy summarization")
		}
		subs := make([]*subpolicy, len(v.subpolicies))
		for i, sub := range v.subpolicies {
			rewritten, err := Summarize(sub.evaluator, summarizer)
			if err != nil {
				return nil, err
			}
			subCopy := *sub
			subCopy.evaluator = rewritten
			subs[i] = &subCopy
		}
		cp := *v
		cp.subpolicies = subs
		return &cp, nil
	case *latency:
		return summarizer.add(v, v), nil
	case *ottlConditionFilter:
		if v.summaryErr != nil {
			return nil, v.summaryErr
		}
		return summarizer.add(v, nil), nil
	case *statusCodeFilter, *stringAttributeFilter, *numericAttributeFilter, *booleanAttributeFilter,
		*traceStateFilter, *traceFlags:
		return summarizer.add(e, nil), nil
	case *probabilisticSampler:
		if v.useTraceState {
			return nil, errors.New("tracestate-based probabilistic sampling is not supported by policy summarization")
		}
		return e, nil
	case *budgetLimiter:
		return nil, errors.New("tracestate-based budget limiting is not supported by policy summarization")
	case *bytesLimiting:
		summarizer.sized = true
		return e, nil
	case *alwaysSample, *spanCount, *rateLimiting:
		return e, nil
	default:
		return nil, fmt.Errorf("policy evaluator %T is not supported by policy summarization", e)
	}
}

func (s *PolicySummarizer) add(inner samplingpolicy.Evaluator, lat *latency) *summaryLeaf {
	empty, _ := inner.Evaluate(context.Background(), pcommon.TraceID{}, &samplingpolicy.TraceData{ReceivedBatches: ptrace.NewTraces()})
	l := &summaryLeaf{inner: inner, latency: lat, idx: len(s.leaves), empty: empty}
	s.leaves = append(s.leaves, l)
	return l
}

// summarize applies Evaluate's per-span bounds update and check to one
// fragment, carrying the running bounds in st.lo and st.hi.
func (l *latency) summarize(st *leafSummary, frag ptrace.Traces) {
	minTime, maxTime := pcommon.Timestamp(st.lo), pcommon.Timestamp(st.hi)
	defer func() { st.lo, st.hi = uint64(minTime), uint64(maxTime) }()
	for _, rs := range frag.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, span := range ss.Spans().All() {
				if minTime == 0 || span.StartTimestamp() < minTime {
					minTime = span.StartTimestamp()
				}
				if maxTime == 0 || span.EndTimestamp() > maxTime {
					maxTime = span.EndTimestamp()
				}
				ms := int64(maxTime-minTime) / int64(time.Millisecond)
				var ok bool
				if l.upperThresholdMs == 0 {
					ok = ms > l.thresholdMs
				} else {
					ok = l.thresholdMs < ms && ms <= l.upperThresholdMs
				}
				if ok {
					st.decision, st.done = samplingpolicy.Sampled, true
					return
				}
			}
		}
	}
}
