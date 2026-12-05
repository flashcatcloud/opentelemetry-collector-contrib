// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package tailsamplingprocessor

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/cache"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"
)

// Use distinct cache keys and reverse the ID order used to decide a batch.
func orderID(name byte) pcommon.TraceID {
	return pcommon.TraceID{0: 1, 15: 255 - name}
}

func sendOrderSpan(t *testing.T, p processor.Traces, name byte, keep bool) {
	t.Helper()
	td := spanOf(1, name, keep)
	td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetTraceID(orderID(name))
	require.NoError(t, p.ConsumeTraces(t.Context(), td))
	waitSpoolTaken(t, p)
}

func activeOrder(p processor.Traces) string {
	var ids []byte
	q := p.(*shardedProcessor).shards[0].deleteTraceQueue
	for e := q.Front(); e != nil; e = e.Next() {
		ids = append(ids, 255-e.Value.(pcommon.TraceID)[15])
	}
	return string(ids)
}

func orderConfig(dir string, n uint64) Config {
	return Config{DecisionWait: time.Second, NumTraces: n, SamplingStrategy: samplingStrategyTraceComplete, Spool: &SpoolConfig{Directory: dir}, PolicyCfgs: onlinePolicies()[:1]}
}

func decideOrderBatch(c *testTSPController) {
	for range 4 {
		c.waitForTick()
	}
}

func TestRecoveredActiveOrder(t *testing.T) {
	for _, keep := range []bool{true, false} {
		cfg := orderConfig(t.TempDir(), 4)
		p, c := newDiffProcessor(t, cfg, newSpanCounter())
		for _, id := range []byte("ABCD") {
			sendOrderSpan(t, p, id, keep)
		}
		decideOrderBatch(c)
		require.Equal(t, "ABCD", activeOrder(p))
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
		require.NoError(t, p.Shutdown(t.Context()))
		cfg.NumTraces = 2
		p, c = newDiffProcessor(t, cfg, newSpanCounter())
		c.waitForTick()
		require.Equal(t, "CD", activeOrder(p))
		require.NoError(t, p.Shutdown(t.Context()))
		p, c = newDiffProcessor(t, cfg, newSpanCounter())
		c.waitForTick()
		sendOrderSpan(t, p, 'E', keep)
		decideOrderBatch(c)
		require.Equal(t, "DE", activeOrder(p))
		require.NoError(t, p.Shutdown(t.Context()))
		cfg.NumTraces = 4
		p, c = newDiffProcessor(t, cfg, newSpanCounter())
		c.waitForTick()
		require.Equal(t, "DE", activeOrder(p))
		require.NoError(t, p.Shutdown(t.Context()))
	}
}

// Build v2 bytes independently of the current writer. Only H and M survive
// after the original requests have all committed and been checkpointed.
func TestLegacyMemoShrinkAndUpgrade(t *testing.T) {
	dir := t.TempDir()
	writeLegacyMemo(t, dir, "DCBA", 1, 0)
	cfg := orderConfig(dir, 2)
	p, c := newDiffProcessor(t, cfg, newSpanCounter())
	c.waitForTick()
	require.Equal(t, "BA", activeOrder(p))
	sendOrderSpan(t, p, 'E', true)
	decideOrderBatch(c)
	require.Equal(t, "AE", activeOrder(p))
	require.NoError(t, p.Shutdown(t.Context()))
	p, c = newDiffProcessor(t, cfg, newSpanCounter())
	c.waitForTick()
	require.Equal(t, "AE", activeOrder(p))
	require.NoError(t, p.Shutdown(t.Context()))
}

func TestRecoveredCacheMembershipAndWriteOrder(t *testing.T) {
	for _, keep := range []bool{false, true} {
		for _, tc := range []struct {
			input           string
			restart, insert bool
			want            string
		}{
			{"ABAC", true, false, "AC"},
			{"ABAC", true, true, "CD"},
			{"ACA", false, true, "AD"},
			{"ACA", true, true, "CD"},
		} {
			cfg := orderConfig(t.TempDir(), 8)
			if keep {
				cfg.DecisionCache.SampledCacheSize = 2
			} else {
				cfg.DecisionCache.NonSampledCacheSize = 2
			}
			p, c := newDiffProcessor(t, cfg, newSpanCounter())
			for _, id := range []byte(tc.input) {
				sendOrderSpan(t, p, id, keep)
				decideOrderBatch(c)
			}
			if tc.restart {
				require.NoError(t, p.Shutdown(t.Context()))
				p, c = newDiffProcessor(t, cfg, newSpanCounter())
				c.waitForTick()
			}
			if tc.insert {
				sendOrderSpan(t, p, 'D', keep)
				decideOrderBatch(c)
			}
			sh := p.(*shardedProcessor).shards[0]
			cache := sh.sampledIDCache
			if !keep {
				cache = sh.nonSampledIDCache
			}
			var got []byte
			for _, id := range []byte("ABCD") {
				if _, ok := cache.Get(orderID(id)); ok {
					got = append(got, id)
				}
			}
			require.Equal(t, tc.want, string(got))
			require.NoError(t, p.Shutdown(t.Context()))
		}
	}
}

func TestShrinkMixedActiveInstances(t *testing.T) {
	cfg := orderConfig(t.TempDir(), 4)
	cfg.DecisionWait = time.Minute
	cfg.MaximumTraceSizeBytes = 1024
	cfg.DecisionCache.SampledCacheSize = 4 // D stays in the uncached side.
	sink := newSpanCounter()
	p, c := newDiffProcessor(t, cfg, sink)
	sendOrderSpan(t, p, 'U', true)
	td := spanOf(1, 'D', false)
	span := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	span.SetTraceID(orderID('D'))
	span.SetName(strings.Repeat("x", 2048))
	require.NoError(t, p.ConsumeTraces(t.Context(), td))
	waitSpoolTaken(t, p)
	// U receives a second fragment after D has already been decided.
	sendOrderSpan(t, p, 'U', true)
	c.waitForTick()
	require.Equal(t, "UD", activeOrder(p))
	require.NoError(t, p.Shutdown(t.Context()))
	cfg.NumTraces = 1
	p, c = newDiffProcessor(t, cfg, sink)
	c.waitForTick()
	require.Equal(t, "D", activeOrder(p))
	require.Zero(t, spoolOf(p).Stats().LiveRecords)
	require.NoError(t, p.Shutdown(t.Context()))
	cfg.NumTraces = 4
	p, c = newDiffProcessor(t, cfg, sink)
	c.waitForTick()
	require.Equal(t, "D", activeOrder(p))
	require.NoError(t, p.Shutdown(t.Context()))
	spans, _ := sink.snapshot()
	require.Empty(t, spans)
}

func TestShrinkLeavesCachedSideIndependent(t *testing.T) {
	for _, cachedKeep := range []bool{false, true} {
		cfg := orderConfig(t.TempDir(), 4)
		if cachedKeep {
			cfg.DecisionCache.SampledCacheSize = 2
		} else {
			cfg.DecisionCache.NonSampledCacheSize = 2
		}
		p, c := newDiffProcessor(t, cfg, newSpanCounter())
		for _, name := range []byte("ABCD") {
			sendOrderSpan(t, p, name, (name == 'A' || name == 'C') == cachedKeep)
		}
		decideOrderBatch(c)
		require.NoError(t, p.Shutdown(t.Context()))
		cfg.NumTraces = 1
		p, c = newDiffProcessor(t, cfg, newSpanCounter())
		c.waitForTick()
		require.Equal(t, "D", activeOrder(p))
		sh := p.(*shardedProcessor).shards[0]
		cache := sh.nonSampledIDCache
		if cachedKeep {
			cache = sh.sampledIDCache
		}
		for _, name := range []byte("AC") {
			_, found := cache.Get(orderID(name))
			require.True(t, found)
		}
		require.NoError(t, p.Shutdown(t.Context()))
	}
}

func TestShrinkPendingWithBothCaches(t *testing.T) {
	cfg := orderConfig(t.TempDir(), 2)
	cfg.DecisionWait = time.Minute
	cfg.DecisionCache.SampledCacheSize = 2
	cfg.DecisionCache.NonSampledCacheSize = 2
	p, c := newDiffProcessor(t, cfg, newSpanCounter())
	for _, id := range []byte("UQU") {
		sendOrderSpan(t, p, id, true)
	}
	c.waitForTick()
	require.Equal(t, "UQ", activeOrder(p))
	require.NoError(t, p.Shutdown(t.Context()))
	cfg.NumTraces = 1
	p, c = newDiffProcessor(t, cfg, newSpanCounter())
	c.waitForTick()
	got := activeOrder(p)
	require.NoError(t, p.Shutdown(t.Context()))
	require.Equal(t, "Q", got)
}

func TestPendingRefeedWithCollidingCacheKey(t *testing.T) {
	for _, restart := range []bool{false, true} {
		cfg := orderConfig(t.TempDir(), 4)
		cfg.DecisionWait = 4 * time.Second
		cfg.MaximumTraceSizeBytes = 1024
		cfg.DecisionCache.NonSampledCacheSize = 2
		sink := newSpanCounter()
		p, c := newDiffProcessor(t, cfg, sink)
		sendOrderSpan(t, p, 'U', true)
		td := spanOf(1, 'D', false)
		span := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
		alias := orderID('U')
		alias[0]++
		span.SetTraceID(alias)
		span.SetName(strings.Repeat("x", 2048))
		require.NoError(t, p.ConsumeTraces(t.Context(), td))
		waitSpoolTaken(t, p)
		c.waitForTick()
		require.Equal(t, "U", activeOrder(p))
		if restart {
			require.NoError(t, p.Shutdown(t.Context()))
			p, c = newDiffProcessor(t, cfg, sink)
			require.Eventually(t, func() bool { return !p.(*shardedProcessor).shards[0].restoring.Load() }, 3*time.Second, time.Millisecond)
		}
		// A genuinely new fragment still uses the right-half lookup and
		// inherits D's cached drop in both runs.
		late := spanOf(1, 77, true)
		late.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetTraceID(orderID('U'))
		require.NoError(t, p.ConsumeTraces(t.Context(), late))
		waitSpoolTaken(t, p)
		for range 8 {
			c.waitForTick()
		}
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, time.Second, time.Millisecond)
		require.NoError(t, p.Shutdown(t.Context()))
		spans, _ := sink.snapshot()
		require.Equal(t, 1, spans[pcommon.SpanID{'U'}], "restart=%v", restart)
		require.Zero(t, spans[pcommon.SpanID{77}])
	}
}

func TestSpoolDecisionPublishedBeforeHook(t *testing.T) {
	for _, keep := range []bool{false, true} {
		cfg := orderConfig(t.TempDir(), 4)
		cfg.DecisionCache.SampledCacheSize = 2
		cfg.DecisionCache.NonSampledCacheSize = 2
		var p processor.Traces
		pending := make(chan int, 1)
		hook := func(_ context.Context, _ pcommon.TraceID, td *TraceData) {
			pending <- spoolOf(p).Stats().PendingTraces
			td.PolicyName = "hook"
		}
		cfg.Options = []Option{WithSampledHooks(hook), WithNonSampledHooks(hook)}
		var c *testTSPController
		p, c = newDiffProcessor(t, cfg, newSpanCounter())
		sendOrderSpan(t, p, 'A', keep)
		decideOrderBatch(c)
		count := <-pending
		sh := p.(*shardedProcessor).shards[0]
		used := sh.sampledIDCache
		if !keep {
			used = sh.nonSampledIDCache
		}
		meta, ok := used.Get(orderID('A'))
		require.NoError(t, p.Shutdown(t.Context()))
		require.Zero(t, count, "associations must be settled before the hook runs")
		require.True(t, ok)
		require.Equal(t, "hook", meta.PolicyName)
	}
}

func writeLegacyMemo(t *testing.T, dir, names string, keep, victim byte) {
	t.Helper()
	var ids []pcommon.TraceID
	for _, name := range []byte(names) {
		ids = append(ids, orderID(name))
	}
	writeLegacyIDs(t, dir, ids, keep, victim)
}

func writeLegacyIDs(t *testing.T, dir string, ids []pcommon.TraceID, keep, victim byte) {
	t.Helper()
	f, err := os.Create(filepath.Join(dir, "spool.log"))
	require.NoError(t, err)
	write := func(payload []byte) {
		hdr := binary.LittleEndian.AppendUint32(nil, uint32(len(payload)))
		hdr = binary.LittleEndian.AppendUint32(hdr, crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)))
		_, err := f.Write(append(hdr, payload...))
		require.NoError(t, err)
	}
	header := binary.LittleEndian.AppendUint32([]byte{'H'}, 2)
	write(binary.LittleEndian.AppendUint64(header, 5))
	for _, id := range ids {
		write(append(append([]byte{'M'}, id[:]...), keep))
	}
	if victim != 0 {
		id := orderID(victim)
		write(append(binary.LittleEndian.AppendUint64([]byte{'V'}, 0), id[:]...))
	}
	require.NoError(t, f.Close())
}

func TestLegacyShrinkAfterExplicitEviction(t *testing.T) {
	dir := t.TempDir()
	writeLegacyMemo(t, dir, "ABC", 0, 'C')
	cfg := orderConfig(dir, 4)
	cfg.DecisionCache.NonSampledCacheSize = 2
	for range 2 {
		p, c := newDiffProcessor(t, cfg, newSpanCounter())
		c.waitForTick()
		cache := p.(*shardedProcessor).shards[0].nonSampledIDCache
		var members string
		for _, name := range []byte("ABC") {
			if _, ok := cache.Get(orderID(name)); ok {
				members += string(name)
			}
		}
		require.Equal(t, "AB", members)
		require.NoError(t, p.Shutdown(t.Context()))
	}
}

func recoverySpan(id pcommon.TraceID, span byte, keep bool) ptrace.Traces {
	td := spanOf(1, span, keep)
	td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetTraceID(id)
	return td
}

const crashDirEnv = "TAILSPOOL_RECOVERY_CRASH_TEST_DIR"

func killAtRecoveryBoundary() {
	fmt.Println("reached recovery boundary")
	self, err := os.FindProcess(os.Getpid())
	if err != nil {
		panic(err)
	}
	if err = self.Kill(); err != nil {
		panic(err)
	}
}

func runRecoveryChild(t *testing.T, name, dir string, extraEnv ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+name+"$") //nolint:gosec // test re-executes itself
	cmd.Env = append(os.Environ(), crashDirEnv+"="+dir)
	cmd.Env = append(cmd.Env, extraEnv...)
	out, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err())
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	require.Equal(t, -1, exit.ExitCode(), "%s", out)
	require.Contains(t, string(out), "reached recovery boundary")
}

func TestRecoveryPartialRecordCacheAlias(t *testing.T) {
	cfg := orderConfig(os.Getenv(crashDirEnv), 4)
	cfg.MaximumTraceSizeBytes = 1024
	cfg.DecisionCache.NonSampledCacheSize = 2
	request := func() ptrace.Traces {
		id := orderID('U')
		td := recoverySpan(id, 'U', true)
		id[0]++
		large := recoverySpan(id, 'D', false)
		large.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName(strings.Repeat("x", 2048))
		large.ResourceSpans().MoveAndAppendTo(td.ResourceSpans())
		id[0]++
		recoverySpan(id, 'F', true).ResourceSpans().MoveAndAppendTo(td.ResourceSpans())
		return td
	}
	if cfg.Spool.Directory != "" {
		var p processor.Traces
		cfg.Options = []Option{WithNonSampledHooks(func(context.Context, pcommon.TraceID, *TraceData) {
			spoolOf(p).Flush()
			killAtRecoveryBoundary()
		})}
		p, _ = newDiffProcessor(t, cfg, newSpanCounter())
		require.NoError(t, p.ConsumeTraces(t.Context(), request()))
		select {}
	}
	for _, restart := range []bool{false, true} {
		cfg.Spool.Directory = t.TempDir()
		if restart {
			runRecoveryChild(t, t.Name(), cfg.Spool.Directory)
		}
		sink := newSpanCounter()
		p, c := newDiffProcessor(t, cfg, sink)
		if !restart {
			require.NoError(t, p.ConsumeTraces(t.Context(), request()))
			waitSpoolTaken(t, p)
		}
		decideOrderBatch(c)
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
		require.NoError(t, p.Shutdown(t.Context()))
		spans, _ := sink.snapshot()
		require.Equal(t, 1, spans[pcommon.SpanID{'U'}], "restart=%t", restart)
		require.Zero(t, spans[pcommon.SpanID{'D'}])
		require.Zero(t, spans[pcommon.SpanID{'F'}])
	}
}

func TestRecoveryAfterAckBeforeBegin(t *testing.T) {
	seed := func(p processor.Traces, c *testTSPController) {
		sendOrderSpan(t, p, 'A', true)
		decideOrderBatch(c)
		sendOrderSpan(t, p, 'B', false)
		decideOrderBatch(c)
		require.Equal(t, "AB", activeOrder(p))
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
	}
	request := func() ptrace.Traces {
		td := recoverySpan(orderID('A'), 99, false)
		recoverySpan(orderID('C'), 3, false).ResourceSpans().MoveAndAppendTo(td.ResourceSpans())
		return td
	}
	if dir := os.Getenv(crashDirEnv); dir != "" {
		p, c := newDiffProcessor(t, orderConfig(dir, 2), newSpanCounter())
		seed(p, c)
		// The sampler waits for a receiver on this tick's acknowledgment.
		c.tickChan <- make(chan struct{})
		require.NoError(t, p.ConsumeTraces(t.Context(), request()))
		require.Equal(t, 1, spoolOf(p).Stats().UnprocessedRecords)
		killAtRecoveryBoundary()
	}
	for _, restart := range []bool{false, true} {
		dir := t.TempDir()
		if restart {
			runRecoveryChild(t, t.Name(), dir)
		}
		sink := newSpanCounter()
		p, c := newDiffProcessor(t, orderConfig(dir, 2), sink)
		if !restart {
			seed(p, c)
			require.NoError(t, p.ConsumeTraces(t.Context(), request()))
			waitSpoolTaken(t, p)
		}
		decideOrderBatch(c)
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
		require.Equal(t, "BC", activeOrder(p))
		require.NoError(t, p.Shutdown(t.Context()))
		spans, _ := sink.snapshot()
		require.Equal(t, 1, spans[pcommon.SpanID{99}])
		require.Zero(t, spans[pcommon.SpanID{3}])
		data, err := os.ReadFile(filepath.Join(dir, "spool.log"))
		require.NoError(t, err)
		var victims []pcommon.TraceID
		for len(data) > 0 {
			payload := checkedWALPayload(t, data)
			if payload[0] == 'V' {
				require.Len(t, payload, 25)
				victims = append(victims, pcommon.TraceID(payload[9:25]))
			}
			data = data[8+len(payload):]
		}
		require.Equal(t, []pcommon.TraceID{orderID('A')}, victims)
	}
}

func checkedWALPayload(t *testing.T, data []byte) []byte {
	t.Helper()

	require.GreaterOrEqual(t, len(data), 8)
	size := int(binary.LittleEndian.Uint32(data))
	require.Positive(t, size)
	require.GreaterOrEqual(t, len(data)-8, size)
	payload := data[8 : 8+size]
	require.Equal(t, binary.LittleEndian.Uint32(data[4:]), crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)))
	return payload
}

// After Open returns the replacement checkpoint is installed. Kill before
// starting workers or refeeding so the next Open sees only that checkpoint.
func TestRecoveryAliasWALPrefixes(t *testing.T) {
	const limitEnv = "TAILSPOOL_RECOVERY_CRASH_LIMIT"
	openConfig := func(dir string, limit int) spool.Config {
		return spool.Config{
			Directory: dir, ActiveLimit: uint64(limit), KeepActive: true,
			KeepMemo: limit, DropMemo: 2,
		}
	}
	if dir := os.Getenv(crashDirEnv); dir != "" {
		limit, err := strconv.Atoi(os.Getenv(limitEnv))
		require.NoError(t, err)
		_, _, err = spool.Open(openConfig(dir, limit), zap.NewNop(), newSpanCounter())
		require.NoError(t, err)
		killAtRecoveryBoundary()
		return
	}

	seed := t.TempDir()
	runRecoveryChild(t, "TestRecoveryPartialRecordCacheAlias", seed)
	wal, err := os.ReadFile(filepath.Join(seed, "spool.log"))
	require.NoError(t, err)

	// Expected exported span IDs by the last intact frame. The D frame
	// precedes L so caching D's decision and settling its beyond-watermark
	// association cannot be split across a WAL truncation; both D and F
	// inherit the drop as soon as D is durable.
	type prefix struct {
		name          string
		kind          byte
		atFour, atOne string
	}
	frames := []prefix{
		{"header", 'H', "", ""},
		{"watermark", 'W', "", ""},
		{"registered", 'T', "U", ""},
		{"attached_U", 'A', "U", ""},
		{"attached_D", 'A', "U", ""},
		{"cached_D", 'D', "U", "U"},
		{"settled_D", 'L', "U", "U"},
	}
	copyPrefix := func(t *testing.T, data []byte) string {
		t.Helper()
		dir := t.TempDir()
		require.NoError(t, os.CopyFS(dir, os.DirFS(seed)))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "spool.log"), data, 0o600))
		return dir
	}
	verify := func(t *testing.T, data []byte, checkpointLimit, limit int, want string) {
		t.Helper()
		dir := copyPrefix(t, data)
		if checkpointLimit > 0 {
			runRecoveryChild(t, "TestRecoveryAliasWALPrefixes", dir, limitEnv+"="+strconv.Itoa(checkpointLimit))
		}
		cfg := orderConfig(dir, uint64(limit))
		cfg.MaximumTraceSizeBytes = 1024
		cfg.DecisionCache.NonSampledCacheSize = 2
		sink := newSpanCounter()
		p, c := newDiffProcessor(t, cfg, sink)
		decideOrderBatch(c)
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
		require.NoError(t, p.Shutdown(t.Context()))
		counts, _ := sink.snapshot()
		expected := map[pcommon.SpanID]int{}
		for _, id := range []byte(want) {
			expected[pcommon.SpanID{id}] = 1
		}
		require.Equal(t, expected, counts)
	}
	var end int
	prev := prefix{}
	for _, frame := range frames {
		start := end
		payload := checkedWALPayload(t, wal[start:])
		require.Equal(t, frame.kind, payload[0], frame.name)
		if frame.kind == 'A' || frame.kind == 'L' {
			idx := uint32(1)
			if frame.name == "attached_U" {
				idx = 0
			}
			require.Equal(t, idx, binary.LittleEndian.Uint32(payload[9:]))
		}
		end += 8 + len(payload)
		t.Run(frame.name+"/bad_crc", func(t *testing.T) {
			corrupt := append([]byte(nil), wal[:end]...)
			corrupt[start+4] ^= 1 // Change the checksum of a complete frame.
			dir := copyPrefix(t, corrupt)
			_, _, err := spool.Open(spool.Config{Directory: dir}, zap.NewNop(), newSpanCounter())
			require.ErrorContains(t, err, "checksum mismatch")
			unchanged, err := os.ReadFile(filepath.Join(dir, "spool.log"))
			require.NoError(t, err)
			require.Equal(t, corrupt, unchanged)
		})
		for _, cut := range []struct {
			name   string
			offset int
			last   prefix
		}{
			{"partial_header", start + 4, prev}, {"partial_payload", end - 1, prev}, {"complete", end, frame},
		} {
			for _, limit := range []int{4, 1} {
				want := cut.last.atFour
				if limit == 1 {
					want = cut.last.atOne
				}
				for _, checkpointLimit := range []int{0, limit} {
					t.Run(fmt.Sprintf("%s/%s/limit%d/secondCrash=%t", frame.name, cut.name, limit, checkpointLimit != 0), func(t *testing.T) {
						verify(t, wal[:cut.offset], checkpointLimit, limit, want)
					})
				}
			}
			t.Run(frame.name+"/"+cut.name+"/checkpoint4_then_open1", func(t *testing.T) {
				verify(t, wal[:cut.offset], 4, 1, cut.last.atOne)
			})
		}
		if frame.name == "attached_D" {
			t.Run("checkpoint4_then_open1_before_refeed", func(t *testing.T) {
				dir := copyPrefix(t, wal[:end])
				runRecoveryChild(t, "TestRecoveryAliasWALPrefixes", dir, limitEnv+"=4")
				s, recovered, err := spool.Open(openConfig(dir, 1), zap.NewNop(), newSpanCounter())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, s.Stop()) })
				require.Len(t, recovered.Refeed, 1)
				r := recovered.Refeed[0]
				// U and D had entered, F had not. Open must already have
				// removed U before the sampler sees D and F.
				require.Equal(t, 2, r.ProcessedPrefix)
				require.Equal(t, []int{1, 2}, r.Assocs)
			})
			// Both U and D already entered. Shrink commits U's eviction in the
			// checkpoint even if capacity grows again before refeed starts.
			t.Run("shrink_then_regrow", func(t *testing.T) { verify(t, wal[:end], 1, 4, "") })
		}
		prev = frame
	}
	require.Len(t, wal, end)
}

// Restoring aliases into an enabled cache collapses them to one key.
// The next insertion still has room, so it must not retire A in the WAL.
func TestCacheMigrationWithAliases(t *testing.T) {
	a, b := orderID('A'), orderID('B')
	alias := b
	alias[0]++
	for _, version := range []string{"v2", "v3"} {
		for _, keep := range []bool{false, true} {
			for _, restart := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/keep=%t/restart=%t", version, keep, restart), func(t *testing.T) {
					cfg := orderConfig(t.TempDir(), 4)
					ids := []pcommon.TraceID{a, b, alias}
					seedAliasDecisions(t, cfg, version, ids, keep)
					if keep {
						cfg.DecisionCache.SampledCacheSize = 3
					} else {
						cfg.DecisionCache.NonSampledCacheSize = 3
					}
					checkMigratedDecision(t, cfg, restart, keep)
				})
			}
		}
	}
}

func seedAliasDecisions(t *testing.T, cfg Config, version string, ids []pcommon.TraceID, keep bool) {
	t.Helper()
	if version == "v2" {
		flag := byte(0)
		if keep {
			flag = 1
		}
		writeLegacyIDs(t, cfg.Spool.Directory, ids, flag, 0)
	} else {
		p, c := newDiffProcessor(t, cfg, newSpanCounter())
		for i, id := range ids {
			require.NoError(t, p.ConsumeTraces(t.Context(), recoverySpan(id, byte(i+1), keep)))
			waitSpoolTaken(t, p)
			decideOrderBatch(c)
		}
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
		require.NoError(t, p.Shutdown(t.Context()))
	}
}

func checkMigratedDecision(t *testing.T, cfg Config, restart, keep bool) {
	t.Helper()
	sink := newSpanCounter()
	p, c := newDiffProcessor(t, cfg, sink)
	checkRepresentative := func() {
		t.Helper()
		c.waitForTick() // restoreSpool runs before the sampler accepts a tick.
		b := orderID('B')
		latest := b
		latest[0]++
		sh := p.(*shardedProcessor).shards[0]
		restored := sh.nonSampledIDCache
		if keep {
			restored = sh.sampledIDCache
		}
		require.True(t, cache.HasSpoolDecision(restored, latest, true))
		require.False(t, cache.HasSpoolDecision(restored, b, true))

		// Compare the full ID in the installed snapshot independently of the
		// online lookup. Both aliases would hit with a normal 64-bit Get.
		raw, err := os.ReadFile(filepath.Join(cfg.Spool.Directory, "spool.log"))
		require.NoError(t, err)
		var representatives []pcommon.TraceID
		for len(raw) > 0 {
			payload := checkedWALPayload(t, raw)
			if payload[0] == 'M' {
				require.GreaterOrEqual(t, len(payload), 17)
				id := pcommon.TraceID(payload[1:17])
				if id == b || id == latest {
					representatives = append(representatives, id)
				}
			}
			raw = raw[8+len(payload):]
		}
		require.Equal(t, []pcommon.TraceID{latest}, representatives)
	}
	checkRepresentative()
	sendOrderSpan(t, p, 'D', keep)
	decideOrderBatch(c)
	require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
	if restart {
		require.NoError(t, p.Shutdown(t.Context()))
		p, c = newDiffProcessor(t, cfg, sink)
		checkRepresentative()
	}
	require.NoError(t, p.ConsumeTraces(t.Context(), recoverySpan(orderID('A'), 99, !keep)))
	waitSpoolTaken(t, p)
	decideOrderBatch(c)
	require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
	require.NoError(t, p.Shutdown(t.Context()))
	got, _ := sink.snapshot()
	want := 0
	if keep {
		want = 1
	}
	require.Equal(t, want, got[pcommon.SpanID{99}])
}

// B,A,B′ tests where the surviving representative sits in write order.
// A,B,B′ distinguishes trimming first: keeping the last two raw IDs
// before collapsing aliases would lose A.
func TestCacheMigrationAliasShrink(t *testing.T) {
	a, b := orderID('A'), orderID('B')
	latest := b
	latest[0]++
	for _, version := range []string{"v2", "v3"} {
		for _, keep := range []bool{false, true} {
			for _, tc := range []struct {
				name string
				ids  []pcommon.TraceID
			}{
				{"nonadjacent", []pcommon.TraceID{b, a, latest}},
				{"adjacent", []pcommon.TraceID{a, b, latest}},
			} {
				t.Run(fmt.Sprintf("%s/keep=%t/%s", version, keep, tc.name), func(t *testing.T) {
					cfg := orderConfig(t.TempDir(), 4)
					seedAliasDecisions(t, cfg, version, tc.ids, keep)
					kind := byte('D')
					if keep {
						cfg.DecisionCache.SampledCacheSize = 2
						kind = 'K'
					} else {
						cfg.DecisionCache.NonSampledCacheSize = 2
					}
					p, c := newDiffProcessor(t, cfg, newSpanCounter())
					defer func() { require.NoError(t, p.Shutdown(t.Context())) }()
					c.waitForTick()
					sh := p.(*shardedProcessor).shards[0]
					restored := sh.nonSampledIDCache
					if keep {
						restored = sh.sampledIDCache
					}
					require.False(t, cache.HasSpoolDecision(restored, b, true))
					require.True(t, cache.HasSpoolDecision(restored, latest, true))
					var members []pcommon.TraceID
					for _, f := range recoveryWALFrames(t, cfg.Spool.Directory) {
						if f[0] == 'M' {
							require.GreaterOrEqual(t, len(f), 17)
							members = append(members, pcommon.TraceID(f[1:17]))
						}
					}
					require.Equal(t, []pcommon.TraceID{a, latest}, members)
					for _, step := range []struct {
						insert byte
						victim pcommon.TraceID
					}{{'D', a}, {'E', latest}} {
						sendOrderSpan(t, p, step.insert, keep)
						decideOrderBatch(c)
						spoolOf(p).Flush()
						var victims []pcommon.TraceID
						for _, f := range recoveryWALFrames(t, cfg.Spool.Directory) {
							if f[0] != kind {
								continue
							}
							require.GreaterOrEqual(t, len(f), 25)
							if pcommon.TraceID(f[9:25]) == orderID(step.insert) {
								require.Len(t, f, 53) // v3 decision including its displaced full ID.
								victims = append(victims, pcommon.TraceID(f[37:53]))
							}
						}
						require.Equal(t, []pcommon.TraceID{step.victim}, victims)
						require.False(t, cache.HasSpoolDecision(restored, step.victim, true))
						require.True(t, cache.HasSpoolDecision(restored, orderID(step.insert), true))
					}
				})
			}
		}
	}
}

func recoveryWALFrames(t *testing.T, dir string) [][]byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "spool.log"))
	require.NoError(t, err)
	var frames [][]byte
	for len(raw) > 0 {
		f := checkedWALPayload(t, raw)
		frames = append(frames, f)
		raw = raw[8+len(f):]
	}
	return frames
}

// Only the crash child wraps its external LRU. The next fragment's Get
// runs after Y's Attach and before the same record can reach End.
type pauseOnLookupCache struct {
	cache.Cache
	trigger pcommon.TraceID
	paused  chan struct{}
}

func (c pauseOnLookupCache) Get(id pcommon.TraceID) (cache.DecisionMetadata, bool) {
	if id == c.trigger {
		close(c.paused)
		select {} // The parent will verify the WAL after the child is killed.
	}
	return c.Cache.Get(id)
}

func TestRecoveryDiscardsOldDecisionForPendingID(t *testing.T) {
	t.Run("old_keep", func(t *testing.T) { checkPendingIDRecovery(t, true, false) })
	t.Run("old_drop", func(t *testing.T) { checkPendingIDRecovery(t, false, false) })
	t.Run("old_drop_before_end", func(t *testing.T) { checkPendingIDRecovery(t, false, true) })
}

func checkPendingIDRecovery(t *testing.T, oldKeep, beforeEnd bool) {
	t.Helper()
	paused := make(chan struct{})
	start := func(dir string, sink *spanCounter) (processor.Traces, *testTSPController) {
		cfg := orderConfig(dir, 8)
		lru, err := cache.NewLRUDecisionCache(2)
		require.NoError(t, err)
		if oldKeep {
			cfg.DecisionCache.SampledCacheSize = 2
			cfg.Options = []Option{WithSampledDecisionCache(lru)}
		} else {
			cfg.DecisionCache.NonSampledCacheSize = 2
			if beforeEnd && os.Getenv(crashDirEnv) != "" {
				lru = pauseOnLookupCache{Cache: lru, trigger: orderID('Q'), paused: paused}
			}
			cfg.Options = []Option{WithNonSampledDecisionCache(lru)}
		}
		return newDiffProcessor(t, cfg, sink)
	}
	seed := func(p processor.Traces, c *testTSPController) {
		// FIFO retains Y while the injected LRU evicts it on insertion of Z.
		for _, id := range []byte("XYXZ") {
			sendOrderSpan(t, p, id, oldKeep)
			decideOrderBatch(c)
		}
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
		request := recoverySpan(orderID('Y'), 99, !oldKeep)
		if beforeEnd {
			recoverySpan(orderID('Q'), 100, false).ResourceSpans().MoveAndAppendTo(request.ResourceSpans())
		}
		require.NoError(t, p.ConsumeTraces(t.Context(), request))
		waitSpoolTaken(t, p)
	}
	if dir := os.Getenv(crashDirEnv); dir != "" {
		p, c := start(dir, newSpanCounter())
		seed(p, c)
		if beforeEnd {
			<-paused
			spoolOf(p).Flush()
			killAtRecoveryBoundary()
			return
		}
		require.Eventually(t, func() bool {
			spoolOf(p).Flush()
			var kinds []byte
			for _, payload := range recoveryWALFrames(t, dir) {
				kinds = append(kinds, payload[0])
			}
			return strings.HasSuffix(string(kinds), "TAP")
		}, 3*time.Second, time.Millisecond)
		killAtRecoveryBoundary()
		return
	}
	for _, restart := range []bool{false, true} {
		dir := t.TempDir()
		if restart {
			runRecoveryChild(t, t.Name(), dir)
			if beforeEnd {
				frames := recoveryWALFrames(t, dir)
				require.GreaterOrEqual(t, len(frames), 2)
				record, attached := frames[len(frames)-2], frames[len(frames)-1]
				require.Equal(t, byte('T'), record[0])
				require.Len(t, record, 77) // T header and two associations.
				require.Equal(t, orderID('Y'), pcommon.TraceID(record[37:53]))
				require.Equal(t, orderID('Q'), pcommon.TraceID(record[57:73]))
				require.Len(t, attached, 13)
				require.Equal(t, byte('A'), attached[0])
				require.Equal(t, record[1:9], attached[1:9])
				require.Zero(t, binary.LittleEndian.Uint32(attached[9:]))
			}
		}
		sink := newSpanCounter()
		p, c := start(dir, sink)
		if !restart {
			seed(p, c)
		}
		decideOrderBatch(c)
		require.Eventually(t, func() bool { return spoolOf(p).Stats().LiveRecords == 0 }, 3*time.Second, time.Millisecond)
		require.NoError(t, p.Shutdown(t.Context()))
		got, _ := sink.snapshot()
		want := 1
		if oldKeep {
			want = 0
		}
		require.Equal(t, want, got[pcommon.SpanID{99}], "restart=%t", restart)
	}
}
