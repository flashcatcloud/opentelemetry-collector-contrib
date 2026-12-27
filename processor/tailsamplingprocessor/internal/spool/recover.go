// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package spool // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"
)

type segment struct {
	id      uint32
	path    string
	f       *os.File
	missing bool
	// size includes the space reserved by writes still in progress.
	size int64
	refs int
	// writers counts Register calls writing into the segment outside the
	// lock. A sealed segment is synced, closed, and removed only once they are done.
	writers  int
	needSync bool
	syncing  bool
}

func readSegment(seg *segment, buf []byte, off int64) (int, error) {
	if seg.missing || seg.path == "" {
		return 0, fmt.Errorf("segment %d is missing", seg.id)
	}
	f, err := os.Open(seg.path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	return f.ReadAt(buf, off)
}

func writeSegment(seg *segment, buf []byte, off int64) (int, error) {
	return seg.f.WriteAt(buf, off)
}

func segmentPath(dir string, id uint32) string {
	return filepath.Join(dir, "segments", fmt.Sprintf("%08x.otlp", id))
}

func (s *Spool) openSegmentLocked(id uint32) (*segment, error) {
	path := segmentPath(s.cfg.Directory, id)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	seg := &segment{id: id, path: path, f: f, size: info.Size()}
	s.segs[id] = seg
	return seg, nil
}

func (s *Spool) rotate() error {
	old := s.active
	if err := s.rotateForEvictionLocked(); err != nil {
		return err
	}
	old.needSync = s.cfg.SyncOnRotate
	s.sealedLocked(old)
	return nil
}

// rotateForEvictionLocked opens the next empty segment and switches s.active
// without starting background fsync on the old segment, used when the caller
// is about to drop every remaining record in the old segment immediately.
func (s *Spool) rotateForEvictionLocked() error {
	old := s.active
	if old.id == math.MaxUint32 {
		return errors.New("tail spool segment id overflow")
	}
	seg, err := s.openSegmentLocked(old.id + 1)
	if err != nil {
		return err
	}
	if seg.size != 0 {
		delete(s.segs, seg.id)
		_ = seg.f.Close()
		return fmt.Errorf("segment %d already has data", seg.id)
	}
	s.active = seg
	return nil
}

// sealedLocked syncs a sealed segment once no write is in progress, or
// removes it immediately if nothing references it.
func (s *Spool) sealedLocked(seg *segment) {
	if seg.writers > 0 {
		return
	}
	if seg.refs == 0 && s.segs[seg.id] == seg {
		seg.needSync = false
		s.removeSegmentLocked(seg)
		return
	}
	if seg.needSync {
		seg.needSync = false
		seg.syncing = true
		s.background.Add(1)
		go s.syncSegment(seg)
		return
	}
	// Sealed segment has no writers and no pending sync: close its write FD
	// so live backlog segments do not exhaust file descriptors.
	if seg.f != nil {
		_ = seg.f.Close()
		seg.f = nil
	}
}

// syncSegment fsyncs a sealed segment, which is no longer written.
func (s *Spool) syncSegment(seg *segment) {
	defer s.background.Done()
	err := seg.f.Sync()
	s.mu.Lock()
	defer s.mu.Unlock()
	seg.syncing = false
	if err != nil {
		s.fatalLocked("sync segment", segmentPath(s.cfg.Directory, seg.id), err)
		return
	}
	if s.fatalErr != nil {
		return
	}
	if seg.refs == 0 && s.segs[seg.id] == seg {
		s.removeSegmentLocked(seg)
		return
	}
	if seg.f != nil {
		_ = seg.f.Close()
		seg.f = nil
	}
}

func (s *Spool) removeSegmentLocked(seg *segment) {
	// syncSegment, or the last write through sealedLocked, removes it once
	// done.
	if s.fatalErr != nil || seg.syncing || seg.writers > 0 {
		return
	}
	// The commits that released the segment must reach the file first, or a
	// restart would find registrations pointing into a removed segment.
	if s.log != nil {
		if err := s.flushLogLocked(); err != nil {
			s.fatalLocked("flush WAL before segment removal", logPath(s.cfg.Directory), err, zap.Uint32("segment", seg.id))
			return
		}
	}
	if seg.f != nil {
		_ = seg.f.Close()
		seg.f = nil
	}
	if err := os.Remove(segmentPath(s.cfg.Directory, seg.id)); err != nil && !errors.Is(err, os.ErrNotExist) {
		s.logger.Warn("Failed to remove tail spool segment", zap.Uint32("segment", seg.id), zap.Error(err))
		return
	}
	if _, ok := s.segs[seg.id]; ok {
		delete(s.segs, seg.id)
		s.diskBytes -= seg.size
		if s.diskBytes < 0 {
			s.diskBytes = 0
		}
	}
}

// Recovered describes the state restored from disk.
type Recovered struct {
	// Refeed lists, in sequence order, records with associations that were
	// not decided before the restart. The processor must handle the listed
	// fragments again to rebuild its pending traces.
	Refeed []RefeedRecord
	// Memo lists recent decisions in decision order.
	Memo []memoEntry
}

// RefeedRecord is a record with associations to process again.
type RefeedRecord struct {
	// ProcessedPrefix counts associations already visited before the restart.
	ProcessedPrefix int
	Record          *Record
	// Assocs are the indexes of the associations to process again.
	Assocs []int
}

// MemoEntry is a decision restored after a restart.
type MemoEntry = memoEntry

// Open replays the log in cfg.Directory and returns a spool that delivers
// kept spans to next once Start is called.
func Open(cfg Config, logger *zap.Logger, next consumer.Traces) (*Spool, *Recovered, error) {
	if err := ensureDir(cfg.Directory); err != nil {
		return nil, nil, err
	}
	if cfg.MinFreeDisk > 0 {
		if _, err := freeDiskSpace(cfg.Directory); err != nil {
			return nil, nil, fmt.Errorf("check free disk space for tail spool: %w", err)
		}
	}
	lock, err := lockDir(cfg.Directory)
	if err != nil {
		return nil, nil, err
	}
	opened := false
	stopCtx, stopCancel := context.WithCancel(context.Background())
	defer func() {
		if !opened {
			stopCancel()
			if lock != nil {
				lock.Close()
			}
		}
	}()
	s := &Spool{
		lock:       lock,
		cfg:        cfg,
		logger:     logger,
		next:       next,
		segs:       map[uint32]*segment{},
		records:    map[uint64]*Record{},
		memo:       newMemo(math.MaxInt, math.MaxInt),
		nextSeq:    1,
		wake:       make(chan struct{}, 1),
		stopped:    make(chan struct{}),
		stopCtx:    stopCtx,
		stopCancel: stopCancel,

		retryTimers: map[*time.Timer]struct{}{},
		readAt:      readSegment,
		writeAt:     writeSegment,
		freeDiskFn:  freeDiskSpace,
	}
	if cfg.MaxUnprocessed > 0 {
		s.room = make(chan struct{}, cfg.MaxUnprocessed)
	}
	s.readyCond = sync.NewCond(&s.mu)

	f, err := os.OpenFile(logPath(cfg.Directory), os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, nil, err
	}
	rp := &replay{s: s, pending: map[pcommon.TraceID]*Pending{}}
	end, err := readLog(f, rp.apply)
	if err != nil {
		f.Close()
		return nil, nil, fmt.Errorf("replay tail spool log: %w", err)
	}
	if info, statErr := f.Stat(); statErr == nil && info.Size() > end {
		logger.Warn("Truncating torn tail spool WAL tail",
			zap.String("path", logPath(cfg.Directory)),
			zap.Int64("truncated_from", info.Size()),
			zap.Int64("truncated_to", end))
	}
	if err = f.Truncate(end); err != nil {
		f.Close()
		return nil, nil, err
	}
	if _, err = f.Seek(end, io.SeekStart); err != nil {
		f.Close()
		return nil, nil, err
	}
	// Select shrink victims before opening the live writer. The new snapshot
	// publishes all membership and association changes in one rename.
	s.reconcileRecoveredMemo()
	s.trimActive()
	// Apply current cache limits only after all recorded displacements and
	// capacity evictions have been replayed.
	s.memo.capacity = [2]int{cfg.DropMemo, cfg.KeepMemo}
	for i, order := range s.memo.order {
		for order.Len() > s.memo.capacity[i] {
			s.memo.remove(order.Front().Value.(memoEntry).ID)
		}
	}
	s.log = newLogWriter(f, end)

	rec, err := s.finishReplay()
	if err != nil {
		s.log.f.Close()
		for _, seg := range s.segs {
			if seg.f != nil {
				seg.f.Close()
			}
		}
		return nil, nil, err
	}
	opened = true
	return s, rec, nil
}

type replay struct {
	s         *Spool
	order     []uint64
	swept     int
	readyDead int
	// pending holds the instance of each trace as the log rebuilds it.
	pending map[pcommon.TraceID]*Pending
}

func (rp *replay) record(seq uint64) *Record {
	return rp.s.records[seq]
}

func (rp *replay) settle(id pcommon.TraceID, keep bool) {
	if p, ok := rp.pending[id]; ok {
		delete(rp.pending, id)
		rp.s.settlePendingLocked(p, keep)
	}
}

func (rp *replay) apply(f frame) error {
	s := rp.s
	switch f.kind {
	case frameHeader:
		if f.legacy {
			s.logger.Info("Restoring v2 tail spool decisions in decision order")
		}
		s.nextSeq = max(s.nextSeq, f.seq)
	case frameRecord:
		// The segment of a record committed later in the log may already be
		// gone, so files are only opened for records still live at the end.
		seg, ok := s.segs[f.seg]
		if !ok {
			seg = &segment{id: f.seg}
			s.segs[f.seg] = seg
		}
		r := &Record{
			seq: f.seq, seg: seg, off: f.off, length: f.length, arrival: f.arrival,
			assocs: f.assocs, state: make([]assocState, len(f.assocs)), open: len(f.assocs),
		}
		seg.refs++
		s.records[r.seq] = r
		rp.order = append(rp.order, r.seq)
		s.nextSeq = max(s.nextSeq, f.seq+1)
	case frameAttached:
		r := rp.record(f.seq)
		if r == nil || uint64(f.idx) >= uint64(len(r.assocs)) {
			return fmt.Errorf("%w: attached index %d in record %d", errCorrupt, f.idx, f.seq)
		}
		r.attachedThrough = max(r.attachedThrough, int(f.idx)+1)
	case frameProcessed:
		s.processed = max(s.processed, f.seq)
	case frameWatermark:
		rp.sweep(f.seq)
	case frameKeep, frameDrop:
		rp.sweep(f.seq)
		s.memo.replace(f.id, f.kind == frameKeep, f.enter, f.displaced)
		rp.settle(f.id, f.kind == frameKeep)
		if err := rp.settleBeyond(f.beyond, f.kind == frameKeep); err != nil {
			return err
		}
	case frameEvict:
		rp.sweep(f.seq)
		s.memo.remove(f.id)
		rp.settle(f.id, false)
		if err := rp.settleBeyond(f.beyond, false); err != nil {
			return err
		}
	case frameLate:
		r := rp.record(f.seq)
		if r == nil {
			return nil
		}
		if uint64(f.idx) >= uint64(len(r.assocs)) {
			return fmt.Errorf("%w: association %d not in record %d", errCorrupt, f.idx, f.seq)
		}
		i := int(f.idx)
		if r.state[i] == pending {
			id := r.assocs[i].ID
			p := rp.pending[id]
			p.refs = slices.DeleteFunc(p.refs, func(ref assocRef) bool { return ref.rec == r && ref.idx == i })
			if len(p.refs) == 0 {
				delete(rp.pending, id)
				s.pendingTraces--
			}
			r.state[i] = unsettled
		}
		s.settleLocked(r, i, f.keep)
	case frameCommit:
		if r := rp.record(f.seq); r != nil {
			wasReady := r.open == 0 && r.keeps > 0
			s.releaseLocked(r)
			if wasReady {
				rp.readyDead++
				if rp.readyDead >= 4096 && rp.readyDead*2 >= len(s.ready) {
					s.ready = slices.DeleteFunc(s.ready, func(x *Record) bool { return x.done })
					rp.readyDead = 0
				}
			}
		}
	case frameMemo:
		s.memo.put(f.id, f.keep, f.enter)
	}
	return nil
}

// sweep attaches the unsettled associations of records up to wm.
func (rp *replay) sweep(wm uint64) {
	s := rp.s
	s.processed = max(s.processed, wm)
	if wm <= s.wm {
		return
	}
	s.wm = wm
	for rp.swept < len(rp.order) && rp.order[rp.swept] <= wm {
		seq := rp.order[rp.swept]
		rp.swept++
		r := s.records[seq]
		if r == nil || r.done {
			continue
		}
		for i := range r.assocs {
			if r.state[i] != unsettled {
				continue
			}
			rp.attachOne(r, i)
		}
	}
	if rp.swept >= 4096 && rp.swept*2 >= len(rp.order) {
		n := copy(rp.order, rp.order[rp.swept:])
		rp.order = rp.order[:n]
		rp.swept = 0
	}
}

func (rp *replay) settleBeyond(beyond []Position, keep bool) error {
	for _, pos := range beyond {
		r := rp.record(pos.Seq)
		if r == nil {
			continue
		}
		if uint64(pos.Index) >= uint64(len(r.assocs)) {
			return fmt.Errorf("%w: association %d not in record %d", errCorrupt, pos.Index, pos.Seq)
		}
		rp.s.settleLocked(r, int(pos.Index), keep)
	}
	return nil
}

func (rp *replay) attachOne(r *Record, i int) {
	id := r.assocs[i].ID
	p, ok := rp.pending[id]
	if !ok {
		p = &Pending{}
		rp.pending[id] = p
	}
	rp.s.attachLocked(p, r, i)
}

func (r *Record) processedPrefix(processed uint64) int {
	if r.seq <= processed {
		return len(r.assocs)
	}
	return r.attachedThrough
}

// Rebuild cache membership before applying the new capacity. Older logs and
// uncached activity tables can retain multiple full IDs for one cache key.
func (s *Spool) reconcileRecoveredMemo() {
	for i, order := range s.memo.order {
		key := s.cfg.cacheKey(i == side(true))
		if key == nil {
			continue
		}
		seen := make(map[uint64]bool)
		for e := order.Back(); e != nil; {
			prev := e.Prev()
			id := e.Value.(memoEntry).ID
			k := key(id)
			if seen[k] {
				s.memo.remove(id)
			} else {
				seen[k] = true
			}
			e = prev
		}
	}
	// A still-open fragment already attached before the crash is evidence
	// that its full ID missed the online caches, even above the W watermark.
	for _, r := range s.records {
		for i, a := range r.assocs[:r.processedPrefix(s.processed)] {
			if r.state[i] == unsettled || r.state[i] == pending {
				s.memo.remove(a.ID)
			}
		}
	}
}

// trimActive applies a smaller activity limit to the replayable instances.
// A registered request beyond the processed boundary will enter during
// refeed. Its associations must remain open even if they reuse a victim ID.
func (s *Spool) trimActive() {
	if s.cfg.ActiveLimit == 0 || s.cfg.BlockOnOverflow {
		return
	}
	decisions := s.memo.entries()
	var candidates []memoEntry
	for _, e := range decisions {
		if (e.Keep && s.cfg.KeepActive) || (!e.Keep && s.cfg.DropActive) {
			candidates = append(candidates, e)
		}
	}
	pendingIDs := make(map[pcommon.TraceID]bool)
	records := s.sortedRecordsLocked()
	for _, r := range records {
		for i, a := range r.assocs[:r.processedPrefix(s.processed)] {
			if r.state[i] == kept || r.state[i] == dropped || pendingIDs[a.ID] || s.memo.byID[a.ID] != nil {
				continue
			}
			pendingIDs[a.ID] = true
			candidates = append(candidates, memoEntry{ID: a.ID, Enter: Position{r.seq, uint32(i)}})
		}
	}
	if uint64(len(candidates)) > s.cfg.ActiveLimit {
		sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].Enter.Before(candidates[j].Enter) })
		victims := make(map[pcommon.TraceID]bool)
		for _, e := range candidates[:uint64(len(candidates))-s.cfg.ActiveLimit] {
			s.memo.remove(e.ID)
			victims[e.ID] = true
		}
		for _, r := range records {
			for i, a := range r.assocs[:r.processedPrefix(s.processed)] {
				if victims[a.ID] {
					s.settleLocked(r, i, false)
				}
			}
		}
	}
}

// finishReplay reopens segments, removes unreferenced files, and prepares
// the records that must be processed again.
func (s *Spool) finishReplay() (*Recovered, error) {
	s.pendingTraces = 0
	s.stats.Committed = 0

	for id, seg := range s.segs {
		if seg.refs == 0 {
			delete(s.segs, id)
			continue
		}
		seg.path = segmentPath(s.cfg.Directory, id)
		info, err := os.Stat(seg.path)
		if errors.Is(err, os.ErrNotExist) {
			seg.missing = true
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("stat segment %d: %w", id, err)
		}
		seg.size = info.Size()
	}
	for _, r := range s.sortedRecordsLocked() {
		var readErr error
		if r.seg.missing {
			readErr = fmt.Errorf("segment %d is missing", r.seg.id)
		} else if r.off < 0 || r.off > r.seg.size || int64(r.length) > r.seg.size-r.off {
			readErr = fmt.Errorf("record %d extends past segment %d", r.seq, r.seg.id)
		}
		if readErr != nil {
			if err := s.commitUnreadableLocked(r, readErr); err != nil {
				return nil, fmt.Errorf("commit unreadable record %d: %w", r.seq, err)
			}
		}
	}

	// Compact s.ready in a single O(N) pass after replay instead of deleting
	// per frameCommit (which would be O(N^2) on large backlogs).
	s.ready = slices.DeleteFunc(s.ready, func(x *Record) bool { return x.done })

	rec := &Recovered{Memo: s.memo.entries()}
	for _, r := range s.sortedRecordsLocked() {
		var open []int
		for i, st := range r.state {
			if st == pending || st == unsettled {
				r.state[i] = unsettled
				open = append(open, i)
			}
		}
		switch {
		case len(open) > 0:
			rec.Refeed = append(rec.Refeed, RefeedRecord{Record: r, Assocs: open, ProcessedPrefix: r.processedPrefix(s.processed)})
		case r.keeps > 0:
			r.compactReady()
		default:
			// Zero-association or all-dropped record whose frameCommit had not
			// flushed before shutdown: release now so it is not persisted into
			// the new snapshot and does not pin its segment forever.
			s.releaseLocked(r)
		}
	}
	// Drop any segments whose last live records were released above so the
	// obsolete scan below deletes their files only after installLocked
	// atomically replaces spool.log.
	for id, seg := range s.segs {
		if seg.refs == 0 {
			delete(s.segs, id)
		}
	}
	// Records to refeed count as unprocessed again.
	s.wm = s.nextSeq - 1
	if len(rec.Refeed) > 0 {
		s.wm = rec.Refeed[0].Record.seq - 1
	}

	var obsolete []string
	var maxID uint32
	entries, err := os.ReadDir(filepath.Join(s.cfg.Directory, "segments"))
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".otlp")
		if !ok {
			continue
		}
		id, parseErr := strconv.ParseUint(name, 16, 32)
		if parseErr != nil {
			continue
		}
		maxID = max(maxID, uint32(id))
		if _, ok := s.segs[uint32(id)]; ok {
			continue
		}
		obsolete = append(obsolete, filepath.Join(s.cfg.Directory, "segments", e.Name()))
	}
	for id := range s.segs {
		maxID = max(maxID, id)
	}
	s.diskBytes = 0
	for _, seg := range s.segs {
		s.diskBytes += seg.size
	}
	if maxID == math.MaxUint32 {
		return nil, errors.New("tail spool segment id overflow")
	}
	active, err := s.openSegmentLocked(maxID + 1)
	if err != nil {
		return nil, err
	}
	s.active = active
	tmp := logPath(s.cfg.Directory) + ".tmp"
	w, err := writeSnapshot(tmp, s.snapshotLocked())
	if err != nil {
		return nil, err
	}
	if err := s.installLocked(w, tmp, w.size); err != nil {
		return nil, err
	}
	for _, path := range obsolete {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	return rec, nil
}

// maybeCheckpointLocked starts a checkpoint once the log has grown well past
// the last one, which keeps a large live state from being rewritten over and
// over.
func (s *Spool) maybeCheckpointLocked() {
	if s.cfg.CheckpointBytes <= 0 || s.checkpointing || s.stopping {
		return
	}
	if s.log.size <= max(s.cfg.CheckpointBytes, 2*s.lastSnapshot) {
		return
	}
	snapshot := s.snapshotLocked()
	s.checkpointing = true
	s.log.tail = make([]byte, 0, 64<<10)
	s.background.Add(1)
	go s.checkpoint(snapshot)
}

// checkpoint writes the snapshot outside the lock while the current log
// keeps receiving frames and a copy of them, then appends the copy to the
// snapshot and atomically replaces the log with it.
func (s *Spool) checkpoint(cut checkpointSnapshot) {
	defer s.background.Done()
	tmp := logPath(s.cfg.Directory) + ".tmp"
	w, err := writeSnapshot(tmp, cut)
	if s.snapshotWritten != nil {
		s.snapshotWritten(w)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	tail := s.log.tail
	s.log.tail = nil
	s.checkpointing = false
	if s.stopping || s.fatalErr != nil {
		if w != nil {
			w.f.Close()
		}
		os.Remove(tmp)
		return
	}
	if err != nil {
		s.fatalLocked("write checkpoint", tmp, err)
		return
	}
	snapshot := w.size
	if err := w.appendEncoded(tail); err != nil {
		w.f.Close()
		s.fatalLocked("append checkpoint tail", tmp, err)
		return
	}
	if err := s.installLocked(w, tmp, snapshot); err != nil {
		s.fatalLocked("install checkpoint", tmp, err)
		return
	}
}

func (s *Spool) installLocked(w *logWriter, tmp string, snapshot int64) error {
	// Both the snapshot and its tail must reach the file before it replaces the live WAL.
	if err := w.f.Sync(); err != nil {
		w.f.Close()
		return fmt.Errorf("sync checkpoint: %w", err)
	}
	if err := os.Rename(tmp, logPath(s.cfg.Directory)); err != nil {
		w.f.Close()
		return err
	}
	if dirF, err := os.Open(s.cfg.Directory); err == nil {
		_ = dirF.Sync()
		_ = dirF.Close()
	}
	if s.log != nil {
		s.log.f.Close()
	}
	s.log = w
	s.lastSnapshot = snapshot
	s.stats.Checkpoints++
	return nil
}

// checkpointRecord captures one record at the cut. Associations are immutable
// after registration or replay. Only the per-association decisions can change.
type checkpointRecord struct {
	seq             uint64
	off             int64
	length, segment uint32
	arrival         int64
	assocs          []Assoc
	state           []assocState
	allKept         bool
	attachedThrough int
}

type checkpointSnapshot struct {
	nextSeq, watermark, processed uint64
	records                       []checkpointRecord
	memo                          []memoEntry
}

// snapshotLocked takes a consistent cut before the caller starts capturing
// the WAL tail. The writer needs no pointers to live records or segments.
func (s *Spool) snapshotLocked() checkpointSnapshot {
	cut := checkpointSnapshot{
		nextSeq: s.nextSeq, watermark: s.wm, processed: s.processed,
		records: make([]checkpointRecord, 0, len(s.records)), memo: s.memo.entries(),
	}
	for _, r := range s.records {
		cut.records = append(cut.records, checkpointRecord{
			seq: r.seq, segment: r.seg.id, off: r.off, length: r.length, arrival: r.arrival,
			assocs: r.assocs, state: slices.Clone(r.state), allKept: r.open == 0 && r.state == nil,
			attachedThrough: r.attachedThrough,
		})
	}
	return cut
}

func (cut checkpointSnapshot) writeTo(w *logWriter) error {
	sort.Slice(cut.records, func(i, j int) bool { return cut.records[i].seq < cut.records[j].seq })
	if err := w.append(&frame{kind: frameHeader, seq: cut.nextSeq}); err != nil {
		return err
	}
	for _, r := range cut.records {
		if err := w.append(&frame{kind: frameRecord, seq: r.seq, seg: r.segment, off: r.off, length: r.length, arrival: r.arrival, assocs: r.assocs}); err != nil {
			return err
		}
	}
	for _, r := range cut.records {
		if r.seq > max(cut.watermark, cut.processed) && r.attachedThrough > 0 {
			if err := w.append(&frame{kind: frameAttached, seq: r.seq, idx: uint32(r.attachedThrough - 1)}); err != nil {
				return err
			}
		}
		if r.allKept {
			for i := range r.assocs {
				if err := w.append(&frame{kind: frameLate, seq: r.seq, idx: uint32(i), keep: true}); err != nil {
					return err
				}
			}
			continue
		}
		for i, st := range r.state {
			if st == kept || st == dropped {
				if err := w.append(&frame{kind: frameLate, seq: r.seq, idx: uint32(i), keep: st == kept}); err != nil {
					return err
				}
			}
		}
	}
	if err := w.append(&frame{kind: frameWatermark, seq: cut.watermark}); err != nil {
		return err
	}
	if cut.processed > cut.watermark {
		if err := w.append(&frame{kind: frameProcessed, seq: cut.processed}); err != nil {
			return err
		}
	}
	for _, e := range cut.memo {
		if err := w.append(&frame{kind: frameMemo, id: e.ID, keep: e.Keep, enter: e.Enter}); err != nil {
			return err
		}
	}
	return w.flush()
}

func writeSnapshot(path string, cut checkpointSnapshot) (*logWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	w := newLogWriter(f, 0)
	if err := cut.writeTo(w); err != nil {
		f.Close()
		return nil, err
	}
	// Pre-sync the snapshot body outside s.mu so installLocked only flushes
	// the small incremental tail appended while the lock was released.
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, fmt.Errorf("sync checkpoint snapshot: %w", err)
	}
	return w, nil
}
