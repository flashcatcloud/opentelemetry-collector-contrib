// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package spool // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

const maxWALFrameBytes = 64 << 20

// Frame types of the registration log.
const (
	// frameHeader starts a checkpoint: version and next record sequence.
	frameHeader = 'H'
	// frameRecord registers a request: seq, segment, offset, length,
	// arrival time and its associations.
	frameRecord = 'T'
	// frameKeep and frameDrop publish a decision for every association
	// attached to the trace's pending instance. They carry the processed
	// watermark.
	frameKeep = 'K'
	frameDrop = 'D'
	// frameEvict ends a pending instance removed for capacity; its
	// associations settle as drop. Carries the processed watermark.
	frameEvict = 'V'
	// frameLate settles one association, by record and index, with an
	// inherited decision.
	frameLate = 'L'
	// frameCommit marks a record delivered or fully dropped.
	frameCommit = 'C'
	// frameWatermark attaches all unsettled associations up to seq.
	frameWatermark = 'W'
	// frameProcessed records the admission boundary for shrink recovery.
	// Unlike W, it does not attach future refeed fragments to a decision.
	frameProcessed = 'P'
	// frameAttached records the last index reached by Attach in a partial
	// record. It does not settle any association.
	frameAttached = 'A'
	// frameMemo restores a decision into the late-span caches only.
	frameMemo = 'M'
)

const walVersion = 3

var errCorrupt = errors.New("tail spool log is corrupt")

type frame struct {
	displaced *pcommon.TraceID
	legacy    bool
	enter     Position
	kind      byte
	seq       uint64
	seg       uint32
	off       int64
	length    uint32
	arrival   int64
	id        pcommon.TraceID
	idx       uint32
	assocs    []Assoc
	beyond    []Position
	keep      bool
}

func (f *frame) encode(b []byte) []byte {
	b = append(b, f.kind)
	switch f.kind {
	case frameHeader:
		b = binary.LittleEndian.AppendUint32(b, walVersion)
		b = binary.LittleEndian.AppendUint64(b, f.seq)
	case frameRecord:
		b = binary.LittleEndian.AppendUint64(b, f.seq)
		b = binary.LittleEndian.AppendUint32(b, f.seg)
		b = binary.LittleEndian.AppendUint64(b, uint64(f.off))
		b = binary.LittleEndian.AppendUint32(b, f.length)
		b = binary.LittleEndian.AppendUint64(b, uint64(f.arrival))
		b = binary.LittleEndian.AppendUint32(b, uint32(len(f.assocs)))
		for _, a := range f.assocs {
			b = append(b, a.ID[:]...)
			b = binary.LittleEndian.AppendUint32(b, a.Resource)
		}
	case frameKeep, frameDrop:
		b = binary.LittleEndian.AppendUint64(b, f.seq)
		b = append(b, f.id[:]...)
	case frameEvict:
		b = binary.LittleEndian.AppendUint64(b, f.seq)
		b = append(b, f.id[:]...)
		if len(f.beyond) > 0 {
			b = binary.LittleEndian.AppendUint32(b, uint32(len(f.beyond)))
			for _, pos := range f.beyond {
				b = binary.LittleEndian.AppendUint64(b, pos.Seq)
				b = binary.LittleEndian.AppendUint32(b, pos.Index)
			}
		}
	case frameAttached:
		b = binary.LittleEndian.AppendUint64(b, f.seq)
		b = binary.LittleEndian.AppendUint32(b, f.idx)
	case frameLate:
		b = binary.LittleEndian.AppendUint64(b, f.seq)
		b = binary.LittleEndian.AppendUint32(b, f.idx)
		b = appendBool(b, f.keep)
	case frameCommit, frameWatermark, frameProcessed:
		b = binary.LittleEndian.AppendUint64(b, f.seq)
	case frameMemo:
		b = append(b, f.id[:]...)
		b = appendBool(b, f.keep)
	}
	if f.kind == frameKeep || f.kind == frameDrop || f.kind == frameMemo {
		b = binary.LittleEndian.AppendUint64(b, f.enter.Seq)
		b = binary.LittleEndian.AppendUint32(b, f.enter.Index)
		if len(f.beyond) > 0 && f.kind != frameMemo {
			var flags byte = 2
			if f.displaced != nil {
				flags |= 1
			}
			b = append(b, flags)
			if f.displaced != nil {
				b = append(b, f.displaced[:]...)
			}
			b = binary.LittleEndian.AppendUint32(b, uint32(len(f.beyond)))
			for _, pos := range f.beyond {
				b = binary.LittleEndian.AppendUint64(b, pos.Seq)
				b = binary.LittleEndian.AppendUint32(b, pos.Index)
			}
		} else if f.displaced != nil {
			b = append(b, f.displaced[:]...)
		}
	}
	return b
}

func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}

func decodeVersion(p []byte, version uint32) (frame, error) {
	if len(p) == 0 {
		return frame{}, errCorrupt
	}
	f := frame{kind: p[0]}
	r := reader{b: p[1:]}
	switch f.kind {
	case frameHeader:
		v := r.u32()
		f.legacy = v == 2
		if v != walVersion && !f.legacy && r.ok() {
			return f, fmt.Errorf("tail spool log version %d is not supported", v)
		}
		f.seq = r.u64()
	case frameRecord:
		f.seq = r.u64()
		f.seg = r.u32()
		f.off = int64(r.u64())
		if r.ok() && f.off < 0 {
			return f, fmt.Errorf("%w: negative record offset %d", errCorrupt, f.off)
		}
		f.length = r.u32()
		f.arrival = int64(r.u64())
		n := r.u32()
		if r.ok() && int64(len(r.b)) != int64(n)*20 {
			return f, errCorrupt
		}
		f.assocs = make([]Assoc, int(n))
		for i := range f.assocs {
			f.assocs[i] = Assoc{ID: r.id(), Resource: r.u32()}
		}
	case frameKeep, frameDrop:
		f.seq = r.u64()
		f.id = r.id()
	case frameEvict:
		f.seq = r.u64()
		f.id = r.id()
		if version >= 3 && len(r.b) > 0 {
			n := r.u32()
			if r.ok() && (n == 0 || int64(len(r.b)) != int64(n)*12) {
				return f, errCorrupt
			}
			f.beyond = make([]Position, int(n))
			for i := range f.beyond {
				f.beyond[i] = Position{Seq: r.u64(), Index: r.u32()}
			}
		}
	case frameAttached:
		if version < 3 {
			return f, errCorrupt
		}
		f.seq = r.u64()
		f.idx = r.u32()
	case frameLate:
		f.seq = r.u64()
		f.idx = r.u32()
		f.keep = r.u8() == 1
	case frameCommit, frameWatermark, frameProcessed:
		if f.kind == frameProcessed && version < 3 {
			return f, errCorrupt
		}
		f.seq = r.u64()
	case frameMemo:
		f.id = r.id()
		f.keep = r.u8() == 1
	default:
		return f, fmt.Errorf("%w: unknown frame type %q", errCorrupt, f.kind)
	}
	if version >= 3 && (f.kind == frameKeep || f.kind == frameDrop || f.kind == frameMemo) {
		f.enter = Position{Seq: r.u64(), Index: r.u32()}
		if f.kind != frameMemo {
			switch len(r.b) {
			case 0:
			case 16:
				id := r.id()
				f.displaced = &id
			default:
				flags := r.u8()
				if flags&^byte(3) != 0 || flags&2 == 0 {
					return f, errCorrupt
				}
				if flags&1 != 0 {
					id := r.id()
					f.displaced = &id
				}
				n := r.u32()
				if r.ok() && (n == 0 || int64(len(r.b)) != int64(n)*12) {
					return f, errCorrupt
				}
				f.beyond = make([]Position, int(n))
				for i := range f.beyond {
					f.beyond[i] = Position{Seq: r.u64(), Index: r.u32()}
				}
			}
		}
	}
	if !r.ok() || len(r.b) != 0 {
		return f, fmt.Errorf("%w: malformed frame %q", errCorrupt, f.kind)
	}
	return f, nil
}

type reader struct {
	b   []byte
	bad bool
}

func (r *reader) ok() bool { return !r.bad }

func (r *reader) take(n int) []byte {
	if r.bad || len(r.b) < n {
		r.bad = true
		return make([]byte, n)
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *reader) u8() byte            { return r.take(1)[0] }
func (r *reader) u32() uint32         { return binary.LittleEndian.Uint32(r.take(4)) }
func (r *reader) u64() uint64         { return binary.LittleEndian.Uint64(r.take(8)) }
func (r *reader) id() pcommon.TraceID { return pcommon.TraceID(r.take(16)) }

// logWriter appends checksummed frames: length, CRC32-C of the payload,
// payload.
type logWriter struct {
	f    *os.File
	w    *bufio.Writer
	size int64
	buf  []byte
	// tail, when not nil, receives a copy of every appended frame.
	tail []byte
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func newLogWriter(f *os.File, size int64) *logWriter {
	return &logWriter{f: f, w: bufio.NewWriterSize(f, 1<<20), size: size}
}

func (l *logWriter) append(fr *frame) error {
	l.buf = fr.encode(append(l.buf[:0], make([]byte, 8)...))
	payload := l.buf[8:]
	if len(payload) > maxWALFrameBytes {
		return fmt.Errorf("tail spool WAL frame too large: %d bytes", len(payload))
	}
	binary.LittleEndian.PutUint32(l.buf[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(l.buf[4:8], crc32.Checksum(payload, castagnoli))
	if l.tail != nil {
		l.tail = append(l.tail, l.buf...)
	}
	n, err := l.w.Write(l.buf)
	l.size += int64(n)
	return err
}

// appendEncoded appends frames encoded by append and flushes them.
func (l *logWriter) appendEncoded(b []byte) error {
	n, err := l.w.Write(b)
	l.size += int64(n)
	if err != nil {
		return err
	}
	return l.w.Flush()
}

func (l *logWriter) flush() error { return l.w.Flush() }

// readLog calls fn for each complete frame and returns the offset after the
// last one. A trailing partial frame, left by a process killed between write
// calls, ends the log; a checksum mismatch is reported as corruption.
func readLog(r io.Reader, fn func(frame) error) (int64, error) {
	fileSize := int64(-1)
	switch v := r.(type) {
	case interface{ Stat() (os.FileInfo, error) }:
		if info, err := v.Stat(); err == nil {
			fileSize = info.Size()
		}
	case interface{ Len() int }:
		fileSize = int64(v.Len())
	}
	br := bufio.NewReaderSize(r, 1<<20)
	version := uint32(walVersion)
	var off int64
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return off, nil
			}
			return off, err
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		if n == 0 {
			if isAllZeroTail(hdr[4:8], br) {
				return off, nil
			}
			return off, fmt.Errorf("%w: frame of %d bytes at offset %d", errCorrupt, n, off)
		}
		if n > maxWALFrameBytes {
			return off, fmt.Errorf("%w: frame of %d bytes at offset %d", errCorrupt, n, off)
		}
		if fileSize >= 0 && int64(n) > fileSize-off-8 {
			return off, nil
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(br, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return off, nil
			}
			return off, err
		}
		if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(hdr[4:8]) {
			return off, fmt.Errorf("%w: checksum mismatch at offset %d", errCorrupt, off)
		}
		f, err := decodeVersion(payload, version)
		if err != nil {
			return off, fmt.Errorf("at offset %d: %w", off, err)
		}
		if f.kind == frameHeader && f.legacy {
			version = 2
		}
		if err := fn(f); err != nil {
			return off, err
		}
		off += 8 + int64(n)
	}
}

// isAllZeroTail reports whether prefix and all remaining bytes in r are zero,
// which occurs on ext4/XFS after sudden host power loss when blocks were
// allocated before their payload flushed.
func isAllZeroTail(prefix []byte, r io.Reader) bool {
	for _, b := range prefix {
		if b != 0 {
			return false
		}
	}
	var buf [4096]byte
	for {
		n, err := r.Read(buf[:])
		for _, b := range buf[:n] {
			if b != 0 {
				return false
			}
		}
		if errors.Is(err, io.EOF) {
			return true
		}
		if err != nil {
			return false
		}
	}
}
