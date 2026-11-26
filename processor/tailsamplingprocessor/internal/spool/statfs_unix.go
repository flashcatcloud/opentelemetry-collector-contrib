// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build darwin || freebsd || linux

package spool // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"

import (
	"math"
	"syscall"
)

// freeDiskSpace returns the bytes available to unprivileged users on the
// file system holding dir.
func freeDiskSpace(dir string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return calcFreeBytes(st.Bavail, st.Bsize), nil
}

func calcFreeBytes[A, B ~int32 | ~int64 | ~uint32 | ~uint64](bavail A, bsize B) int64 {
	if bavail <= 0 || bsize <= 0 {
		return 0
	}
	av := uint64(bavail)
	bs := uint64(bsize)
	if av > uint64(math.MaxInt64)/bs {
		return math.MaxInt64
	}
	return int64(av * bs)
}
