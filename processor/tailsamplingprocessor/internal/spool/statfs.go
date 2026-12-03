// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package spool // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"

import "math"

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
