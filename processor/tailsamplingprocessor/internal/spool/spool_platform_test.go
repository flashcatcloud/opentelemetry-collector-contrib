// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package spool // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.uber.org/zap"
)

func TestCalcFreeBytesSignedAndOverflow(t *testing.T) {
	// FreeBSD signed negative Bavail when root reserved blocks are used must fail-closed to 0.
	require.EqualValues(t, 0, calcFreeBytes(int64(-1), int64(4096)))
	require.EqualValues(t, 0, calcFreeBytes(int64(100), int64(-4096)))
	require.EqualValues(t, 0, calcFreeBytes(uint64(100), int32(0)))
	require.EqualValues(t, math.MaxInt64, calcFreeBytes(uint64(math.MaxUint64), uint64(4096)))
	require.EqualValues(t, 40960, calcFreeBytes(uint64(10), int64(4096)))
}

func TestOpenUnsupportedPlatform(t *testing.T) {
	if spoolLockSupported {
		t.Skip("directory locking is supported on this platform")
	}
	cfg := Config{Directory: t.TempDir()}
	_, _, err := Open(cfg, zap.NewNop(), consumertest.NewNop())
	require.ErrorContains(t, err, "not supported on this platform")
}
