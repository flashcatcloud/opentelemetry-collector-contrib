// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package spool // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/spool"

import (
	"errors"
	"os"
)

const spoolLockSupported = false

// lockDir rejects unsupported platforms rather than running without a lock.
func lockDir(string) (*os.File, error) {
	return nil, errors.New("tail spool directory locking is not supported on this platform")
}
