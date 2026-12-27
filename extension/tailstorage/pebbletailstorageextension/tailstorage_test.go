// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package pebbletailstorageextension

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/extension/extensiontest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// TailStorage is duplicated for tests in this package only.
//
// TODO: Use tailsamplingprocessor TailStorage once it is public.
type TailStorage interface {
	Append(traceID pcommon.TraceID, td ptrace.Traces) error
	Take(traceID pcommon.TraceID) (ptrace.Traces, error)
	Delete(traceID pcommon.TraceID) error
}

// PartialReadTailStorage mirrors tailsamplingprocessor's optional structural interface.
type PartialReadTailStorage interface {
	TailStorage
	MayReturnPartial() bool
}

var _ PartialReadTailStorage = (*pebbleTailStorageExtension)(nil)

func TestExtensionMayReturnPartial(t *testing.T) {
	defaultExt, err := newExtension(extensiontest.NewNopSettings(extensiontest.NopType), &Config{
		Directory:   t.TempDir(),
		OnReadError: ReadErrorPolicyDropTrace,
	})
	require.NoError(t, err)
	assert.False(t, defaultExt.MayReturnPartial())

	partialExt, err := newExtension(extensiontest.NewNopSettings(extensiontest.NopType), &Config{
		Directory:   t.TempDir(),
		OnReadError: ReadErrorPolicyReturnPartial,
	})
	require.NoError(t, err)
	assert.True(t, partialExt.MayReturnPartial())
}
