// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package tailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor"

import (
	"errors"
	"fmt"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/telemetry"
)

// SpoolConfig configures the on-disk spool.
type SpoolConfig struct {
	// Directory holds the segment files and the log. It must not be shared.
	Directory string `mapstructure:"directory"`
	// SegmentSize is the size in bytes after which a new segment file is
	// started. Defaults to 64 MiB.
	SegmentSize int64 `mapstructure:"segment_size"`
	// CheckpointSize is the log size in bytes that triggers a compacting
	// checkpoint. Defaults to 64 MiB.
	CheckpointSize int64 `mapstructure:"checkpoint_size"`
	// SyncOnRotate fsyncs a segment file when it is sealed.
	SyncOnRotate bool `mapstructure:"sync_on_rotate"`
	// MaxInflightRecords bounds the requests handed to the next consumer and
	// not yet committed; it bounds redelivery after a process kill.
	// Defaults to 16.
	MaxInflightRecords int `mapstructure:"max_inflight_records"`
	// MaxInflightBytes bounds the stored bytes of those requests. Defaults to
	// 64 MiB.
	MaxInflightBytes int64 `mapstructure:"max_inflight_bytes"`
	// MinFreeDisk refuses new requests with a retryable error while the
	// directory's file system has less free space in bytes. Zero disables
	// the check.
	MinFreeDisk int64 `mapstructure:"min_free_disk"`
	// MaxDiskBytes bounds total on-disk segment bytes held by the spool.
	// When exceeded, the oldest ready backlog records are dropped (with an
	// error log) to reclaim space and protect memory/disk; if no ready
	// backlog remains, new requests are rejected with ErrBackpressure.
	// Defaults to 10 GiB.
	MaxDiskBytes int64 `mapstructure:"max_disk_bytes"`
	// MinDeadlineRemaining refuses requests whose deadline is closer when
	// they are about to be written, as the client may give up before the
	// response arrives and retry. Zero only refuses expired requests.
	MinDeadlineRemaining time.Duration `mapstructure:"min_deadline_remaining"`
	// ReadRetries is how many times a stored request that failed to read
	// back is read again, with a growing delay, before its spans are
	// dropped. Zero drops them at the first failure.
	ReadRetries int `mapstructure:"read_retries"`
	// MaxDeliveryRetryDuration bounds how long a single ready record may spend
	// attempting and retrying transient downstream delivery errors before it is
	// dropped and committed so poison-pill or wedged batches cannot permanently
	// block delivery workers. Defaults to 10m.
	MaxDeliveryRetryDuration time.Duration `mapstructure:"max_delivery_retry_duration"`
}

func (cfg *SpoolConfig) withDefaults() SpoolConfig {
	out := *cfg
	if out.SegmentSize <= 0 {
		out.SegmentSize = 64 << 20
	}
	if out.CheckpointSize <= 0 {
		out.CheckpointSize = 64 << 20
	}
	if out.MaxInflightRecords <= 0 {
		out.MaxInflightRecords = 16
	}
	if out.MaxInflightBytes <= 0 {
		out.MaxInflightBytes = 64 << 20
	}
	if out.MaxDiskBytes <= 0 {
		out.MaxDiskBytes = 10 << 30
	}
	if out.MaxDeliveryRetryDuration <= 0 {
		out.MaxDeliveryRetryDuration = 10 * time.Minute
	}
	return out
}

func (cfg *Config) validateSpool() error {
	if cfg.Spool.Directory == "" {
		return errors.New("spool.directory must be set")
	}
	if cfg.NumShards > 1 {
		return errors.New("spool does not support num_shards greater than 1")
	}
	if cfg.SamplingStrategy != samplingStrategyTraceComplete {
		return fmt.Errorf("spool only supports sampling_strategy %q", samplingStrategyTraceComplete)
	}
	if cfg.TailStorageID != nil {
		return errors.New("spool cannot be combined with tail_storage")
	}
	if cfg.Spool.SegmentSize < 0 {
		return errors.New("spool.segment_size must not be negative")
	}
	if cfg.Spool.CheckpointSize < 0 {
		return errors.New("spool.checkpoint_size must not be negative")
	}
	if cfg.Spool.MaxInflightRecords < 0 {
		return errors.New("spool.max_inflight_records must not be negative")
	}
	if cfg.Spool.MaxInflightBytes < 0 {
		return errors.New("spool.max_inflight_bytes must not be negative")
	}
	if cfg.Spool.MinFreeDisk < 0 {
		return errors.New("spool.min_free_disk must not be negative")
	}
	if cfg.Spool.MaxDiskBytes < 0 {
		return errors.New("spool.max_disk_bytes must not be negative")
	}
	resolved := cfg.Spool.withDefaults()
	if resolved.MaxDiskBytes < resolved.SegmentSize {
		return fmt.Errorf("spool.max_disk_bytes (%d) must be greater than or equal to spool.segment_size (%d)",
			resolved.MaxDiskBytes, resolved.SegmentSize)
	}
	if cfg.Spool.MinDeadlineRemaining < 0 {
		return errors.New("spool.min_deadline_remaining must not be negative")
	}
	if cfg.Spool.ReadRetries < 0 {
		return errors.New("spool.read_retries must not be negative")
	}
	if cfg.Spool.MaxDeliveryRetryDuration < 0 {
		return errors.New("spool.max_delivery_retry_duration must not be negative")
	}
	if telemetry.IsRecordPolicyEnabled() || telemetry.IsUseTracestateEnabled() {
		return errors.New("spool does not support the recordpolicy and usetracestate feature gates")
	}
	if cfg.NumTraces == 0 {
		return errors.New("spool requires num_traces greater than 0")
	}
	if cfg.BlockOnOverflow {
		// A decided trace only leaves memory once its decision is cached, so
		// a disabled cache would make waiting for space block forever.
		if cfg.DecisionCache.SampledCacheSize <= 0 {
			return errors.New("spool with block_on_overflow requires decision_cache.sampled_cache_size greater than 0")
		}
		if cfg.DecisionCache.NonSampledCacheSize <= 0 {
			return errors.New("spool with block_on_overflow requires decision_cache.non_sampled_cache_size greater than 0")
		}
	}
	return nil
}
