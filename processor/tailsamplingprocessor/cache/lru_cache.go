// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cache // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/cache"

import (
	"encoding/binary"
	"sync"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/hashicorp/golang-lru/v2/simplelru"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// lruDecisionCache implements Cache as a simple LRU cache.
// It holds trace IDs that had sampling decisions made on them.
// It does not specify the type of sampling decision that was made, only that
// a decision was made for an ID. You need separate DecisionCaches for caching
// sampled and not sampled trace IDs.
type lruDecisionCache struct {
	cache *lru.Cache[uint64, DecisionMetadata]
}

var _ Cache = (*lruDecisionCache)(nil)

// NewLRUDecisionCache returns a new lruDecisionCache.
// The size parameter indicates the amount of keys the cache will hold before it
// starts evicting the least recently used key.
func NewLRUDecisionCache(size int) (Cache, error) {
	c, err := lru.New[uint64, DecisionMetadata](size)
	if err != nil {
		return nil, err
	}
	return &lruDecisionCache{cache: c}, nil
}

func (c *lruDecisionCache) Get(id pcommon.TraceID) (DecisionMetadata, bool) {
	return c.cache.Get(rightHalfTraceID(id))
}

func (c *lruDecisionCache) Put(id pcommon.TraceID, metadata DecisionMetadata) {
	_ = c.cache.Add(rightHalfTraceID(id), metadata)
}

func rightHalfTraceID(id pcommon.TraceID) uint64 {
	return binary.LittleEndian.Uint64(id[8:])
}

// A spool cache retains the full ID representing each 64-bit lookup key so
// the same decision frame can also retire the displaced WAL member.
type spoolLRU struct {
	mu        sync.Mutex
	cache     *simplelru.LRU[uint64, spoolValue]
	displaced *pcommon.TraceID
}

type spoolValue struct {
	id       pcommon.TraceID
	metadata DecisionMetadata
}

// NewSpoolLRUDecisionCache creates a cache that reports full displaced IDs.
func NewSpoolLRUDecisionCache(size int) (Cache, error) {
	c := &spoolLRU{}
	l, err := simplelru.NewLRU(size, func(_ uint64, old spoolValue) { c.displaced = &old.id })
	if err != nil {
		return nil, err
	}
	c.cache = l
	return c, nil
}

func (c *spoolLRU) Get(id pcommon.TraceID) (DecisionMetadata, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.cache.Get(rightHalfTraceID(id))
	return entry.metadata, ok
}

// SpoolKey returns the key used to reconcile the built-in cache's persisted
// members. Injected Get/Put caches retain their full-ID FIFO mirror.
func SpoolKey(c Cache) func(pcommon.TraceID) uint64 {
	if _, ok := c.(*spoolLRU); ok {
		return rightHalfTraceID
	}
	return nil
}

// HasSpoolDecision checks the online key for new fragments. A previously
// processed, still-open fragment already missed the caches at admission;
// a later decision for another full ID must not settle it during rebuild.
func HasSpoolDecision(c Cache, id pcommon.TraceID, rebuildingPending bool) bool {
	if rebuildingPending {
		if tracked, ok := c.(*spoolLRU); ok {
			tracked.mu.Lock()
			defer tracked.mu.Unlock()
			entry, found := tracked.cache.Peek(rightHalfTraceID(id))
			return found && entry.id == id
		}
	}
	_, found := c.Get(id)
	return found
}

func (c *spoolLRU) Put(id pcommon.TraceID, metadata DecisionMetadata) {
	c.PutWithEviction(id, metadata)
}

func (c *spoolLRU) PutWithEviction(id pcommon.TraceID, metadata DecisionMetadata) *pcommon.TraceID {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := rightHalfTraceID(id)
	c.displaced = nil
	if old, ok := c.cache.Peek(key); ok && old.id != id {
		c.displaced = &old.id
	}
	c.cache.Add(key, spoolValue{id, metadata})
	return c.displaced
}
