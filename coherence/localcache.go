/*
 * Copyright (c) 2024, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"container/heap"
	"container/list"
	"fmt"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

var (
	_ localCache[string, string] = &localCacheImpl[string, string]{}
	_ CacheStats                 = &localCacheImpl[string, string]{}
)

const (
	KB                         = 1024
	MB                         = KB * KB
	GB                         = MB * KB
	defaultPruneFactor float32 = 0.8 // prune to 80%
)

// localCache implements a local cache of values.
type localCache[K comparable, V any] interface {
	Put(key K, value V) *V
	PutWithExpiry(key K, value V, ttl time.Duration) *V
	Get(key K) *V
	GetAll(keys []K) map[K]*V
	Remove(key K) *V
	Size() int
	Clear()
	Release()
	GetStats() CacheStats
}

// CacheStats contains various statistics for near caches.
type CacheStats interface {
	GetCacheHits() int64                    // the number of entries served from the near cache
	GetCacheMisses() int64                  // the number of entries that had to be retrieved from the cluster
	GetCacheMissesDuration() time.Duration  // the total duration of all misses
	GetHitRate() float32                    // the hit rate of the near cache
	GetCachePuts() int64                    // the number of entries put in the near cache
	GetTotalGets() int64                    // the number of gets against the near cache
	GetCachePrunes() int64                  // the number of times the near cache was pruned
	GetCachePrunesDuration() time.Duration  // the duration of all prunes
	GetCacheEntriesPruned() int64           // the actual number of cache entries that were pruned
	GetCacheExpires() int64                 // the number of times the near cache expired entries
	GetCacheExpiresDuration() time.Duration // the duration of all expires
	GetCacheEntriesExpired() int64          // the actual number of cache entries that were expired
	Size() int                              // the number of entries in the near cache
	SizeBytes() int64                       // estimated entry bytes for JSON ListenAll, framed bytes otherwise
	ResetStats()                            // reset the stats for the near cache, not including Size() or SizeBytes()
}

type localCacheImpl[K comparable, V any] struct {
	Name    string
	options *localCacheOptions
	sync.Mutex
	data                map[K]*localCacheEntry[K, V]
	fills               map[K]*nearFill[V]
	activeFills         int
	reader              *readerMember[K]
	present             *presentKeys[K]
	disabled            bool
	inline              bool
	keySerializer       Serializer[K]
	valueSerializer     Serializer[V]
	lru                 list.List
	expiries            expiryQueue[K, V]
	cacheHits           atomic.Int64
	cacheMisses         atomic.Int64
	cacheMissesNanos    atomic.Int64
	cachePuts           atomic.Int64
	cacheEntriesPruned  atomic.Int64
	cachePrunes         atomic.Int64
	cachePrunesNanos    atomic.Int64
	cacheEntriesExpired atomic.Int64
	cacheExpires        atomic.Int64
	cacheExpiresNanos   atomic.Int64
	cacheMemory         int64
}

// Values and frames are immutable after insertion. Indexes are accessed
// under the cache mutex. The LRU list orders accesses even on a clock tick
// shared by several operations, or across wall-clock adjustments.
type localCacheEntry[K comparable, V any] struct {
	key         K
	value       V
	frame       []byte
	charge      int64
	recency     *list.Element
	expiresAt   time.Time
	expiryIndex int
}

// Keep exactly one deadline per expiring resident. Removing a replacement
// or a pruned entry also removes its deadline, including for long TTLs.
type expiryQueue[K comparable, V any] []*localCacheEntry[K, V]

func (q expiryQueue[K, V]) Len() int           { return len(q) }
func (q expiryQueue[K, V]) Less(i, j int) bool { return q[i].expiresAt.Before(q[j].expiresAt) }
func (q expiryQueue[K, V]) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].expiryIndex, q[j].expiryIndex = i, j
}
func (q *expiryQueue[K, V]) Push(x any) {
	e := x.(*localCacheEntry[K, V])
	e.expiryIndex = len(*q)
	*q = append(*q, e)
}
func (q *expiryQueue[K, V]) Pop() any {
	last := len(*q) - 1
	e := (*q)[last]
	(*q)[last] = nil
	*q = (*q)[:last]
	return e
}

// Only scalar types can be retained and returned by ordinary assignment.
// In particular, even comparable structs can contain mutable pointers.
func inlineNearValue[V any]() bool {
	switch reflect.TypeFor[V]().Kind() {
	case reflect.Bool, reflect.String, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64:
		return true
	}
	return false
}

func (l *localCacheImpl[K, V]) Put(key K, value V) *V {
	return l.PutWithExpiry(key, value, l.options.TTL)
}

// Local callers supply Go values. Remote reads and events already have
// frames and go directly through putLocked without invoking an encoder.
func (l *localCacheImpl[K, V]) PutWithExpiry(key K, value V, ttl time.Duration) *V {
	var keyBytes, frame []byte
	var err error
	if l.framedCharge() {
		keyBytes, err = l.keySerializer.Serialize(key)
	}
	if err == nil && (!l.inline || l.invalidates()) {
		frame, err = l.valueSerializer.Serialize(value)
	}
	if err != nil {
		return l.Remove(key)
	}
	l.Lock()
	prev := l.putLocked(key, &value, frame, len(keyBytes), ttl)
	l.Unlock()
	return l.read(prev)
}

func (l *localCacheImpl[K, V]) putLocked(key K, value *V, frame []byte, keySize int, ttl time.Duration) *localCacheEntry[K, V] {
	var deadline time.Time
	if ttl > 0 {
		deadline = time.Now().Add(ttl)
	}
	return l.putUntilLocked(key, value, frame, keySize, deadline)
}

func (l *localCacheImpl[K, V]) putUntilLocked(key K, value *V, frame []byte, keySize int, deadline time.Time) *localCacheEntry[K, V] {
	delete(l.fills, key)
	if l.disabled {
		return nil
	}
	l.expireEntries()
	prev := l.data[key]
	if prev != nil {
		l.unlink(prev)
	}

	// Retire the old mapping even when its replacement cannot fit. Check
	// the incoming charge before allocating a copy or pruning other keys.
	if (!l.inline && len(frame) == 0) || (l.valueSerializer.Format() == "json" && string(frame) == "\x15null") || (l.framedCharge() && keySize == 0) {
		return prev
	}
	entry := &localCacheEntry[K, V]{key: key}
	entry.charge = l.entryCharge(key, value, len(frame), keySize)
	if limit := l.options.HighUnitsMemory; limit > 0 && entry.charge > limit {
		return prev
	}
	l.pruneEntries(entry.charge)
	if l.inline {
		entry.value = *value
	} else {
		entry.frame = bytes.Clone(frame)
	}
	if !deadline.IsZero() {
		entry.expiresAt = deadline
		heap.Push(&l.expiries, entry)
		l.scheduleExpiry()
	}
	if l.options.HighUnits > 0 || l.options.HighUnitsMemory > 0 {
		entry.recency = l.lru.PushBack(entry)
	}
	l.data[key] = entry
	l.cacheMemory += entry.charge
	l.registerPut()
	return prev
}

// POF and invalidating strategies charge exact wire lengths, including format
// markers. Legacy memory units estimate the inline entry, string data
// and owned frames without traversing arbitrary Go object graphs.
func (l *localCacheImpl[K, V]) entryCharge(key K, value *V, frameSize, keySize int) int64 {
	if l.framedCharge() {
		return int64(keySize) + int64(frameSize)
	}
	size := int64(unsafe.Sizeof(localCacheEntry[K, V]{}))
	if k := reflect.ValueOf(key); k.Kind() == reflect.String {
		size += int64(k.Len())
	}
	if !l.inline {
		return size + int64(frameSize)
	}
	if v := reflect.ValueOf(*value); v.Kind() == reflect.String {
		size += int64(v.Len())
	}
	return size
}

// Decode each composite hit with the session codec, outside both cache
// and listener locks. The stored frame is never handed to the caller.
func (l *localCacheImpl[K, V]) read(e *localCacheEntry[K, V]) *V {
	if e == nil {
		return nil
	}
	if l.inline {
		v := e.value
		return &v
	}
	v, err := l.valueSerializer.Deserialize(e.frame)
	if err == nil && v != nil {
		return v
	}
	// A custom decoder can fail on a subsequent call. Fall through to
	// the backing cache without evicting a newer value for the same key.
	l.Lock()
	if l.data[e.key] == e {
		l.unlink(e)
	}
	l.Unlock()
	return nil
}

func (l *localCacheImpl[K, V]) Get(key K) *V {
	l.Lock()
	e := l.getLocked(key)
	l.Unlock()
	return l.read(e)
}

func (l *localCacheImpl[K, V]) getLocked(key K) *localCacheEntry[K, V] {
	l.expireEntries()
	e := l.data[key]
	if e != nil && e.recency != nil {
		l.lru.MoveToBack(e.recency)
	}
	return e
}

func (l *localCacheImpl[K, V]) GetAll(keys []K) map[K]*V {
	results := make(map[K]*V)
	for _, key := range keys {
		if v := l.Get(key); v != nil {
			results[key] = v
		}
	}
	return results
}

func (l *localCacheImpl[K, V]) Remove(key K) *V {
	return l.read(l.evict(key))
}

func (l *localCacheImpl[K, V]) evict(key K) *localCacheEntry[K, V] {
	l.Lock()
	defer l.Unlock()
	delete(l.fills, key)
	l.unwatchIdle(key)
	l.expireEntries()
	e := l.data[key]
	if e != nil {
		if l.reader != nil {
			l.reader.stats.invalidations.Add(1)
		}
		l.unlink(e)
	}
	return e
}

func (l *localCacheImpl[K, V]) unlink(e *localCacheEntry[K, V]) {
	if e.recency != nil {
		l.lru.Remove(e.recency)
	}
	if !e.expiresAt.IsZero() {
		heap.Remove(&l.expiries, e.expiryIndex)
	}
	delete(l.data, e.key)
	l.unwatchIdle(e.key)
	l.cacheMemory -= e.charge
}

// Size returns the number of mappings contained within the cache.
func (l *localCacheImpl[K, V]) Size() int {
	l.Lock()
	defer l.Unlock()

	l.expireEntries()

	return len(l.data)
}

// SizeBytes returns estimated entry bytes for JSON ListenAll, framed bytes otherwise.
func (l *localCacheImpl[K, V]) SizeBytes() int64 {
	l.Lock()
	defer l.Unlock()

	l.expireEntries()

	return l.cacheMemory
}

// Clear removes all mappings from the cache.
func (l *localCacheImpl[K, V]) Clear() {
	l.Lock()
	defer l.Unlock()

	l.clearLocked()
}

func (l *localCacheImpl[K, V]) clearLocked() {
	if l.reader != nil {
		l.expireEntries()
		l.reader.stats.invalidations.Add(int64(len(l.data)))
	}
	clear(l.fills)
	l.data = make(map[K]*localCacheEntry[K, V], 0)
	l.expiries = nil
	if p := l.present; p != nil {
		if p.timer != nil && p.timer.Stop() {
			p.timer = nil
		}
		for key := range p.watches {
			l.unwatchIdle(key)
		}
	}
	l.lru.Init()
	l.cacheMemory = 0
}

// Release releases the cache.
func (l *localCacheImpl[K, V]) Release() {
	l.Clear()
}

func (l *localCacheImpl[K, V]) GetStats() CacheStats {
	return l
}

// Drain only due deadlines. Equality with the deadline counts as expired.
func (l *localCacheImpl[K, V]) expireEntries() {
	if len(l.expiries) == 0 {
		return
	}
	start := time.Now()
	if start.Before(l.expiries[0].expiresAt) {
		return
	}
	var expired int64
	for len(l.expiries) > 0 && !start.Before(l.expiries[0].expiresAt) {
		l.unlink(l.expiries[0])
		expired++
	}
	l.cacheEntriesExpired.Add(expired)
	l.registerExpireNanos(time.Since(start).Nanoseconds())
}

// Reserve room for the incoming entry even when the low watermark
// rounds up to the limit, or one entry alone exceeds the watermark.
func (l *localCacheImpl[K, V]) pruneEntries(incoming int64) {
	count, memory := l.options.HighUnits, l.options.HighUnitsMemory
	byCount := count > 0 && int64(len(l.data)) >= count
	byMemory := memory > 0 && l.cacheMemory > memory-incoming
	if !byCount && !byMemory {
		return
	}
	start := time.Now()
	targetCount := max(1, int64(math.Round(float64(count)*float64(l.options.PruneFactor))))
	targetBytes := max(incoming, int64(math.Round(float64(memory)*float64(l.options.PruneFactor))))
	before := len(l.data)
	for (byCount && int64(len(l.data)) >= targetCount) || (byMemory && l.cacheMemory > targetBytes-incoming) {
		l.unlink(l.lru.Front().Value.(*localCacheEntry[K, V]))
	}
	l.cacheEntriesPruned.Add(int64(before - len(l.data)))
	l.registerPruneNanos(time.Since(start).Nanoseconds())
}

func newLocalCache[K comparable, V any](name string, options ...func(localCache *localCacheOptions)) *localCacheImpl[K, V] {
	cache := &localCacheImpl[K, V]{
		Name:            name,
		data:            make(map[K]*localCacheEntry[K, V], 0),
		fills:           make(map[K]*nearFill[V]),
		inline:          inlineNearValue[V](),
		keySerializer:   JSONSerializer[K]{format: defaultFormat},
		valueSerializer: JSONSerializer[V]{format: defaultFormat},
		options: &localCacheOptions{
			TTL:             0,
			HighUnits:       0,
			HighUnitsMemory: 0,
		},
	}

	// apply any options
	for _, f := range options {
		f(cache.options)
	}

	if cache.options.PruneFactor == 0 {
		cache.options.PruneFactor = defaultPruneFactor
	}

	return cache
}

// localCacheOptions defines options for a local cache.
type localCacheOptions struct {
	TTL                  time.Duration
	HighUnits            int64
	HighUnitsMemory      int64
	InvalidationStrategy InvalidationStrategyType
	PruneFactor          float32
}

func (o *localCacheOptions) String() string {
	return fmt.Sprintf("localCacheOptions{ttl=%v, highUnits=%v, highUnitsMemory=%v, pruneFactor=%.2f, invalidation=%v}",
		o.TTL, o.HighUnits, formatMemory(o.HighUnitsMemory), o.PruneFactor, getInvalidationStrategyString(o.InvalidationStrategy))
}

// withLocalCacheExpiry returns a function to set the expiry time for a local cache.
func withLocalCacheExpiry(ttl time.Duration) func(options *localCacheOptions) {
	return func(o *localCacheOptions) {
		o.TTL = ttl
	}
}

// withInvalidationStrategy returns a function to set the invalidation strategy for a local cache.
func withInvalidationStrategy(strategy InvalidationStrategyType) func(options *localCacheOptions) {
	return func(o *localCacheOptions) {
		o.InvalidationStrategy = strategy
	}
}

// withLocalCacheHighUnits returns a function to set the high units for a local cache.
func withLocalCacheHighUnits(highUnits int64) func(options *localCacheOptions) {
	return func(o *localCacheOptions) {
		o.HighUnits = highUnits
	}
}

// withLocalCacheHighUnitsMemory returns a function to set the high units as memory for a local cache.
func withLocalCacheHighUnitsMemory(highUnitsMemory int64) func(options *localCacheOptions) {
	return func(o *localCacheOptions) {
		o.HighUnitsMemory = highUnitsMemory
	}
}

// withPruneFactor returns a function to set the prune factor for a local cache.
func withPruneFactor(pruneFactor float32) func(options *localCacheOptions) {
	return func(o *localCacheOptions) {
		o.PruneFactor = pruneFactor
	}
}

func (l *localCacheImpl[K, V]) registerHit() {
	l.cacheHits.Add(1)
}

func (l *localCacheImpl[K, V]) registerMiss() {
	l.cacheMisses.Add(1)
}

func (l *localCacheImpl[K, V]) registerPut() {
	l.cachePuts.Add(1)
}

func (l *localCacheImpl[K, V]) registerPruneNanos(nanos int64) {
	l.cachePrunes.Add(1)
	l.cachePrunesNanos.Add(nanos)
}

func (l *localCacheImpl[K, V]) registerExpireNanos(nanos int64) {
	l.cacheExpires.Add(1)
	l.cacheExpiresNanos.Add(nanos)
}

func (l *localCacheImpl[K, V]) registerMissesNanos(nanos int64) {
	l.cacheMissesNanos.Add(nanos)
}

func (l *localCacheImpl[K, V]) GetCacheHits() int64 {
	return l.cacheHits.Load()
}

func (l *localCacheImpl[K, V]) GetCacheMisses() int64 {
	return l.cacheMisses.Load()
}

func (l *localCacheImpl[K, V]) GetCacheMissesDuration() time.Duration {
	return time.Duration(l.cacheMissesNanos.Load())
}

func (l *localCacheImpl[K, V]) GetCachePuts() int64 {
	return l.cachePuts.Load()
}

func (l *localCacheImpl[K, V]) GetCacheEntriesExpired() int64 {
	return l.cacheEntriesExpired.Load()
}

func (l *localCacheImpl[K, V]) GetCacheEntriesPruned() int64 {
	return l.cacheEntriesPruned.Load()
}

func (l *localCacheImpl[K, V]) GetCachePrunes() int64 {
	return l.cachePrunes.Load()
}

func (l *localCacheImpl[K, V]) GetCachePrunesDuration() time.Duration {
	return time.Duration(l.cachePrunesNanos.Load())
}

func (l *localCacheImpl[K, V]) GetCacheExpires() int64 {
	return l.cacheExpires.Load()
}

func (l *localCacheImpl[K, V]) GetCacheExpiresDuration() time.Duration {
	return time.Duration(l.cacheExpiresNanos.Load())
}

func (l *localCacheImpl[K, V]) GetTotalGets() int64 {
	return l.GetCacheHits() + l.GetCacheMisses()
}

func (l *localCacheImpl[K, V]) GetHitRate() float32 {
	hits := l.GetCacheHits()
	total := hits + l.GetCacheMisses()
	if total == 0 {
		return 0.0
	}
	return float32(hits) / float32(total)
}

func (l *localCacheImpl[K, V]) ResetStats() {
	l.cachePrunesNanos.Store(0)
	l.cacheExpiresNanos.Store(0)
	l.cacheMissesNanos.Store(0)
	l.cachePrunes.Store(0)
	l.cacheExpires.Store(0)
	l.cacheHits.Store(0)
	l.cacheMisses.Store(0)
	l.cachePuts.Store(0)
	l.cacheEntriesExpired.Store(0)
	l.cacheEntriesPruned.Store(0)
}

func (l *localCacheImpl[K, V]) String() string {
	return fmt.Sprintf("localCache{name=%s, options=%v, stats=CacheStats{puts=%v, gets=%v, hits=%v, misses=%v, "+
		"missesDuration=%v, hitRate=%v%%, prunes=%v, prunesDuration=%v, entriesPruned=%v, expires=%v, expiresDuration=%v, entriesExpired=%v, size=%v, memoryUsed=%v}}",
		l.Name, l.options, l.GetCachePuts(), l.GetTotalGets(), l.GetCacheHits(), l.GetCacheMisses(),
		l.GetCacheMissesDuration(), l.GetHitRate()*100,
		l.GetCachePrunes(), l.GetCachePrunesDuration(), l.GetCacheEntriesPruned(),
		l.GetCacheExpires(), l.GetCacheExpiresDuration(), l.GetCacheEntriesExpired(),
		l.Size(), formatMemory(l.SizeBytes()))
}

func formatMemory(bytesValue int64) string {
	var printer = message.NewPrinter(language.English)
	if bytesValue < KB {
		return printer.Sprintf("%-1dB", bytesValue)
	}
	if bytesValue < MB {
		return printer.Sprintf("%-.1fKB", float64(bytesValue)/1024)
	}
	if bytesValue < GB {
		return printer.Sprintf("%-.1fMB", float64(bytesValue)/1024/1024)
	}
	return printer.Sprintf("%-.1fGB", float64(bytesValue)/1024/1024/1024)
}
