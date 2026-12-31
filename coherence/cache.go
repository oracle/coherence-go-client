/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"time"
)

// NamedMap defines the APIs to cache data, mapping keys to values, supporting full
// concurrency of retrievals and high expected concurrency for updates.  Like traditional maps,
// this object cannot contain duplicate keys; each key can map to at most one value.
//
// As keys and values must be serializable in some manner. The current supported serialization method is JSON.
//
// Instances of this interface are typically acquired via a coherence.Session.
//
// Although all operations are thread-safe, retrieval operations do not entail locking, and there is no support for
// locking an entire map in a way to prevent all access.  Retrievals reflect the results of the most recently completed
// update operations holding upon their onset.
//
// The type parameters are K = type of the key and V = type of the value.
type NamedMap[K comparable, V any] interface {
	// AddLifecycleListener Adds a MapLifecycleListener that will receive events (truncated, released) that occur
	// against the NamedMap.
	AddLifecycleListener(listener MapLifecycleListener[K, V])

	// AddFilterListener adds a MapListener that will receive events (inserts, updates, deletes) that occur
	// against the NamedMap where entries satisfy the specified filters.Filter, with the key, and optionally,
	// the old-value and new-value included.
	AddFilterListener(ctx context.Context, listener MapListener[K, V], filter filters.Filter) error

	// AddFilterListenerLite adds a MapListener that will receive events (inserts, updates, deletes) that occur
	// against the NamedMap where entries satisfy the specified filters.Filter, with the key,
	// the old-value and new-value included.
	AddFilterListenerLite(ctx context.Context, listener MapListener[K, V], filter filters.Filter) error

	// AddKeyListener adds a MapListener that will receive events (inserts, updates, deletes) that occur
	// against the specified key within the NamedMap, with the key, old-value and new-value included.
	AddKeyListener(ctx context.Context, listener MapListener[K, V], key K) error

	// AddKeyListenerLite adds a MapListener that will receive events (inserts, updates, deletes) that occur
	// against the specified key within the NamedMap, with the key, and optionally, the old-value and new-value included.
	AddKeyListenerLite(ctx context.Context, listener MapListener[K, V], key K) error

	// AddListener adds a MapListener that will receive events (inserts, updates, deletes) that occur
	// against the NamedMap, with the key, old-value and new-value included.
	// This call is equivalent to calling AddFilterListener with filters.Always as the filter.
	AddListener(ctx context.Context, listener MapListener[K, V]) error

	// AddListenerLite adds a MapListener that will receive events (inserts, updates, deletes) that occur
	// against the NamedMap, with the key, and optionally, the old-value and new-value included.
	// This call is equivalent to calling AddFilterListenerLite with filters.Always as the filter.
	AddListenerLite(ctx context.Context, listener MapListener[K, V]) error

	// Clear removes all mappings from the NamedMap.
	Clear(ctx context.Context) error

	// Truncate removes all mappings from the NamedMap.
	// Note: the removal of entries caused by this truncate operation will not be observable.
	Truncate(ctx context.Context) error

	// Destroy releases and destroys this instance of NamedMap.
	// On v1, Destroy waits for proxy completion. Cancellation after dispatch
	// leaves the outcome uncertain. A Destroyed event invalidates the handle
	// even if the request later fails.
	// Warning This method is used to completely destroy the specified
	// NamedMap across the cluster. All references in the entire cluster to this
	// cache will be invalidated, the data will be cleared, and all
	// internal resources will be released.
	// Note: the removal of entries caused by this operation will not be observable.
	Destroy(ctx context.Context) error

	// Release releases the instance of NamedMap.
	// This operation does not affect the contents of the NamedMap, but only releases the client
	// resources. To access the NamedMap, you must get a new instance.
	Release()

	// ContainsKey returns true if the NamedMap contains a mapping for the specified key.
	ContainsKey(ctx context.Context, key K) (bool, error)

	// ContainsValue returns true if the NamedMap maps one or more keys to the specified value
	ContainsValue(ctx context.Context, value V) (bool, error)

	// ContainsEntry returns true if the NamedMap contains a mapping for the specified key and value.
	ContainsEntry(ctx context.Context, key K, value V) (bool, error)

	// IsEmpty returns true if the NamedMap contains no mappings.
	IsEmpty(ctx context.Context) (bool, error)

	// EntrySetFilter returns a channel from which entries satisfying the specified filter can be obtained.
	// Drain it or cancel ctx when stopping early. A terminal error invalidates
	// the partial result. Cancellation may discard an undelivered entry.
	// Each entry in the channel is of type *[StreamedEntry] which wraps an error and the result.
	// As always, the result must be accessed (and will be valid) only if the error is nil.
	EntrySetFilter(ctx context.Context, filter filters.Filter) <-chan *StreamedEntry[K, V]

	// EntrySet returns all entries in pages. Drain the channel or cancel ctx.
	// Use [PagedEntries] to stop early by breaking a range loop.
	EntrySet(ctx context.Context) <-chan *StreamedEntry[K, V]

	// Get returns the value to which the specified key is mapped. A missing key or typed null yields nil.
	Get(ctx context.Context, key K) (*V, error)

	// GetAll streams present entries for the supplied keys in unspecified order.
	// Repeated JSON keys are requested once. Duplicate POF frames are rejected.
	// Check each [StreamedEntry].Err before using the entry. A terminal error
	// can follow valid rows. Failed batches do not populate the near cache.
	GetAll(ctx context.Context, keys []K) <-chan *StreamedEntry[K, V]

	// Lookup reports presence in the same read. A mapped null returns (nil, true, nil).
	Lookup(ctx context.Context, key K) (*V, bool, error)

	// GetOrDefault will return the value mapped to the specified key,
	// or if there is no mapping, it will return the specified default.
	GetOrDefault(ctx context.Context, key K, def V) (*V, error)

	// InvokeAll invokes the specified processor against the entries matching the specified keys or filter.  If no
	// keys or filter are specified, then the function will be run against all entries.
	// Functions are invoked atomically against a specific entry as the function may mutate the entry.
	InvokeAll(ctx context.Context, keysOrFilter any, proc processors.Processor) <-chan *StreamedValue[V]

	// KeySetFilter returns a channel from which keys of the entries that satisfy the filter can be obtained.
	// Each entry in the channel is of type *[StreamedEntry] which wraps an error and the key.
	// As always, the result must be accessed (and will be valid) only of the error is nil.
	KeySetFilter(ctx context.Context, filter filters.Filter) <-chan *StreamedKey[K]

	// KeySet returns all keys in pages. Drain the channel or cancel ctx.
	// Use [PagedKeys] to stop early by breaking a range loop.
	KeySet(ctx context.Context) <-chan *StreamedKey[K]

	// Name returns the name of the NamedMap.
	Name() string

	// Put associates the specified value with the specified key returning the previously
	// mapped value. V will be nil if there was no previous value.
	Put(ctx context.Context, key K, value V) (*V, error)

	// PutAll copies all the mappings from the specified map to the NamedMap.
	// On affected v1 servers, a multi-entry POF write containing a
	// pof.BinaryKey can change keys and store nulls on Java storage even
	// when PutAll succeeds. Verify the server fix for oracle/coherence#255
	// before using that combination.
	PutAll(ctx context.Context, entries map[K]V) error

	// PutAllWithExpiry sets one expiry for all entries. Zero uses PutAll semantics.
	// See [NamedCacheClient.PutAllWithExpiry] for v1 safeguards.
	PutAllWithExpiry(ctx context.Context, entries map[K]V, ttl time.Duration) error

	// PutIfAbsent adds the specified mapping if the key is not already associated with a value in the NamedMap.
	// V will be nil if there was no previous value.
	PutIfAbsent(ctx context.Context, key K, value V) (*V, error)

	// PutIfAbsentWithExpiry sets the expiry only for an inserted value.
	// See [NamedCacheClient.PutIfAbsentWithExpiry] for supported durations and protocols.
	PutIfAbsentWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) (*V, error)

	// Remove removes the mapping for a key from the NamedMap if it is present and returns the previously
	// mapped value, if any. V will be nil if there was no previous value.
	Remove(ctx context.Context, key K) (*V, error)

	// RemoveLifecycleListener removes the lifecycle listener that was previously registered to receive events.
	RemoveLifecycleListener(listener MapLifecycleListener[K, V])

	// RemoveFilterListener removes the listener that was previously registered to receive events.
	RemoveFilterListener(ctx context.Context, listener MapListener[K, V], filter filters.Filter) error

	// RemoveKeyListener removes the listener that was previously registered to receive events.
	RemoveKeyListener(ctx context.Context, listener MapListener[K, V], key K) error

	// RemoveListener removes the listener that was previously registered to receive events.
	RemoveListener(ctx context.Context, listener MapListener[K, V]) error

	// RemoveMapping removes the entry for the specified key only if it is currently
	// mapped to the specified value. Returns true if the value was removed.
	RemoveMapping(ctx context.Context, key K, value V) (bool, error)

	// Replace replaces the entry for the specified key only if it is
	// currently mapped to some value.
	Replace(ctx context.Context, key K, value V) (*V, error)

	// ReplaceMapping replaces the entry for the specified key only if it is
	// currently mapped to the value. Returns true if the value was replaced.
	ReplaceMapping(ctx context.Context, key K, prevValue V, newValue V) (bool, error)

	// Size returns the number of mappings contained within the NamedMap.
	Size(ctx context.Context) (int, error)

	// GetSession returns the Session associated with the NamedMap.
	GetSession() *Session

	// ValuesFilter returns a view of filtered values contained in the NamedMap.
	// The returned channel will be asynchronously filled with values in the
	// NamedMap that satisfy the filter.
	ValuesFilter(ctx context.Context, filter filters.Filter) <-chan *StreamedValue[V]

	// Values returns all values in pages. Drain the channel or cancel ctx.
	// Use [PagedValues] to stop early by breaking a range loop.
	Values(ctx context.Context) <-chan *StreamedValue[V]

	getBaseClient() *baseClient[K, V]

	// IsReady returns whether this NamedMap is ready to be used.
	// An example of when this method would return false would
	// be where a partitioned cache service that owns this cache has no
	// storage-enabled members.
	// If it is not supported by the gRPC proxy, an error will be returned.
	IsReady(ctx context.Context) (bool, error)

	// GetNearCacheStats returns the [CacheStats] for a near cache for a [NamedMap] or [NamedCache].
	// If no near cache is defined, nil is returned.
	GetNearCacheStats() CacheStats

	// GetCacheName returns the cache name of the [NamedMap] or [NamedCache].
	GetCacheName() string
}

// NamedCache is syntactically identical in behaviour to a NamedMap, but additionally implements
// the PutWithExpiry operation. The type parameters are K = type of the key and V = type of the value.
type NamedCache[K comparable, V any] interface {
	NamedMap[K, V]

	// PutWithExpiry associates the specified value with the specified key. If the cache
	// previously contained a value for this key, the old value is replaced.
	// Use whole milliseconds up to 2147483647, [ExpiryNever] for no expiry,
	// or zero for the server default. Positive durations below one millisecond
	// are rounded up to one millisecond.
	// V will be nil if there was no previous value.
	PutWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) (*V, error)
}

// StreamedKey is wrapper object that wraps an error and a key. The Err object must be checked for errors
// before accessing the Key field.
type StreamedKey[K comparable] struct {
	// Err contains the error (if any) while obtaining the key.
	Err error
	// Key contains the key of the entry.
	Key K
}

// StreamedValue is wrapper object that wraps an error and a value. The Err object must be checked for errors
// before accessing the Value field.
type StreamedValue[V any] struct {
	// Err contains the error (if any) while obtaining the value.
	Err error
	// Value contains the value of the entry.
	Value V
	// indicates if the value is empty
	IsValueEmpty bool
}

// StreamedEntry is wrapper object that wraps an error and a Key and a Value .
// As always, the Err object must be checked for errors before accessing the Key or the Value fields.
type StreamedEntry[K comparable, V any] struct {
	// Err contains the error (if any) while obtaining the value.
	Err error
	// Key contains the key of the entry.
	Key K
	// Value contains the value of the entry.
	Value V
}

// Entry contains a key and its associated value.
type Entry[K comparable, V any] struct {
	Key   K
	Value V
}

type EventSubmitter interface {
	generateMapLifecycleEvent(client interface{}, eventType MapLifecycleEventType)
	generateMapEvent(client interface{}, mapEvent *pb1.MapEventMessage)
}

type QueueEventSubmitter interface {
	generateQueueLifecycleEvent(client interface{}, eventType QueueLifecycleEventType)
}
