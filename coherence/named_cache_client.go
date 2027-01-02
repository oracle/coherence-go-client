/*
 * Copyright (c) 2022, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"fmt"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"time"
)

var _ NamedCache[string, string] = &NamedCacheClient[string, string]{}

// NamedCacheClient is the implementation of the [NamedCache] interface.
// The type parameters are K = type of the key and V= type of the value.
type NamedCacheClient[K comparable, V any] struct {
	NamedCache[K, V]
	*baseClient[K, V]
}

func (nc *NamedCacheClient[K, V]) getBaseClient() *baseClient[K, V] { // nolint
	return nc.baseClient
}

// InvokeAll preserves an explicit delegate and rejects the legacy method
// on session handles. See the typed package function [InvokeAll].
func (nc *NamedCacheClient[K, V]) InvokeAll(ctx context.Context, selection any, proc processors.Processor) <-chan *StreamedValue[V] {
	if nc.NamedCache != nil {
		return nc.NamedCache.InvokeAll(ctx, selection, proc)
	}
	return failedStream(&StreamedValue[V]{Err: ErrUnsupportedOperation})
}

// GetCacheName returns the cache name of the [NamedCache].
func (nc *NamedCacheClient[K, V]) GetCacheName() string {
	return nc.name
}

// AddLifecycleListener Adds a [MapLifecycleListener] that will receive events (truncated or released) that occur
// against the [NamedCache].
func (nc *NamedCacheClient[K, V]) AddLifecycleListener(listener MapLifecycleListener[K, V]) {
	if nc.extend != nil || nc.getBaseClient().getProtocolVersion() > 0 {
		nc.getBaseClient().addLifecycleListener(listener)
		if nc.extend != nil {
			nc.watchLifecycle()
		}
	} else {
		registerLifecycleListener(nc.getBaseClient(), listener)
	}
}

// AddFilterListener Adds a [MapListener] that will receive events (inserts, updates, deletes) that occur
// against the map where entries satisfy the specified [filters.Filter], with the key, and optionally,
// the old-value and new-value included.
func (nc *NamedCacheClient[K, V]) AddFilterListener(ctx context.Context, listener MapListener[K, V], filter filters.Filter) error {
	return nc.baseClient.changeListener(ctx, listener, nil, filter, addFull)
}

// AddFilterListenerLite Adds a [MapListener] that will receive events (inserts, updates, deletes) that occur
// against the map where entries satisfy the specified [filters.Filter], with the key,
// the old-value and new-value included.
func (nc *NamedCacheClient[K, V]) AddFilterListenerLite(ctx context.Context, listener MapListener[K, V], filter filters.Filter) error {
	return nc.baseClient.changeListener(ctx, listener, nil, filter, addLite)
}

// AddListener Adds a [MapListener] that will receive events (inserts, updates, deletes) that occur
// against the map, with the key, old-value and new-value included.
// This call is equivalent to calling AddFilterListener with filters.Always as the filter.
func (nc *NamedCacheClient[K, V]) AddListener(ctx context.Context, listener MapListener[K, V]) error {
	return nc.baseClient.changeListener(ctx, listener, nil, nil, addFull)
}

// AddListenerLite Adds a [MapListener] that will receive events (inserts, updates, deletes) that occur
// against the map, with the key, and optionally, the old-value and new-value included.
// This call is equivalent to calling [AddFilterListenerLite] with [filters.Always] as the filter.
func (nc *NamedCacheClient[K, V]) AddListenerLite(ctx context.Context, listener MapListener[K, V]) error {
	return nc.baseClient.changeListener(ctx, listener, nil, nil, addLite)
}

// AddKeyListener Adds a [MapListener] that will receive events (inserts, updates, deletes) that occur
// against the specified key within the map, with the key, old-value and new-value included.
func (nc *NamedCacheClient[K, V]) AddKeyListener(ctx context.Context, listener MapListener[K, V], key K) error {
	return nc.baseClient.changeListener(ctx, listener, &key, nil, addFull)
}

// AddKeyListenerLite Adds a ]MapListener] that will receive events (inserts, updates, deletes) that occur
// against the specified key within the map, with the key, and optionally, the old-value and new-value included.
func (nc *NamedCacheClient[K, V]) AddKeyListenerLite(ctx context.Context, listener MapListener[K, V], key K) error {
	return nc.baseClient.changeListener(ctx, listener, &key, nil, addLite)
}

// Clear removes all mappings from this [NamedCache]. This operation is observable and will
// trigger any registered events.
func (nc *NamedCacheClient[K, V]) Clear(ctx context.Context) error {
	return executeClear[K, V](ctx, nc.baseClient)
}

// Truncate removes all mappings from this [NamedCache].
// Note: the removal of entries caused by this truncate operation will not be observable.
func (nc *NamedCacheClient[K, V]) Truncate(ctx context.Context) error {
	return executeTruncate[K, V](ctx, nc.baseClient)
}

// Destroy releases and destroys this instance of [NamedCache].
// Warning This method is used to completely destroy the specified
// [NamedCache] across the cluster. All references in the entire cluster to this
// cache will be invalidated, the data will be cleared, and all
// internal resources will be released.
// Note: the removal of entries caused by this operation will not be observable.
func (nc *NamedCacheClient[K, V]) Destroy(ctx context.Context) error {
	bc := nc.baseClient
	s := bc.session
	if nc.extend != nil {
		return nc.destroyExtend(ctx)
	}
	if s.GetProtocolVersion() > 0 {
		return bc.destroyV1(ctx)
	}

	// protect updates to maps
	s.mapMutex.Lock()
	defer s.mapMutex.Unlock()

	nameMap := convertNamedCacheClient[K, V](nc)

	if err := executeDestroy(ctx, bc, nameMap); err != nil {
		return err
	}

	// remove the cache from the session.cache map
	s.clientMutex.Lock()
	delete(s.caches, nc.Name())
	s.clientMutex.Unlock()

	return nil
}

// Release releases the instance of [NamedCache].
// This operation does not affect the contents of the [NamedCache], but only releases the client
// resources. To access the [NamedCache], you must get a new instance.
func (nc *NamedCacheClient[K, V]) Release() {
	s := nc.session
	if nc.extend != nil {
		nc.releaseExtend()
		return
	}
	nc.listeners.set.recovery.interrupt()

	// protect updates to maps
	s.mapMutex.Lock()
	defer s.mapMutex.Unlock()
	s.clientMutex.Lock()
	if s.caches[nc.name] != nc {
		s.clientMutex.Unlock()
		return
	}
	delete(s.caches, nc.name)
	last := s.maps[nc.name] == nil
	s.clientMutex.Unlock()

	nc.detachListeners(true)
	executeRelease[K, V](nc.baseClient, nc.NamedCache)
	if s.GetProtocolVersion() > 0 && last {
		s.cacheIDMap.Remove(nc.name)
	}
}

// ContainsKey returns true if this [NamedCache] contains a mapping for the specified key.
//
// The example below shows how to check if a [NamedCache] contains a mapping for the key 1.
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	if found, err = namedCache.ContainsKey(ctx, 1); err != nil {
//	   log.Fatal(err)
//	}
func (nc *NamedCacheClient[K, V]) ContainsKey(ctx context.Context, key K) (bool, error) {
	return executeContainsKey(ctx, nc.baseClient, key)
}

// ContainsValue returns true if this [NamedCache] contains a mapping for the specified value.
//
// The example below shows how to check if a [NamedCache] contains a mapping for the person.
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//	person := Person{ID: 1, Name: "Tim"}
//
//	if found, err = namedCache.ContainsValue(ctx, person); err != nil {
//	   log.Fatal(err)
//	}
func (nc *NamedCacheClient[K, V]) ContainsValue(ctx context.Context, value V) (bool, error) {
	return executeContainsValue(ctx, nc.baseClient, value)
}

// ContainsEntry returns true if this [NamedCache] contains a mapping for the specified key and value.
//
// The example below shows how to check if a [NamedCache] contains a mapping for the key 1 and person.
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//	person := Person{ID: 1, Name: "Tim"}
//
//	if found, err = namedCache.ContainsEntry(ctx, person.ID, person); err != nil {
//	   log.Fatal(err)
//	}
func (nc *NamedCacheClient[K, V]) ContainsEntry(ctx context.Context, key K, value V) (bool, error) {
	return executeContainsEntry(ctx, nc.baseClient, key, value)
}

// IsEmpty returns true if this [NamedCache] contains no mappings.
func (nc *NamedCacheClient[K, V]) IsEmpty(ctx context.Context) (bool, error) {
	return executeIsEmpty(ctx, nc.baseClient)
}

// EntrySetFilter returns a channel from which entries satisfying the specified filter can be obtained.
// Each entry in the channel is of type *StreamEntry which wraps an error and the result.
// As always, the result must be accessed (and will be valid) only if the error is nil.
//
// The example below shows how to iterate the entries in a [NamedCache] where the age > 20.
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	ch := namedCache.EntrySetFilter(ctx, filters.GreaterEqual(extractors.Extract[int]("age"), 20))
//	for result := range ch {
//	    if result.Err != nil {
//	        // process, handle the error
//	    } else {
//	        fmt.Println("Key:", result.Key, "Value:", result.Value)
//	    }
//	}
func (nc *NamedCacheClient[K, V]) EntrySetFilter(ctx context.Context, fltr filters.Filter) <-chan *StreamedEntry[K, V] {
	return executeEntrySetFilter[K, V, any](ctx, nc.baseClient, fltr, nil)
}

// EntrySet returns a channel from which all entries can be obtained.
//
// Note: the entries are paged internally to avoid excessive memory usage, but you need to be
// careful when running this operation against NamedCaches with large number of entries.
//
// The example below shows how to iterate the entries in a [NamedCache].
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	ch := namedCache.EntrySet(ctx)
//	for result := range ch {
//	    if result.Err != nil {
//	        // process, handle the error
//	    } else {
//	        fmt.Println("Key:", result.Key, "Value:", result.Value)
//	    }
//	}
func (nc *NamedCacheClient[K, V]) EntrySet(ctx context.Context) <-chan *StreamedEntry[K, V] {
	return executeEntrySet[K, V](ctx, nc.baseClient)
}

// Get returns the value to which the specified key is mapped. V will be nil
// if this [NamedCache] contains no mapping for the key.
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	person, err = namedCache.Get(1)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	if person != nil {
//	    fmt.Println("Person is", *value)
//	} else {
//	    fmt.Println("No person found")
//	}
func (nc *NamedCacheClient[K, V]) Get(ctx context.Context, key K) (*V, error) {
	return executeGet(ctx, nc.baseClient, key)
}

// GetAll returns a channel from which entries satisfying the specified filter can be obtained.
// Each entry in the channel is of type [*StreamedEntry] which wraps an error and the result.
// As always, the result must be accessed (and will be valid) only if the error is nil.
//
// The example below shows how to get all the entries for keys 1, 3 and 4.
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	ch := namedCache.GetAll(ctx, []int{1, 3, 4})
//	for result := range ch {
//	    if result.Err != nil {
//	        // process, handle the error
//	    } else {
//	        fmt.Println("Key:", result.Key, "Value:", result.Value)
//	    }
//	}
func (nc *NamedCacheClient[K, V]) GetAll(ctx context.Context, keys []K) <-chan *StreamedEntry[K, V] {
	return executeGetAll[K, V](ctx, nc.baseClient, keys)
}

// Lookup returns the mapped value and its presence, including typed nulls.
func (nc *NamedCacheClient[K, V]) Lookup(ctx context.Context, key K) (*V, bool, error) {
	return executeLookup(ctx, nc.baseClient, key)
}

// GetOrDefault will return the value mapped to the specified key,
// or if there is no mapping, it will return the specified default.
func (nc *NamedCacheClient[K, V]) GetOrDefault(ctx context.Context, key K, def V) (*V, error) {
	return executeGetOrDefault(ctx, nc.baseClient, key, def)
}

// KeySetFilter returns a channel from which keys of the entries that satisfy the filter can be obtained.
// Each entry in the channel is of type *StreamEntry which wraps an error and the key.
// As always, the result must be accessed (and will be valid) only if the error is nil.
//
// The example below shows how to iterate the keys in a [NamedCache] where the age > 20.
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session,"people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	ch := namedCache.KeySetFilter(ctx, filters.GreaterEqual(extractors.Extract[int]("age"), 20))
//	for result := range ch {
//	    if result.Err != nil {
//	        // process, handle the error
//	    } else {
//	        fmt.Println("Key:", result.Key)
//	    }
//	}
//
// Note: the entries are sorted internally on the gRPC proxy to avoid excessive memory usage, but you need to be
// careful when running this operation against NamedCaches with large number of entries.
func (nc *NamedCacheClient[K, V]) KeySetFilter(ctx context.Context, fltr filters.Filter) <-chan *StreamedKey[K] {
	return executeKeySetFilter(ctx, nc.baseClient, fltr)
}

// KeySet returns a channel from which keys of all entries can be obtained.
//
// Note: the entries are paged internally to avoid excessive memory usage, but you need to be
// careful when running this operation against [NamedCache]s with large number of entries.
//
// The example below shows how to iterate the keys in a [NamedCache].
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	ch := namedCache.KeySet(ctx)
//	for result := range ch {
//	    if result.Err != nil {
//	        // process, handle the error
//	    } else {
//	        fmt.Println("Key:", result.Key)
//	    }
//	}
func (nc *NamedCacheClient[K, V]) KeySet(ctx context.Context) <-chan *StreamedKey[K] {
	return executeKeySet[K, V](ctx, nc.baseClient)
}

// Name returns the name of the [NamedCache]].
func (nc *NamedCacheClient[K, V]) Name() string {
	return nc.name
}

// PutAll copies all the mappings from the specified map to this [NamedCache].
// This is the most efficient way to add multiple entries into a [NamedCache] as it
// is carried out in parallel and no previous values are returned.
//
//	var peopleData = map[int]Person{
//	    1: {ID: 1, Name: "Tim", Age: 21},
//	    2: {ID: 2, Name: "Andrew", Age: 44},
//	    3: {ID: 3, Name: "Helen", Age: 20},
//	    4: {ID: 4, Name: "Alexa", Age: 12},
//	}
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	if err = namedCache.PutAll(ctx, peopleData); err != nil {
//	    log.Fatal(err)
//	}
func (nc *NamedCacheClient[K, V]) PutAll(ctx context.Context, entries map[K]V) error {
	return executePutAll(ctx, nc.baseClient, entries, 0)
}

// PutAllWithExpiry sends a single batch with one expiry for every entry.
// Use whole milliseconds up to 2147483647, [ExpiryNever] for no expiry,
// or zero for ordinary PutAll. Nonzero TTLs on v1 require [WithVerifiedV1Expiry]
// or return [ErrBulkExpiryUnsupported] before writing.
func (nc *NamedCacheClient[K, V]) PutAllWithExpiry(ctx context.Context, entries map[K]V, ttl time.Duration) error {
	return executePutAll(ctx, nc.baseClient, entries, ttl)
}

// PutIfAbsent adds the specified mapping if the key is not already associated with a value in the [NamedCache]
// and returns nil, else returns the current value.
func (nc *NamedCacheClient[K, V]) PutIfAbsent(ctx context.Context, key K, value V) (*V, error) {
	return executePutIfAbsent(ctx, nc.baseClient, key, value, 0)
}

// PutIfAbsentWithExpiry returns the existing value or inserts value with the
// supplied expiry. Use whole milliseconds up to 2147483647, [ExpiryNever]
// for no expiry, or zero for ordinary PutIfAbsent. Nonzero TTLs on v1 require
// [WithVerifiedV1Expiry] or return [ErrConditionalExpiryUnsupported] before writing.
func (nc *NamedCacheClient[K, V]) PutIfAbsentWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) (*V, error) {
	return executePutIfAbsent(ctx, nc.baseClient, key, value, ttl)
}

// Put associates the specified value with the specified key returning the previously
// mapped value, if any. V will be nil if there was no previous value.
func (nc *NamedCacheClient[K, V]) Put(ctx context.Context, key K, value V) (*V, error) {
	return executePutWithExpiry(ctx, nc.baseClient, key, value, nc.baseClient.cacheOpts.DefaultExpiry)
}

// PutWithExpiry associates the specified value with the specified key. If the [NamedCache]
// previously contained a value for this key, the old value is replaced.
// Use whole milliseconds up to 2147483647, [ExpiryNever] for no expiry,
// or zero for the server default. Positive durations below one millisecond
// are rounded up to one millisecond.
// V will be nil if there was no previous value.
func (nc *NamedCacheClient[K, V]) PutWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) (*V, error) {
	return executePutWithExpiry(ctx, nc.baseClient, key, value, ttl)
}

// Remove removes the mapping for a key from this [NamedCache] if it is present and
// returns the previous value or nil if there wasn't one.
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	oldValue, err = namedCache.Remove(ctx, 1)
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	if oldValue == nil {
//	    fmt.Println("No previous person was found")
//	} else {
//	    fmt.Println("Previous person was", *oldValue)
//	}
func (nc *NamedCacheClient[K, V]) Remove(ctx context.Context, key K) (*V, error) {
	return executeRemove(ctx, nc.baseClient, key)
}

// RemoveLifecycleListener removes the lifecycle listener that was previously registered to receive events.
func (nc *NamedCacheClient[K, V]) RemoveLifecycleListener(listener MapLifecycleListener[K, V]) {
	if nc.extend != nil || nc.getBaseClient().getProtocolVersion() > 0 {
		nc.getBaseClient().removeLifecycleListener(listener)
	} else {
		unregisterLifecycleListener[K, V](nc.getBaseClient(), listener)
	}
}

// RemoveFilterListener removes the listener that was previously registered to receive events
// where entries satisfy the specified [filters.Filter].
func (nc *NamedCacheClient[K, V]) RemoveFilterListener(ctx context.Context, listener MapListener[K, V], f filters.Filter) error {
	return nc.baseClient.changeListener(ctx, listener, nil, f, removeListener)
}

// RemoveKeyListener removes the listener that was previously registered to receive events against the specified key.
func (nc *NamedCacheClient[K, V]) RemoveKeyListener(ctx context.Context, listener MapListener[K, V], key K) error {
	return nc.baseClient.changeListener(ctx, listener, &key, nil, removeListener)
}

// RemoveListener removes the listener that was previously registered to receive events.
func (nc *NamedCacheClient[K, V]) RemoveListener(ctx context.Context, listener MapListener[K, V]) error {
	return nc.baseClient.changeListener(ctx, listener, nil, nil, removeListener)
}

// RemoveMapping removes the entry for the specified key only if it is currently
// mapped to the specified value. Returns true if the entry was removed.
func (nc *NamedCacheClient[K, V]) RemoveMapping(ctx context.Context, key K, value V) (bool, error) {
	return executeRemoveMapping(ctx, nc.baseClient, key, value)
}

// Replace replaces the entry for the specified key only if it is
// currently mapped to some value.
func (nc *NamedCacheClient[K, V]) Replace(ctx context.Context, key K, value V) (*V, error) {
	return executeReplace(ctx, nc.baseClient, key, value)
}

// ReplaceMapping replaces the entry for the specified key only if it is
// currently mapped to some value. Returns true if the value was replaced.
func (nc *NamedCacheClient[K, V]) ReplaceMapping(ctx context.Context, key K, prevValue V, newValue V) (bool, error) {
	return executeReplaceMapping(ctx, nc.baseClient, key, prevValue, newValue)
}

// GetSession returns the session.
func (nc *NamedCacheClient[K, V]) GetSession() *Session {
	return nc.session
}

// Size returns the number of mappings contained within this [NamedCache].
func (nc *NamedCacheClient[K, V]) Size(ctx context.Context) (int, error) {
	return executeSize(ctx, nc.baseClient)
}

// ValuesFilter returns a view of filtered values contained in this [NamedCache].
// The returned channel will be asynchronously filled with values in the
// [NamedCache] that satisfy the filter.
//
// The example below shows how to iterate the values in a [NamedCache] where the age > 20
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	ch := namedCache.ValuesFilter(ctx, filters.GreaterEqual(extractors.Extract[int]("age"), 20))
//	for result := range ch {
//	    if result.Err != nil {
//	        // process, handle the error
//	    } else {
//	        fmt.Println("Value:", result.Value)
//	    }
//	}
func (nc *NamedCacheClient[K, V]) ValuesFilter(ctx context.Context, fltr filters.Filter) <-chan *StreamedValue[V] {
	return executeValues[K, V, any](ctx, nc.baseClient, fltr, nil)
}

// Values returns a view of all values contained in this [NamedCache].
//
// Note: the entries are paged internally to avoid excessive memory usage, but you need to be
// careful when running this operation against NamedCaches with large number of entries.
//
// The example below shows how to iterate the values in a [NamedCache].
//
//	namedCache, err := coherence.GetNamedCache[int, Person](session, "people")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	ch := namedCache.Values(ctx)
//	for result := range ch {
//	    if result.Err != nil {
//	        // process, handle the error
//	    } else {
//	        fmt.Println("Value:", result.Value)
//	    }
//	}
func (nc *NamedCacheClient[K, V]) Values(ctx context.Context) <-chan *StreamedValue[V] {
	return executeValuesNoFilter[K, V](ctx, nc.baseClient)
}

// IsReady returns whether this [NamedCache] is ready to be used.
// An example of when this method would return false would
// be where a partitioned cache service that owns this cache has no
// storage-enabled members.
// Unsupported proxies return an error. Extend requires NamedCache version 11.
func (nc *NamedCacheClient[K, V]) IsReady(ctx context.Context) (bool, error) {
	return executeIsReady[K, V](ctx, nc.baseClient)
}

// GetNearCacheStats returns the [CacheStats] for a near cache for a [NamedMap].
// If no near cache is defined, nil is returned.
func (nc *NamedCacheClient[K, V]) GetNearCacheStats() CacheStats {
	if nc.nearCache == nil {
		return nil
	}
	return nc.getBaseClient().nearCache
}

// String returns a string representation of a [NamedCacheClient].
func (nc *NamedCacheClient[K, V]) String() string {
	return fmt.Sprintf("NamedCache{name=%s, format=%s, options=%v}",
		nc.Name(), nc.format, nc.cacheOpts.NearCacheOptions)
}

// getNamedCache gets a [NamedCache] of the generic type specified or if a cache already exists with the
// same type parameters, it will return it otherwise it will create a new one.
func getNamedCache[K comparable, V any](session *Session, name string, sOpts *SessionOptions, options ...func(cache *CacheOptions)) (*NamedCacheClient[K, V], error) {
	format := sOpts.Format

	if session.IsClosed() {
		return nil, ErrClosed
	}

	// protect updates to maps
	session.mapMutex.Lock()
	defer session.mapMutex.Unlock()

	existingCache := session.getNamedCacheClient(name)
	existing, typed := existingCache.(*NamedCacheClient[K, V])
	active := existingCache != nil && existingCache.(listenerHandle).listenerActive()
	cacheOptions := &CacheOptions{}
	// Start with the live default so that an omitted option and an explicit
	// WithExpiry(0) remain distinguishable. Apply each option exactly once.
	if active && typed {
		cacheOptions.DefaultExpiry = existing.cacheOpts.DefaultExpiry
	}

	// apply any cache options
	for _, f := range options {
		f(cacheOptions)
	}

	if err := checkCacheExpiry(singlePutExpiry(cacheOptions.DefaultExpiry)); err != nil {
		return nil, err
	}
	if err := checkCacheFormat[V](format); err != nil {
		return nil, err
	}
	err := cacheOptions.configureNearCache()
	if err != nil {
		return nil, err
	}

	// check to see if we already have an entry for the cache
	if active {
		if !typed {
			// the casting failed so return an error indicating the cache exists with different type mappings
			return nil, getExistingError("NamedCache", name)
		}

		// check if there is a difference in cache options wrt near cache.
		// e.g. user has asked for a cache with near cache and previously
		// cache does not have this, or visa-versa
		if !isNearCacheEqual[K, V](existing.baseClient.nearCache, cacheOptions.NearCacheOptions) {
			return nil, getExistingNearCacheError("NamedCache", name)
		}

		if current, requested := singlePutExpiry(existing.cacheOpts.DefaultExpiry), singlePutExpiry(cacheOptions.DefaultExpiry); current != requested {
			return nil, fmt.Errorf("NamedCache %q already has default expiry %s, requested %s", name, current, requested)
		}
		session.debug("using existing NamedCache %v", existing)
		return existing, nil
	}

	newCache := &NamedCacheClient[K, V]{
		baseClient: newBaseClient[K, V](session, name, format, sOpts, cacheOptions),
	}

	if err = newCache.baseClient.ensureClientConnection(); err != nil {
		return nil, err
	}

	namedCache := convertNamedCacheClient[K, V](newCache)

	if session.GetProtocolVersion() > 0 {
		if !session.cacheRecovery.available() {
			return nil, ErrListenerUnavailable
		}
		if session.getCacheID(name) == nil || existingCache != nil {
			if _, err = session.v1StreamManagerCache.ensureCache(context.Background(), name); err != nil {
				return nil, err
			}
		}
	} else {
		// only create event manager if v0
		manager, err1 := newMapEventManager(&namedCache, newCache.baseClient)
		if err1 != nil {
			return nil, err1
		}
		newCache.baseClient.eventManager = manager
	}

	// Make the handle visible to the event receiver before subscribing.
	session.clientMutex.Lock()
	if session.GetProtocolVersion() > 0 && session.getCacheID(name) == nil {
		session.clientMutex.Unlock()
		return nil, ErrDestroyed
	}
	session.caches[name] = newCache
	session.clientMutex.Unlock()

	// Wait for the server to acknowledge the near-cache subscription.
	if newCache.baseClient.nearCache != nil {
		err = newCache.subscribeNearCache()
		if err != nil {
			session.clientMutex.Lock()
			delete(session.caches, name)
			session.clientMutex.Unlock()
			newCache.baseClient.rollbackListenerSetup()
			return nil, fmt.Errorf("unable to add listener to near cache: %w", err)
		}
	}
	if session.GetProtocolVersion() == 0 {
		m := newCache.eventManager
		newCache.listeners.set.recovery.start(session, &m.eventStream.listenerStream, m.close, newCache)
	}

	session.debug("getNamedCache: %v session: %v", namedCache, session)
	return newCache, nil
}

func convertNamedCacheClient[K comparable, V any](client *NamedCacheClient[K, V]) NamedMap[K, V] {
	return client
}

// Copy before normalizing, including for custom CacheOptions functions.
func (o *CacheOptions) configureNearCache() error {
	if o.NearCacheOptions == nil {
		return nil
	}
	options := *o.NearCacheOptions
	o.NearCacheOptions = &options
	return ensureNearCacheOptions(&options)
}

func ensureNearCacheOptions(options *NearCacheOptions) error {
	return validateNearCache(options, false)
}

func validateNearCache(options *NearCacheOptions, reader bool) error {
	if options == nil {
		return nil
	}

	// You can have the following:
	// TTL only
	// TTL + HighUnits
	// TTL + HighUnitsMemory
	// HighUnits
	// HighUnitsMemory

	switch options.InvalidationStrategy {
	case ListenNone:
		if !reader || options.TTL <= 0 {
			return fmt.Errorf("ListenNone requires an independent reader with a positive TTL")
		}
	case ListenAll, ListenAllInvalidate, ListenPresent, ListenAuto:
	default:
		return fmt.Errorf("unknown near cache invalidation strategy %d", options.InvalidationStrategy)
	}

	if options.HighUnits < 0 || options.HighUnitsMemory < 0 {
		return ErrNegativeNearCacheOptions
	}

	if options.InvalidationStrategy != ListenAll && options.HighUnits == 0 && options.HighUnitsMemory == 0 {
		return fmt.Errorf("%s requires a positive HighUnits or HighUnitsMemory budget", getInvalidationStrategyString(options.InvalidationStrategy))
	}

	if options.PruneFactor != 0 && !(options.PruneFactor >= 0.1 && options.PruneFactor <= 1) {
		return ErrInvalidPruneFactor
	}

	if options.TTL == 0 && options.HighUnits == 0 && options.HighUnitsMemory == 0 {
		return ErrInvalidNearCache
	}

	if options.TTL != 0 && options.HighUnits != 0 && options.HighUnitsMemory != 0 {
		return ErrInvalidNearCacheWithTTL
	}

	if options.TTL == 0 && options.HighUnits != 0 && options.HighUnitsMemory != 0 {
		return ErrInvalidNearCacheWithNoTTL
	}

	if options.TTL != 0 && options.TTL < time.Duration(256)*time.Millisecond {
		return ErrInvalidNearCacheTTL
	}

	// ensure the default prune factor is set if it is zero
	if options.PruneFactor == 0 {
		options.PruneFactor = defaultPruneFactor
	}

	return nil
}

// isNearCacheEqual returns true if the existing local cache has same options as the provided options
func isNearCacheEqual[K comparable, V any](existing *localCacheImpl[K, V], cacheOptions *NearCacheOptions) bool {
	if existing == nil && cacheOptions == nil {
		return true
	}

	// e.g. user has asked for a cache with near cache and previously
	// cache does not have this, or visa-versa
	if existing == nil && cacheOptions != nil || existing != nil && cacheOptions == nil {
		return false
	}

	// compare near cache options
	existingOptions := existing.options
	if existingOptions.TTL != cacheOptions.TTL {
		return false
	}
	if existingOptions.HighUnits != cacheOptions.HighUnits {
		return false
	}
	if existingOptions.HighUnitsMemory != cacheOptions.HighUnitsMemory {
		return false
	}
	if existingOptions.InvalidationStrategy != cacheOptions.InvalidationStrategy {
		return false
	}
	return existingOptions.PruneFactor == cacheOptions.PruneFactor
}
