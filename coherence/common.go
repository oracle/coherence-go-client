/*
 * Copyright (c) 2022, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	envHostName           = "COHERENCE_SERVER_ADDRESS"
	envTLSCertPath        = "COHERENCE_TLS_CERTS_PATH"
	envTLSClientCert      = "COHERENCE_TLS_CLIENT_CERT"
	envTLSClientKey       = "COHERENCE_TLS_CLIENT_KEY"
	envIgnoreInvalidCerts = "COHERENCE_IGNORE_INVALID_CERTS"
	envRequestTimeout     = "COHERENCE_CLIENT_REQUEST_TIMEOUT"
	envDisconnectTimeout  = "COHERENCE_SESSION_DISCONNECT_TIMEOUT"
	envReadyTimeout       = "COHERENCE_READY_TIMEOUT"

	// envSessionDebug enables session debug messages to be displayed. Deprecated, use COHERENCE_LOG_LEVEL=DEBUG instead.
	envSessionDebug = "COHERENCE_SESSION_DEBUG"

	// envMessageDebug enables message debug messages to be displayed. Deprecated, use COHERENCE_LOG_LEVEL=ALL instead.
	envMessageDebug = "COHERENCE_MESSAGE_DEBUG"

	// envResolverDebug enables resolver debug messages to be displayed. Deprecated, use COHERENCE_LOG_LEVEL=DEBUG instead.
	envResolverDebug = "COHERENCE_RESOLVER_DEBUG"

	// envResolverDebug sets the number of retries when the resolver fails.
	envResolverRetries = "COHERENCE_RESOLVER_RETRIES"

	// envResolverDebug enables randomization of addresses returned by resolver
	envResolverRandomize = "COHERENCE_RESOLVER_RANDOMIZE"

	// the Coherence log level: 1 -> 5 (ERROR -> ALL)
	envLogLevel = "COHERENCE_LOG_LEVEL"

	// ExpiryNever requests an entry without time-based expiration.
	ExpiryNever = -time.Millisecond

	// Integer.MAX_VALUE on Java
	integerMaxValue = 2147483647

	// ListenAll refreshes resident entries on updates and evicts them on deletion.
	// This is the default for JSON and POF map and cache handles.
	ListenAll InvalidationStrategyType = 0
	// ListenAllInvalidate evicts entries on any observed change in JSON
	// or POF sessions. Set a positive HighUnits or HighUnitsMemory budget.
	ListenAllInvalidate InvalidationStrategyType = 1
	// ListenPresent invalidates only resident keys and keys being filled.
	// The first fill waits for a per-key lite subscription acknowledgement.
	ListenPresent InvalidationStrategyType = 2
	// ListenAuto currently selects ListenPresent, as in C++ Extend.
	ListenAuto InvalidationStrategyType = 3
	// ListenNone skips entry subscriptions for independent near readers.
	// Peer changes and storage expiry may be invisible until local TTL.
	// Set a positive TTL and an entry or byte budget. See [NewNearReader].
	ListenNone InvalidationStrategyType = 4
)

var (
	// ErrBulkExpiryUnsupported indicates that a nonzero PutAllWithExpiry
	// request was rejected locally before sending any entries.
	ErrBulkExpiryUnsupported = errors.New("nonzero PutAllWithExpiry requires a verified v1 proxy")

	// ErrConditionalExpiryUnsupported indicates that PutIfAbsentWithExpiry
	// cannot set a nonzero expiry reliably on this protocol.
	ErrConditionalExpiryUnsupported = errors.New("nonzero PutIfAbsentWithExpiry requires a verified v1 proxy")

	// ErrDestroyed indicates that the NamedMap or NamedCache has been destroyed and can no-longer be used.
	ErrDestroyed = errors.New("the NamedMap or NamedCache has been destroyed and is not usable")

	// ErrReleased indicates that the NamedMap or NamedCache has been released and can no-longer be used.
	ErrReleased = errors.New("the NamedMap or NamedCache has been released and is not usable")

	// ErrClosed indicates that the session has been closed.
	ErrClosed = errors.New("the session is closed and is not usable")

	// ErrShutdown indicates the gRPC channel has been shutdown.
	ErrShutdown = errors.New("gRPC channel has been shutdown")
)

// InvalidationStrategyType selects how a near cache processes change events.
type InvalidationStrategyType int

// baseClient is a struct that is used for both NamedMap and NamedCache
type baseClient[K comparable, V any] struct {
	pages             pageGeneration
	session           *Session
	name              string          // Name of the NamedMap or NamedCache
	sessionOpts       *SessionOptions // Options for the sessions
	cacheOpts         *CacheOptions   // Options for the cache or map
	extend            *extend.Handle
	extendSource      *NamedCacheClient[K, V]
	grpcSource        NamedMap[K, V]
	extendWatch       *extend.Watch              // guarded by the listener change token
	client            pb.NamedCacheServiceClient // original v0 client
	format            string
	keySerializer     Serializer[K]
	valueSerializer   Serializer[V]
	eventManager      *mapEventManager[K, V]
	destroyed         atomic.Bool
	released          atomic.Bool
	mutex             *sync.RWMutex
	nearCache         *localCacheImpl[K, V]
	nearCacheListener MapListener[K, V]
	readers           readerGroup[K]

	listeners            *listenerRegistry[K, V]
	lifecycleListenersV1 []*MapLifecycleListener[K, V]
}

// CacheOptions holds various cache options.
type CacheOptions struct {
	DefaultExpiry    time.Duration
	NearCacheOptions *NearCacheOptions
}

// NearCacheOptions defines options when creating a near cache.
type NearCacheOptions struct {
	// TTL is the maximum time to keep the entry in the near cache. When this time has been reached it will be expired.
	TTL time.Duration

	// HighUnits is the maximum number of cache entries to keep in the near cache.
	HighUnits int64

	// HighUnitsMemory limits framed key and value bytes for POF and
	// invalidating strategies and ListenNone. JSON [ListenAll] estimates entry memory.
	HighUnitsMemory int64

	// InvalidationStrategy defaults to [ListenAll] for both JSON and POF.
	InvalidationStrategy InvalidationStrategyType

	// PruneFactor indicates the percentage of the total number of units that will remain
	// after the cache manager prunes the near cache(i.e. this is the "low watermark" value)
	// this value is in the range 0.1 to 1.0 and the default is 0.8 or 80%.
	PruneFactor float32
}

func (n NearCacheOptions) String() string {
	return fmt.Sprintf("NearCacheOptions{TTL=%v, HighUnits=%v, HighUnitsMemory=%v, PruneFactor=%.2f, invalidationStrategy=%v}",
		n.TTL, n.HighUnits, n.HighUnitsMemory, n.PruneFactor, getInvalidationStrategyString(n.InvalidationStrategy))
}

// WithExpiry sets the default for [NamedCache] Put only, using PutWithExpiry
// duration rules. PutAll and PutIfAbsent keep the server default. This
// option is invalid on [NamedMap].
func WithExpiry(ttl time.Duration) func(cacheOptions *CacheOptions) {
	return func(s *CacheOptions) {
		s.DefaultExpiry = ttl
	}
}

// WithNearCache returns a function to set [NearCacheOptions].
func WithNearCache(options *NearCacheOptions) func(cacheOptions *CacheOptions) {
	return func(s *CacheOptions) {
		s.NearCacheOptions = options
	}
}

// executeClear executes the clear operation against a baseClient.
func executeClear[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) error {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		err       = bc.ensureEntryConnection(newCtx)
		nearCache = bc.nearCache
	)

	if err != nil {
		return err
	}

	defer bc.session.fenceNear(bc.name)()
	if bc.extend != nil {
		return extendError(bc.extend.Clear(newCtx))
	}
	if bc.session.GetProtocolVersion() > 0 {
		err = bc.session.v1StreamManagerCache.clearCache(newCtx, bc.name)
	} else {
		clearRequest := pb.ClearRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope}

		_, err = bc.client.Clear(newCtx, &clearRequest)
	}

	// clear the near cache
	if nearCache != nil {
		nearCache.Clear()
	}

	return err
}

// registerLifecycleListener registers a lifecycle listener against a base client.
func registerLifecycleListener[K comparable, V any](baseClient *baseClient[K, V], listener MapLifecycleListener[K, V]) {
	baseClient.mutex.Lock()
	defer baseClient.mutex.Unlock()

	baseClient.eventManager.addLifecycleListener(listener)
}

// unregisterLifecycleListener unregisters a lifecycle listener against a base client.
func unregisterLifecycleListener[K comparable, V any](baseClient *baseClient[K, V], listener MapLifecycleListener[K, V]) {
	baseClient.mutex.Lock()
	defer baseClient.mutex.Unlock()

	baseClient.eventManager.removeLifecycleListener(listener)
}

// executeAddIndex executes the add index operation against a baseClient.
func executeAddIndex[K comparable, V, T, E any](ctx context.Context, bc *baseClient[K, V], extractor extractors.ValueExtractor[T, E], sorted bool, comparator extractors.Comparator[E]) error {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		binExtractor  []byte
		binComparator []byte
		err           = bc.ensureEntryConnection(newCtx)
	)

	if err != nil {
		return err
	}

	binExtractor, err = bc.session.serializeIndexExtractor(extractor)
	if err != nil {
		return err
	}

	if comparator != nil || bc.format != "pof" {
		binComparator, err = bc.session.encodeControlAs(comparator, "comparator")
		if err != nil {
			return err
		}
	}

	if bc.extend != nil {
		return extendError(bc.extend.Index(newCtx, true, binExtractor, sorted, binComparator))
	}
	if bc.session.GetProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.addIndex(newCtx, bc.name, binExtractor, &sorted, binComparator)
	}

	addIndexRequest := pb.AddIndexRequest{
		Cache: bc.name, Scope: bc.sessionOpts.Scope, Format: bc.format, Extractor: binExtractor, Sorted: sorted, Comparator: binComparator}
	_, err = bc.client.AddIndex(newCtx, &addIndexRequest)
	return err
}

// executeRemoveIndex executes the remove index operation against a baseClient.
func executeRemoveIndex[K comparable, V, T, E any](ctx context.Context, bc *baseClient[K, V], extractor extractors.ValueExtractor[T, E]) error {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		binExtractor []byte
		err          = bc.ensureEntryConnection(newCtx)
	)

	if err != nil {
		return err
	}

	binExtractor, err = bc.session.serializeIndexExtractor(extractor)
	if err != nil {
		return err
	}

	if bc.extend != nil {
		return extendError(bc.extend.Index(newCtx, false, binExtractor, false, nil))
	}
	if bc.session.GetProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.removeIndex(newCtx, bc.name, binExtractor)
	}

	removeIndexRequest := pb.RemoveIndexRequest{
		Cache: bc.name, Scope: bc.sessionOpts.Scope, Format: bc.format, Extractor: binExtractor}

	_, err = bc.client.RemoveIndex(newCtx, &removeIndexRequest)
	return err
}

// executeTruncate executes the truncate operation against a baseClient.
func executeTruncate[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) error {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		err       = bc.ensureEntryConnection(newCtx)
		nearCache = bc.nearCache
	)
	if err != nil {
		return err
	}

	defer bc.session.fenceNear(bc.name)()
	if bc.extend != nil {
		return extendError(bc.extend.Truncate(newCtx))
	}
	if bc.session.GetProtocolVersion() > 0 {
		// Capture both local handles before dispatch. A late ACK must
		// never retire a same-name replacement.
		cache := bc.session.getNamedCacheClient(bc.name)
		namedMap := bc.session.getNamedMapClient(bc.name)
		err = bc.session.v1StreamManagerCache.truncateCache(newCtx, bc.name)
		if err != nil {
			return err
		}
		// The ACK can precede the asynchronous truncate notification.
		invalidatePages(cache, namedMap)
	} else {
		request := pb.TruncateRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope}

		_, err = bc.client.Truncate(newCtx, &request)
	}

	// clear the near cache as the lifecycle listeners are not synchronous
	if nearCache != nil {
		nearCache.Clear()
	}

	return err
}

// destroyV0 serializes the name-based RPC with release and reacquisition.
func (bc *baseClient[K, V]) destroyV0(ctx context.Context, owner NamedMap[K, V]) error {
	s := bc.session
	s.mapMutex.Lock()
	err := bc.destroyLegacyCache(ctx)
	if err == nil {
		s.removeHandle(bc.name, owner)
		bc.detachListeners(false)
		bc.destroyed.Store(true)
	}
	s.mapMutex.Unlock()
	if err == nil {
		bc.notifyReleased(owner)
	}
	return err
}

func (bc *baseClient[K, V]) destroyLegacyCache(ctx context.Context) error {
	if err := bc.ensureClientConnection(); err != nil {
		return err
	}
	ctx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	defer bc.session.fenceNear(bc.name)()
	request := pb.DestroyRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope}
	_, err := bc.client.Destroy(ctx, &request)
	return err
}

// removeHandle runs under mapMutex and checks identity again after waiting
// for it. A legacy gRPC sibling can still own the v1 cache ID.
func (s *Session) removeHandle(name string, owner any) (removed, last bool) {
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	switch owner {
	case s.caches[name]:
		delete(s.caches, name)
		return true, s.maps[name] == nil
	case s.maps[name]:
		delete(s.maps, name)
		return true, s.caches[name] == nil
	default:
		return false, false
	}
}

func (bc *baseClient[K, V]) releaseGRPC(owner NamedMap[K, V]) {
	s := bc.session
	// Unblock a pending recovery ACK before waiting for mapMutex. A stale
	// alias must never cancel the session-wide v1 attempt of its successor.
	s.clientMutex.RLock()
	if s.caches[bc.name] != owner && s.maps[bc.name] != owner {
		s.clientMutex.RUnlock()
		return
	}
	bc.listeners.set.recovery.interrupt()
	s.clientMutex.RUnlock()

	s.mapMutex.Lock()
	removed, last := s.removeHandle(bc.name, owner)
	if removed {
		bc.detachListeners(true)
		if last && s.GetProtocolVersion() > 0 {
			s.cacheIDMap.Remove(bc.name)
		}
	}
	s.mapMutex.Unlock()
	if removed {
		bc.notifyReleased(owner)
	}
}

// Run user code only after the registry and subscriptions are retired.
// A callback may immediately reacquire the name, even with new types.
func (bc *baseClient[K, V]) notifyReleased(owner NamedMap[K, V]) {
	if bc.getProtocolVersion() == 0 {
		bc.eventManager.close()
		bc.eventManager.dispatch(Released, func() MapLifecycleEvent[K, V] {
			return newMapLifecycleEvent(owner, Released)
		})
	} else {
		bc.generateMapLifecycleEvent(owner, Released)
	}
}

// executeContainsKey executes the containsKey operation against a baseClient.
func executeContainsKey[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K) (bool, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	generation := bc.nearGeneration()
	var (
		result    *wrapperspb.BoolValue
		err       = bc.ensureEntryConnection(newCtx)
		binKey    []byte
		nearCache = bc.nearCache
	)

	if err != nil {
		return false, err
	}

	// check near cache
	if generation != nil && bc.stableNearKey(key) {
		var present bool
		bc.withNearCache(generation, func() {
			nearCache.Lock()
			present = nearCache.getLocked(key) != nil
			nearCache.Unlock()
		})
		if present {
			nearCache.registerHit()
			return true, nil
		}
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return false, err
	}

	if bc.extend != nil {
		entry, err := bc.getRemote(newCtx, binKey)
		return entry.Present, err
	}
	if bc.session.GetProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.containsKey(newCtx, bc.name, binKey)
	}

	containsKeyRequest := pb.ContainsKeyRequest{Cache: bc.name, Key: binKey, Format: bc.format, Scope: bc.sessionOpts.Scope}

	result, err = bc.client.ContainsKey(newCtx, &containsKeyRequest)
	if err != nil {
		return false, err
	}

	return result.Value, nil
}

// executeContainsKey executes the containsValue operation against a baseClient.
func executeContainsValue[K comparable, V any](ctx context.Context, bc *baseClient[K, V], value V) (bool, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		result   *wrapperspb.BoolValue
		err      = bc.ensureEntryConnection(newCtx)
		binValue []byte
	)
	if err != nil {
		return false, err
	}

	binValue, err = bc.valueSerializer.Serialize(value)
	if err != nil {
		return false, err
	}

	if bc.extend != nil {
		ok, e := bc.extend.ContainsValue(newCtx, binValue)
		return ok, extendError(e)
	}
	if bc.session.GetProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.containsValue(newCtx, bc.name, binValue)
	}
	containsValueRequest := pb.ContainsValueRequest{Cache: bc.name, Value: binValue, Format: bc.format, Scope: bc.sessionOpts.Scope}

	result, err = bc.client.ContainsValue(newCtx, &containsValueRequest)
	if err != nil {
		return false, err
	}

	return result.Value, nil
}

// executeContainsEntry executes the containsEntry operation against a baseClient.
func executeContainsEntry[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, value V) (bool, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		result   *wrapperspb.BoolValue
		err      = bc.ensureEntryConnection(newCtx)
		binKey   []byte
		binValue []byte
	)
	if err != nil {
		return false, err
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return false, err
	}

	binValue, err = bc.valueSerializer.Serialize(value)
	if err != nil {
		return false, err
	}

	if bc.extend != nil {
		v, present, e := bc.extend.Lookup(newCtx, binKey)
		return present && bytes.Equal(v, binValue), extendError(e)
	}
	if bc.session.GetProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.containsEntry(newCtx, bc.name, binKey, binValue)
	}

	containsEntryRequest := pb.ContainsEntryRequest{Cache: bc.name, Key: binKey, Value: binValue, Format: bc.format, Scope: bc.sessionOpts.Scope}

	result, err = bc.client.ContainsEntry(newCtx, &containsEntryRequest)
	if err != nil {
		return false, err
	}
	return result.Value, nil
}

// executeIsEmpty executes the IsEmpty operation against a baseClient.
func executeIsEmpty[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) (bool, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		result  *wrapperspb.BoolValue
		err     = bc.ensureEntryConnection(newCtx)
		isEmpty bool
	)
	if err != nil {
		return false, err
	}

	if bc.extend != nil {
		n, e := bc.extend.Size(newCtx)
		return n == 0 && e == nil, extendError(e)
	}
	if bc.session.GetProtocolVersion() > 0 {
		isEmpty, err = bc.session.v1StreamManagerCache.isEmpty(newCtx, bc.name)
		if err != nil {
			return false, err
		}
		result = &wrapperspb.BoolValue{Value: isEmpty}
	} else {
		emptyRequest := pb.IsEmptyRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope}

		result, err = bc.client.IsEmpty(newCtx, &emptyRequest)
		if err != nil {
			return false, err
		}
	}

	return result.Value, nil
}

// executeGet executes the Get operation against a baseClient.
func executeGet[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K) (*V, error) {
	v, _, err := executeLookup(ctx, bc, key)
	return v, err
}

func executeGetOrDefault[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, def V) (*V, error) {
	v, found, err := executeLookup(ctx, bc, key)
	if err == nil && !found {
		return &def, nil
	}
	return v, err
}

func executeLookup[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K) (*V, bool, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	generation := bc.nearGeneration()
	var (
		binKey    []byte
		err       = bc.ensureEntryConnection(newCtx)
		nearCache = bc.nearCache
	)

	if err != nil {
		return nil, false, err
	}

	if err = context.Cause(newCtx); err != nil {
		return nil, false, err
	}
	if generation != nil && !bc.stableNearKey(key) {
		generation = nil
	}
	hit, fill := bc.lookupNear(generation, key)
	if hit != nil {
		nearCache.registerHit()
		return hit, true, nil
	}
	if fill != nil {
		defer bc.finishNear(newCtx, key, fill, true)
		if err = nearCache.watchFill(newCtx, key, fill); err != nil {
			return nil, false, err
		}
	}

	binKey, err = bc.keySerializer.Serialize(key)

	if err != nil {
		return nil, false, err
	}

	if fill != nil {
		defer func(start time.Time) {
			nearCache.registerMissesNanos(time.Since(start).Nanoseconds())
			nearCache.registerMiss()
		}(time.Now())
	}

	result, err := bc.getRemote(newCtx, binKey)
	if err != nil {
		return nil, false, err
	}

	if result.Present {
		v, err1 := bc.valueSerializer.Deserialize(result.Value)
		if err1 != nil {
			return nil, false, err1
		}

		if fill != nil {
			fill.value = v
			fill.frame = result.Value
			fill.keySize = len(binKey)
		}
		return v, true, nil
	}
	return nil, false, nil
}

// entryValue keeps absence independent of an encoded null on every wire.
type entryValue struct {
	Value   []byte
	Present bool
}

func (bc *baseClient[K, V]) getRemote(ctx context.Context, key []byte) (entryValue, error) {
	var result *pb.OptionalValue
	var err error
	if bc.extend != nil {
		value, present, e := bc.extend.Lookup(ctx, key)
		if cause := context.Cause(ctx); cause != nil {
			return entryValue{}, cause
		}
		return entryValue{Value: value, Present: present}, extendError(e)
	}
	if bc.getProtocolVersion() > 0 {
		var value *[]byte
		value, err = bc.session.v1StreamManagerCache.get(ctx, bc.name, key)
		result = ensureOptionalValue(value)
	} else {
		result, err = bc.client.Get(ctx, &pb.GetRequest{Key: key, Cache: bc.name, Format: bc.format, Scope: bc.sessionOpts.Scope})
	}
	if cause := context.Cause(ctx); cause != nil {
		return entryValue{}, cause
	}
	if err != nil {
		return entryValue{}, err
	}
	if result == nil || result.Present && len(result.Value) == 0 {
		return entryValue{}, errors.New("missing value in Get response")
	}
	return entryValue{Value: result.Value, Present: result.Present}, nil
}

// A serializer can reject a key or control object before a streaming RPC
// starts. Queue its sole error so the caller can receive it after we return.
func failedStream[T any](failure T) <-chan T {
	ch := make(chan T, 1)
	ch <- failure
	close(ch)
	return ch
}

// executeGetAll streams hits first. Stage only admitted misses and publish
// them to the near cache after a clean EOF (v0) or matching Complete (v1).
func executeGetAll[K comparable, V any](ctx context.Context, bc *baseClient[K, V], keys []K) <-chan *StreamedEntry[K, V] {
	return getAllRows(ctx, bc, keys, makeStreamedEntry[K, V])
}

func getAllRows[K comparable, V, T any](ctx context.Context, bc *baseClient[K, V], keys []K, row func(*K, *V, error) *StreamedEntry[K, T]) <-chan *StreamedEntry[K, T] {
	ctx, cancel := bc.session.ensureContext(ctx)
	generation := bc.nearGeneration()
	if err := bc.ensureEntryConnection(ctx); err != nil {
		if cancel != nil {
			cancel()
		}
		return failedStream(&StreamedEntry[K, T]{Err: err})
	}
	batch, binKeys, err := bc.prepareNearBatch(generation, keys)
	if err != nil {
		batch.finish(ctx, bc, false)
		if cancel != nil {
			cancel()
		}
		return failedStream(&StreamedEntry[K, T]{Err: err})
	}
	out := make(chan *StreamedEntry[K, T], 1)
	go func() {
		defer close(out)
		if cancel != nil {
			defer cancel()
		}
		send := func(row *StreamedEntry[K, T]) error {
			select {
			case out <- row:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
		for k, v := range batch.hits {
			if err := send(row(&k, v, nil)); err != nil {
				batch.finish(ctx, bc, false)
				sendEntryError(ctx, out, err)
				return
			}
		}
		if len(binKeys) == 0 {
			return
		}
		err := bc.fetchNearBatch(ctx, binKeys, batch, func(key *K, value *V) error {
			return send(row(key, value, nil))
		})
		batch.finish(ctx, bc, err == nil)
		if err != nil {
			sendEntryError(ctx, out, err)
		}
	}()
	return out
}

func (bc *baseClient[K, V]) fetchNearBatch(ctx context.Context, binKeys [][]byte, batch nearBatch[K, V], send func(*K, *V) error) error {
	if bc.nearCache != nil && bc.nearCache.present != nil {
		for key, fill := range batch.fills {
			if err := bc.nearCache.watchFill(ctx, key, fill); err != nil {
				return err
			}
		}
	}
	rows := newBulkRows(bc.keySerializer, binKeys)
	return bc.streamGetAll(ctx, binKeys, func(k, v []byte) error {
		key, err := rows.decode(k)
		if err != nil {
			return err
		}
		if len(v) == 0 {
			return errors.New("missing GetAll value")
		}
		value, err := bc.valueSerializer.Deserialize(v)
		if err != nil {
			return err
		}
		if batch.pending != nil {
			if err = batch.stage(*key, value, v, len(k)); err != nil {
				return err
			}
		}
		return send(key, value)
	})
}

// Retire only this request on cancellation or decode failure. In particular,
// a stopped consumer must not block the session's listener stream.
func (bc *baseClient[K, V]) streamGetAll(ctx context.Context, keys [][]byte, emit func([]byte, []byte) error) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if bc.extend != nil {
		return extendError(bc.extend.GetAll(ctx, keys, emit))
	}
	if bc.getProtocolVersion() > 0 {
		manager := bc.session.v1StreamManagerCache
		req, err := manager.newGetAllRequest(bc.name, keys)
		if err != nil {
			return err
		}
		return manager.streamEntries(ctx, req, pb1.NamedCacheRequestType_GetAll, emit)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := bc.client.GetAll(ctx, &pb.GetAllRequest{Cache: bc.name, Key: keys, Format: bc.format, Scope: bc.sessionOpts.Scope})
	if err != nil {
		return err
	}
	return receiveEntries(ctx, stream.Recv, emit)
}

func receiveEntries(ctx context.Context, recv func() (*pb.Entry, error), emit func([]byte, []byte) error) error {
	for {
		row, err := recv()
		if err == io.EOF {
			return context.Cause(ctx)
		}
		if err != nil {
			return err
		}
		if err = emit(row.Key, row.Value); err != nil {
			return err
		}
	}
}

func makeStreamedEntry[K comparable, V any](key *K, value *V, err error) *StreamedEntry[K, V] {
	streamedEntry := StreamedEntry[K, V]{Err: err}
	if key != nil {
		streamedEntry.Key = *key
	}
	if value != nil {
		streamedEntry.Value = *value
	}
	return &streamedEntry
}

func executeAggregate[K comparable, V, R any](ctx context.Context, bc *baseClient[K, V], keys []K, filter filters.Filter, aggr aggregators.Aggregator[R]) (*R, error) {
	if controls.Missing(aggr) {
		return nil, fmt.Errorf("aggregation requires an aggregator")
	}
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	scoped, _ := filter.(*viewPredicate)
	if err := aggregators.ValidateRecorder(aggr, keys != nil || (scoped != nil && scoped.selectedKeys != nil)); err != nil {
		return nil, err
	}
	var (
		err           error
		binKeys       = make([][]byte, 0)
		binFilter     = make([]byte, 0)
		binAggregator []byte
		result        *wrapperspb.BytesValue

		zeroValue *R
		keysLen   = len(keys)
	)
	binAggregator, err = bc.session.serializeControl(aggr)
	if err != nil {
		return zeroValue, err
	}

	if keys != nil && keysLen > 0 {
		if binKeys, err = serializeKeys(bc.keySerializer, keys); err != nil {
			return zeroValue, err
		}
	} else if filter != nil {
		// Only AggregateViewKeys owns a prevalidated query restriction and
		// its selected-key plan. Public aggregate filters are entry predicates.
		if scoped != nil && scoped.selectedKeys != nil {
			binFilter = append([]byte(nil), scoped.frame...)
		} else {
			binFilter, err = bc.session.serializeControl(filter)
		}
		if err != nil {
			return zeroValue, err
		}
	}
	// else keys and filter are empty

	// nil means unrestricted. An explicit empty selection allows no rows,
	// even when represented on the wire by a Never filter.
	var allowed encodedKeySet
	if keys != nil {
		allowed = make(encodedKeySet, len(binKeys))
		for _, key := range binKeys {
			allowed[string(key[1:])] = struct{}{}
		}
	} else if scoped, ok := filter.(*viewPredicate); ok && scoped != nil {
		allowed = scoped.selectedKeys
	}
	// Own the exact request and its result contract before readiness can wait.
	binAggregator = append([]byte(nil), binAggregator...)
	prepared, err := aggregators.PrepareResult(aggr, bc.format, binAggregator, allowed)
	if err != nil {
		return nil, err
	}
	if err = bc.ensureEntryConnection(newCtx); err != nil {
		return nil, err
	}

	if bc.extend != nil {
		if keys == nil && len(binFilter) == 0 {
			binFilter, err = bc.session.serializeControl(filters.Always())
			if err != nil {
				return nil, err
			}
		}
		frame, e := bc.extend.Aggregate(newCtx, binKeys, binFilter, binAggregator)
		if e != nil {
			return nil, extendError(e)
		}
		return prepared.DecodePOF(bc.session.pofCodec, frame)
	}
	if bc.session.GetProtocolVersion() > 0 {
		res, err1 := bc.session.v1StreamManagerCache.aggregate(newCtx, bc.name, binAggregator, ensureKeysOrFilterGrpcV1(binKeys, binFilter))
		if err1 != nil {
			return zeroValue, err1
		}

		result = ensureBytesValue(res)
	} else {
		request := pb.AggregateRequest{Keys: binKeys, Cache: bc.name,
			Format: bc.format, Scope: bc.sessionOpts.Scope, Aggregator: binAggregator,
			Filter: binFilter}

		result, err = bc.client.Aggregate(newCtx, &request)
		if err != nil {
			return zeroValue, err
		}
	}

	if result == nil {
		return nil, fmt.Errorf("missing aggregate result")
	}
	if bc.format == "pof" {
		return prepared.DecodePOF(bc.session.pofCodec, result.Value)
	}
	if bc.session.GetProtocolVersion() > 0 && len(result.Value) == 0 {
		return prepared.DecodeJSONNull()
	}
	return prepared.DecodeJSON(result.Value)
}

func ensureKeysOrFilterGrpcV1(binKeys [][]byte, binFilter []byte) *pb1.KeysOrFilter {
	keysOrFilter := &pb1.KeysOrFilter{}
	if len(binKeys) != 0 {
		keysOrFilterKeys := &pb1.KeysOrFilter_Keys{Keys: &pb1.CollectionOfBytesValues{Values: binKeys}}
		keysOrFilter.KeyOrFilter = keysOrFilterKeys
	} else {
		keysOrFilterFilter := &pb1.KeysOrFilter_Filter{Filter: binFilter}
		keysOrFilter.KeyOrFilter = keysOrFilterFilter
	}

	return keysOrFilter
}

func ensureKeyOrFilterGrpcV1(binKey []byte, binFilter []byte) *pb1.KeyOrFilter {
	keyOrFilter := &pb1.KeyOrFilter{}
	if len(binKey) != 0 {
		keyOrFilterKey := &pb1.KeyOrFilter_Key{Key: binKey}
		keyOrFilter.KeyOrFilter = keyOrFilterKey
	} else {
		keyOrFilterFilter := &pb1.KeyOrFilter_Filter{Filter: binFilter}
		keyOrFilter.KeyOrFilter = keyOrFilterFilter
	}

	return keyOrFilter
}

// executeInvoke executes the Invoke operation against a baseClient.
func executeInvoke[K comparable, V any, R any](ctx context.Context, bc *baseClient[K, V], key K, proc processors.Processor) (*R, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		err          = bc.ensureEntryConnection(newCtx)
		binKey       []byte
		binProcessor preparedProcessor
		zeroValue    *R
	)
	if err != nil {
		return zeroValue, err
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return zeroValue, err
	}

	binProcessor, err = bc.session.serializeProcessor(proc)
	if err != nil {
		return zeroValue, err
	}

	return invokePrepared[K, V, R](newCtx, bc, binKey, binProcessor)
}

// Prepared batches validate and freeze all keys and processors before the
// first write. Dispatch exactly the validated frames, with the same fences
// and result handling as an ordinary single-key invocation.
func invokePrepared[K comparable, V, R any](newCtx context.Context, bc *baseClient[K, V], binKey []byte, binProcessor preparedProcessor) (*R, error) {
	decode := invocationDecoder[R](bc.session, binProcessor)
	defer bc.session.fenceNear(bc.name, binKey)()
	if bc.extend != nil {
		frame, e := bc.extend.Invoke(newCtx, binKey, binProcessor.frame)
		if e != nil {
			return nil, extendError(e)
		}
		return decode(frame)
	}
	if bc.session.GetProtocolVersion() > 0 {
		value, present, err := bc.session.v1StreamManagerCache.invokeOne(newCtx, bc.name, binKey, binProcessor.frame)
		if err != nil || !present {
			return nil, err
		}
		return decode(value)
	}

	// gRPC v0
	request := pb.InvokeRequest{Key: binKey, Cache: bc.name,
		Format: bc.format, Scope: bc.sessionOpts.Scope, Processor: binProcessor.frame}

	result, err := bc.client.Invoke(newCtx, &request)
	if err != nil {
		return nil, err
	}

	return decode(result.Value)
}

// ErrMissingInvokeFilter prevents a filtered invocation from accidentally
// reaching the entire cache. Use InvokeAll or filters.Always() for all keys.
var ErrMissingInvokeFilter = errors.New("filtered invocation requires a non-nil filter")

// executeInvokeAll executes the InvokeAll operation with filter or keys, against a baseClient.
func executeInvokeAllFilterOrKeys[K comparable, V any, R any](ctx context.Context, bc *baseClient[K, V], fltr filters.Filter, keys []K, proc processors.Processor) <-chan *StreamedEntry[K, R] {
	return invokeAllStream(ctx, bc, fltr, keys, proc, makeStreamedEntry[K, R])
}

func invokeAllStream[K comparable, V, R, T any](ctx context.Context, bc *baseClient[K, V], fltr filters.Filter, keys []K, proc processors.Processor, row func(*K, *R, error) *StreamedEntry[K, T]) <-chan *StreamedEntry[K, T] {
	// Empty key selections already completed locally. A missing filter
	// here would remove the last restriction on a potentially mutating call.
	if err := context.Cause(ctx); err != nil {
		return failedStream(&StreamedEntry[K, T]{Err: err})
	}
	if len(keys) == 0 && controls.Missing(fltr) {
		return failedStream(&StreamedEntry[K, T]{Err: ErrMissingInvokeFilter})
	}
	ctx, cancel := bc.session.ensureContext(ctx)
	fail := func(err error) <-chan *StreamedEntry[K, T] {
		if cancel != nil {
			cancel()
		}
		return failedStream(&StreamedEntry[K, T]{Err: err})
	}
	var (
		err          = bc.ensureEntryConnection(ctx)
		binFilter    = make([]byte, 0)
		binProcessor preparedProcessor
		binKeys      = make([][]byte, 0)
	)

	if err != nil {
		return fail(err)
	}

	if binProcessor, err = bc.session.serializeProcessor(proc); err != nil {
		return fail(err)
	}

	if fltr != nil {
		if binFilter, err = bc.session.serializeControl(fltr); err != nil {
			return fail(err)
		}
	}
	if len(keys) > 0 {
		// serialize the array of keys
		if binKeys, err = serializeKeys[K](bc.keySerializer, keys); err != nil {
			return fail(err)
		}
	}

	out := make(chan *StreamedEntry[K, T], 1)
	targets := bc.session.nearTargets(bc.name)
	finish := targets.fence(binKeys...)
	go func() {
		defer close(out)
		if cancel != nil {
			defer cancel()
		}
		err := invokeRows(ctx, bc, targets, binProcessor, binKeys, binFilter, func(key *K, value *R) error {
			select {
			case out <- row(key, value, nil):
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		})
		// Retire all affected fills before the caller observes the terminal
		// error or channel close, even if the server sent no results.
		finish()
		if err != nil {
			sendEntryError(ctx, out, err)
		}
	}()
	return out
}

// Both ordinary streams and writable views must validate identities and
// invalidate near entries even when a later result or the terminal fails.
func invokeRows[K comparable, V, R any](ctx context.Context, bc *baseClient[K, V], targets nearTargets, binProcessor preparedProcessor, binKeys [][]byte, binFilter []byte, emit func(*K, *R) error) error {
	decode := invocationDecoder[R](bc.session, binProcessor)
	rows := newBulkRows(bc.keySerializer, binKeys)
	return bc.streamInvokeAll(ctx, binProcessor.frame, binKeys, binFilter, func(k, v []byte) error {
		key, err := rows.decode(k)
		if err != nil {
			return err
		}
		// A validated row is observable before the terminal response.
		targets.evict(k)
		value, err := decode(v)
		if err != nil {
			return err
		}
		return emit(key, value)
	})
}

func (bc *baseClient[K, V]) streamInvokeAll(ctx context.Context, agent []byte, keys [][]byte, filter []byte, emit func([]byte, []byte) error) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if !bc.listenerActive() {
		return ErrReleased
	}
	if bc.extend != nil {
		return extendError(bc.extend.InvokeAll(ctx, keys, filter, agent, emit))
	}
	if bc.getProtocolVersion() > 0 {
		manager := bc.session.v1StreamManagerCache
		req, err := manager.newInvokeRequest(bc.name, agent, ensureKeysOrFilterGrpcV1(keys, filter))
		if err != nil {
			return err
		}
		return manager.streamEntries(ctx, req, pb1.NamedCacheRequestType_Invoke, emit)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	attempt := &legacyAttempt{}
	stream, err := bc.client.InvokeAll(context.WithValue(ctx, legacyStats{}, attempt), &pb.InvokeAllRequest{
		Cache: bc.name, Filter: filter, Keys: keys, Processor: agent, Format: bc.format, Scope: bc.sessionOpts.Scope,
	})
	if err == nil {
		err = receiveEntries(ctx, stream.Recv, emit)
	}
	return attempt.finish(ctx, err)
}

// Both v0 requests carry a single signed millisecond value. Never
// truncate a positive duration to zero (the cache configuration default).
func checkCacheExpiry(ttl time.Duration) error {
	if ttl < ExpiryNever || ttl%time.Millisecond != 0 || ttl.Milliseconds() > integerMaxValue {
		return fmt.Errorf("expiry must be ExpiryNever or whole milliseconds from 0 to %d", integerMaxValue)
	}
	return nil
}

// Honor the documented minimum TTL for a single Put without converting
// a sub-millisecond request into the server default.
func singlePutExpiry(ttl time.Duration) time.Duration {
	if ttl > 0 && ttl < time.Millisecond {
		return time.Millisecond
	}
	return ttl
}

func (s *Session) checkWriteExpiry(kind pb1.NamedCacheRequestType, ttl time.Duration) error {
	if ttl != 0 && s.GetTransport() != TransportExtend {
		if s.sessOpts.guardedCache && s.GetProtocolVersion() == 0 {
			return ErrUnsupportedOperation
		}
		info, err := s.GetCacheServiceInfo()
		if err != nil {
			return err
		}
		if err := info.checkExpiry(kind); err != nil {
			return err
		}
	}
	return checkCacheExpiry(ttl)
}

// executePutAll executes the PutAll operation against a baseClient.
func executePutAll[K comparable, V any](ctx context.Context, bc *baseClient[K, V], entries map[K]V, ttl time.Duration) error {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		err      = bc.ensureEntryConnection(newCtx)
		binKey   []byte
		binValue []byte
	)
	if err != nil {
		return err
	}

	if err := bc.session.checkWriteExpiry(pb1.NamedCacheRequestType_PutAll, ttl); err != nil {
		return err
	}

	// Capture each original pair before an application encoder can change
	// the caller's map. Freeze all key identities before encoding values.
	pairs := make([]Entry[K, V], 0, len(entries))
	for k, v := range entries {
		pairs = append(pairs, Entry[K, V]{Key: k, Value: v})
	}
	e := make([]*pb.Entry, len(pairs))
	seen := make(encodedKeySet, len(entries))
	for i, pair := range pairs {
		binKey, err = bc.keySerializer.Serialize(pair.Key)
		if err != nil {
			return err
		}

		if err = seen.add(binKey, bc.format); err != nil {
			return err
		}

		e[i] = &pb.Entry{Key: binKey}
	}
	for i, pair := range pairs {
		binValue, err = bc.valueSerializer.Serialize(pair.Value)
		if err != nil {
			return err
		}
		e[i].Value = binValue
	}

	if targets := bc.session.nearTargets(bc.name); len(e) != 0 && targets != (nearTargets{}) {
		keys := make([][]byte, len(e))
		for i, entry := range e {
			keys[i] = entry.Key
		}
		defer targets.fence(keys...)()
	}
	if err = bc.putAllEncoded(newCtx, e, ttl); err != nil {
		return err
	}

	return nil
}

// putAllEncoded sends already validated, fenced entries in one request.
func (bc *baseClient[K, V]) putAllEncoded(ctx context.Context, e []*pb.Entry, ttl time.Duration) error {
	if bc.extend != nil {
		rows := make([]extend.Pair, len(e))
		for i, row := range e {
			rows[i] = extend.Pair{Key: row.Key, Value: row.Value}
		}
		return extendError(bc.extend.PutAll(ctx, rows, ttl.Milliseconds()))
	}
	if bc.session.GetProtocolVersion() > 0 {
		entries := make([]*pb1.BinaryKeyAndValue, len(e))
		for i, row := range e {
			entries[i] = &pb1.BinaryKeyAndValue{Key: row.Key, Value: row.Value}
		}
		if ttl != 0 && bc.session.sessOpts.guardedCache {
			ms := ttl.Milliseconds()
			_, err := bc.executeGuarded(ctx, OperationBulkExpiry, &pb1.PutAllRequest{Entries: entries, Ttl: &ms}, false, true)
			return err
		}
		return bc.session.v1StreamManagerCache.putAll(ctx, bc.name, entries, ttl)
	}
	_, err := bc.client.PutAll(ctx, &pb.PutAllRequest{Entry: e, Ttl: ttl.Milliseconds(), Cache: bc.name, Format: bc.format, Scope: bc.sessionOpts.Scope})
	return err
}

// executePutIfAbsent executes the PutIfAbsent operation against a baseClient.
func executePutIfAbsent[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, value V, ttl time.Duration) (*V, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		err         = bc.ensureEntryConnection(newCtx)
		bytesResult *[]byte
		result      *wrapperspb.BytesValue
		binKey      []byte
		binValue    []byte
		zeroValue   *V
	)

	if err != nil {
		return zeroValue, err
	}

	if err := bc.session.checkWriteExpiry(pb1.NamedCacheRequestType_PutIfAbsent, ttl); err != nil {
		return nil, err
	}
	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return zeroValue, err
	}

	binValue, err = bc.valueSerializer.Serialize(value)
	if err != nil {
		return zeroValue, err
	}

	defer bc.session.fenceNear(bc.name, binKey)()
	if bc.extend != nil {
		frame, e := bc.extend.PutIfAbsent(newCtx, binKey, binValue, ttl.Milliseconds())
		if e != nil {
			return nil, extendError(e)
		}
		return bc.valueSerializer.Deserialize(frame)
	}
	if bc.session.GetProtocolVersion() > 0 {
		if ttl != 0 && bc.session.sessOpts.guardedCache {
			ms := ttl.Milliseconds()
			prior, e := bc.executeGuarded(newCtx, OperationConditionalExpiry, &pb1.PutRequest{Key: binKey, Value: binValue, Ttl: &ms}, true, true)
			if e != nil {
				return nil, e
			}
			return bc.valueSerializer.Deserialize(prior)
		}
		bytesResult, err = bc.session.v1StreamManagerCache.putIfAbsent(newCtx, bc.name, binKey, binValue, ttl)
		if err != nil {
			return zeroValue, err
		}
		result = ensureBytesValue(bytesResult)
	} else {
		putIfAbsentRequest := pb.PutIfAbsentRequest{Key: binKey, Ttl: ttl.Milliseconds(), Value: binValue, Cache: bc.name, Format: bc.format,
			Scope: bc.sessionOpts.Scope}

		result, err = bc.client.PutIfAbsent(newCtx, &putIfAbsentRequest)
		if err != nil {
			return zeroValue, err
		}
	}

	return bc.valueSerializer.Deserialize(result.Value)
}

// executePutWithExpiry executes the PutWithExpiry operation against a baseClient.
func executePutWithExpiry[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, value V, ttl time.Duration) (*V, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		binKey    []byte
		binValue  []byte
		err       = bc.ensureEntryConnection(newCtx)
		zeroValue *V
	)

	ttl = singlePutExpiry(ttl)
	if err := checkCacheExpiry(ttl); err != nil {
		return zeroValue, err
	}

	if err != nil {
		return zeroValue, err
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return zeroValue, err
	}

	binValue, err = bc.valueSerializer.Serialize(value)
	if err != nil {
		return zeroValue, err
	}

	defer bc.session.fenceNear(bc.name, binKey)()
	result, err := bc.putFrame(newCtx, binKey, binValue, ttl)
	if err != nil {
		return nil, err
	}

	return bc.valueSerializer.Deserialize(result)
}

// putFrame dispatches one prepared Put. Callers own validation and near fences.
func (bc *baseClient[K, V]) putFrame(ctx context.Context, key, value []byte, ttl time.Duration) ([]byte, error) {
	if bc.extend != nil {
		prev, err := bc.extend.PutTTL(ctx, key, value, ttl.Milliseconds())
		return prev, extendError(err)
	}
	if bc.session.GetProtocolVersion() > 0 {
		prev, err := bc.session.v1StreamManagerCache.put(ctx, bc.name, key, value, ttl)
		if err != nil {
			return nil, err
		}
		return ensureBytesValue(prev).Value, nil
	}
	prev, err := bc.client.Put(ctx, &pb.PutRequest{Key: key, Value: value, Cache: bc.name, Format: bc.format, Ttl: ttl.Milliseconds(), Scope: bc.sessionOpts.Scope})
	if err != nil {
		return nil, err
	}
	return prev.GetValue(), nil
}

func ensureBytesValue(result *[]byte) *wrapperspb.BytesValue {
	var bytesValue = wrapperspb.BytesValue{}

	if result != nil {
		bytesValue.Value = *result
	}

	return &bytesValue
}

func ensureOptionalValue(result *[]byte) *pb.OptionalValue {
	var optionalValue = pb.OptionalValue{}

	if result != nil {
		optionalValue.Value = *result
		optionalValue.Present = true
	}

	return &optionalValue
}

// executeRemove executes the Remove operation against a baseClient.
func executeRemove[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K) (*V, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		err       = bc.ensureEntryConnection(newCtx)
		binKey    []byte
		zeroValue *V
		nearCache = bc.nearCache
	)
	if err != nil {
		return zeroValue, err
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return zeroValue, err
	}

	defer bc.session.fenceNear(bc.name, binKey)()
	oldValue, err := bc.removeFrame(newCtx, binKey)
	if err != nil {
		return nil, err
	}

	if bc.session.GetProtocolVersion() == 0 && nearCache != nil && !nearCache.invalidates() {
		nearCache.evict(key)
	}

	return bc.valueSerializer.Deserialize(oldValue)
}

func (bc *baseClient[K, V]) removeFrame(ctx context.Context, key []byte) ([]byte, error) {
	if bc.extend != nil {
		prev, err := bc.extend.Remove(ctx, key)
		return prev, extendError(err)
	}
	if bc.session.GetProtocolVersion() > 0 {
		prev, err := bc.session.v1StreamManagerCache.remove(ctx, bc.name, key)
		if err != nil {
			return nil, err
		}
		return ensureBytesValue(prev).Value, nil
	}
	prev, err := bc.client.Remove(ctx, &pb.RemoveRequest{Key: key, Cache: bc.name, Format: bc.format, Scope: bc.sessionOpts.Scope})
	if err != nil {
		return nil, err
	}
	return prev.GetValue(), nil
}

// executeRemoveMapping executes the RemoveMapping operation against a baseClient.
func executeRemoveMapping[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, value V) (bool, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		result    *wrapperspb.BoolValue
		err       = bc.ensureEntryConnection(newCtx)
		binKey    []byte
		binValue  []byte
		nearCache = bc.nearCache
		removed   bool
	)

	if err != nil {
		return false, err
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return false, err
	}

	binValue, err = bc.valueSerializer.Serialize(value)
	if err != nil {
		return false, err
	}

	defer bc.session.fenceNear(bc.name, binKey)()
	if bc.extend != nil {
		ok, e := bc.extend.RemoveMapping(newCtx, binKey, binValue)
		return ok, extendError(e)
	}
	if bc.session.GetProtocolVersion() > 0 {
		removed, err = bc.session.v1StreamManagerCache.removeMapping(newCtx, bc.name, binKey, binValue)
		if err != nil {
			return removed, err
		}
		result = &wrapperspb.BoolValue{Value: removed}
	} else {
		request := pb.RemoveMappingRequest{Cache: bc.name, Key: binKey, Value: binValue, Format: bc.format, Scope: bc.sessionOpts.Scope}

		result, err = bc.client.RemoveMapping(newCtx, &request)
		if err != nil {
			return false, err
		}
	}

	if bc.session.GetProtocolVersion() == 0 && result.Value && nearCache != nil && !nearCache.invalidates() {
		nearCache.evict(key)
	}

	return result.Value, nil
}

// executeReplace executes the Replace operation against a baseClient.
func executeReplace[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, value V) (*V, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		err         = bc.ensureEntryConnection(newCtx)
		oldValue    *wrapperspb.BytesValue
		binKey      []byte
		binValue    []byte
		bytesResult *[]byte
		zeroValue   *V
	)
	if err != nil {
		return zeroValue, err
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return zeroValue, err
	}

	binValue, err = bc.valueSerializer.Serialize(value)
	if err != nil {
		return zeroValue, err
	}

	defer bc.session.fenceNear(bc.name, binKey)()
	if bc.extend != nil {
		frame, e := bc.extend.Replace(newCtx, binKey, binValue)
		if e != nil {
			return nil, extendError(e)
		}
		return bc.valueSerializer.Deserialize(frame)
	}
	if bc.session.GetProtocolVersion() > 0 {
		bytesResult, err = bc.session.v1StreamManagerCache.replace(newCtx, bc.name, binKey, binValue)
		if err != nil {
			return zeroValue, err
		}
		oldValue = ensureBytesValue(bytesResult)
	} else {
		request := pb.ReplaceRequest{Key: binKey, Value: binValue, Cache: bc.name, Format: bc.format, Scope: bc.sessionOpts.Scope}

		oldValue, err = bc.client.Replace(newCtx, &request)
		if err != nil {
			return zeroValue, err
		}
	}

	return bc.valueSerializer.Deserialize(oldValue.Value)
}

// executeReplaceMapping executes the ReplaceMapping operation against a baseClient.
func executeReplaceMapping[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, prevValue V, newValue V) (bool, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	var (
		result       *wrapperspb.BoolValue
		err          = bc.ensureEntryConnection(newCtx)
		binKey       []byte
		binPrevValue []byte
		binNewValue  []byte
		replaced     bool
	)

	if err != nil {
		return false, err
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return false, err
	}

	binPrevValue, err = bc.valueSerializer.Serialize(prevValue)
	if err != nil {
		return false, err
	}

	binNewValue, err = bc.valueSerializer.Serialize(newValue)
	if err != nil {
		return false, err
	}

	defer bc.session.fenceNear(bc.name, binKey)()
	if bc.extend != nil {
		ok, e := bc.extend.ReplaceMapping(newCtx, binKey, binPrevValue, binNewValue)
		return ok, extendError(e)
	}
	if bc.session.GetProtocolVersion() > 0 {
		replaced, err = bc.session.v1StreamManagerCache.replaceMapping(newCtx, bc.name, binKey, binPrevValue, binNewValue)
		if err != nil {
			return replaced, err
		}
		result = &wrapperspb.BoolValue{Value: replaced}
	} else {
		request := pb.ReplaceMappingRequest{Cache: bc.name, Key: binKey, PreviousValue: binPrevValue,
			NewValue: binNewValue, Format: bc.format, Scope: bc.sessionOpts.Scope}

		result, err = bc.client.ReplaceMapping(newCtx, &request)
		if err != nil {
			return false, err
		}
	}

	return result.Value, nil
}

// executeSize executes the size operation against a baseClient.
func executeSize[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) (int, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	err := bc.ensureEntryConnection(newCtx)
	if err != nil {
		return 0, err
	}

	if bc.extend != nil {
		n, e := bc.extend.Size(newCtx)
		return n, extendError(e)
	}
	if bc.session.GetProtocolVersion() > 0 {
		size, err1 := bc.session.v1StreamManagerCache.size(newCtx, bc.name)
		if err1 != nil {
			return 0, err1
		}
		return int(size), nil
	}

	sizeRequest := pb.SizeRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope}

	size, err := bc.client.Size(newCtx, &sizeRequest)
	if err != nil {
		return 0, err
	}

	return int(size.Value), nil
}

// executeIsReady executes the isReady operation against a baseClient.
func executeIsReady[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) (bool, error) {
	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	if err := bc.ensureEntryConnection(newCtx); err != nil {
		return false, err
	}
	if bc.extend != nil {
		ready, err := bc.extend.IsReady(newCtx)
		return ready, extendError(err)
	}

	if bc.session.GetProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.isReady(newCtx, bc.name)
	}

	isReadyRequest := pb.IsReadyRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope}

	isReady, err := bc.client.IsReady(newCtx, &isReadyRequest)

	if err != nil {
		return false, ensureError(err)
	}
	return isReady.Value, nil
}

func (bc *baseClient[K, V]) getProtocolVersion() int32 {
	return bc.session.GetProtocolVersion()
}

// generateMapLifecycleEvent emits the [MapLifecycleEvent] for v1 and Extend clients.
func (bc *baseClient[K, V]) generateMapLifecycleEvent(client interface{}, eventType MapLifecycleEventType) {
	if namedMap, ok := client.(NamedMap[K, V]); ok || client == nil {
		bc.nearLifecycle(eventType)
		bc.mutex.RLock()
		listeners := slices.Clone(bc.lifecycleListenersV1)
		bc.mutex.RUnlock()
		emit := func(kind MapLifecycleEventType) {
			event := newMapLifecycleEvent(namedMap, kind)
			for _, l := range listeners {
				(*l).getEmitter().emit(kind, event)
			}
		}
		if eventType == Destroyed {
			// The receiver must be free to process Complete even when a
			// callback re-enters the session or waits for Destroy to return.
			if len(listeners) != 0 {
				go func() {
					emit(Destroyed)
					emit(Released)
				}()
			}
			return
		}
		if bc.extend != nil && eventType == Truncated {
			// Invalidate inline but let callbacks make requests on this generation.
			if len(listeners) != 0 {
				go emit(eventType)
			}
			return
		}
		emit(eventType)
	}
}

// generateMapEvent emits the [MapEvent] for v1 clients.
func (bc *baseClient[K, V]) generateMapEvent(client interface{}, eventResponse *pb1.MapEventMessage) {
	if namedMap, ok := client.(NamedMap[K, V]); ok {
		bc.dispatchMapEvent(newMapEventV1(namedMap, eventResponse), eventResponse.FilterIds)
	}
}

// Check only the original handle. This never reconnects or acquires a
// replacement by name, so it is also safe to use before bundle admission.
func (bc *baseClient[K, V]) handleError() error {
	if bc.destroyed.Load() {
		return ErrDestroyed
	}
	if bc.released.Load() {
		return ErrReleased
	}
	if bc.session.IsClosed() {
		return ErrClosed
	}
	return nil
}

// Operations with an Extend implementation check handle lifetime here.
// The adapter negotiates any replacement when it dispatches the request.
func (bc *baseClient[K, V]) ensureEntryConnection(ctx context.Context) error {
	if bc.extend == nil {
		return bc.ensureClientConnectionContext(ctx)
	}
	if err := bc.handleError(); err != nil {
		return err
	}
	return context.Cause(ctx)
}

// ensureClientConnection ensures the connection is established and
// ensures a NewNamedCacheServiceClient is present.
func (bc *baseClient[K, V]) ensureClientConnection() error {
	return bc.ensureClientConnectionContext(context.Background())
}

func (bc *baseClient[K, V]) ensureClientConnectionContext(ctx context.Context) error {
	// ensure we have a valid connection
	var (
		session = bc.session
		err     error
	)
	if bc.destroyed.Load() {
		return ErrDestroyed
	}
	if bc.released.Load() {
		return ErrReleased
	}

	err = session.ensureConnectionContext(ctx)
	if err != nil {
		return err
	}

	if bc.getProtocolVersion() == 0 {
		// ensure we have a NamedCacheServiceClient only if we are using v0
		if bc.client != nil {
			return nil
		}

		bc.client = pb.NewNamedCacheServiceClient(session.conn)
	}

	return nil
}

func getStringValueFromEnvVarOrDefault(envVar string, defaultValue string) string {
	if val := os.Getenv(envVar); val != "" {
		return val
	}
	return defaultValue
}

func getBoolValueFromEnvVarOrDefault(envVar string, defaultValue bool) bool {
	if val := os.Getenv(envVar); val != "" {
		return val == "true"
	}
	return defaultValue
}

// Mutating and aggregating targets must be unique on the wire, including
// when different Go types encode to the same key.
type encodedKeySet map[string]struct{}

func (s encodedKeySet) add(data []byte, format string) error {
	if _, ok := s[string(data)]; ok {
		cause := ErrInvalidJSONKey
		if format == "pof" {
			cause = pof.ErrUnsupported
		}
		return fmt.Errorf("%w: duplicate encoded key", cause)
	}
	s[string(data)] = struct{}{}
	return nil
}

func serializeKeys[K comparable](serializer Serializer[K], keys []K) ([][]byte, error) {
	binKeys := make([][]byte, 0, len(keys))
	seen := make(encodedKeySet, len(keys))
	for _, k := range keys {
		data, err := serializer.Serialize(k)
		if err != nil {
			return nil, err
		}
		if err := seen.add(data, serializer.Format()); err != nil {
			return nil, err
		}
		binKeys = append(binKeys, data)
	}
	return binKeys, nil
}

// ensureError inspects the error and if it is gRPC related, will wrap with a more helpful message.
// any new execute* function added since v1.0.0 must call this to wrap errors.
func ensureError(err error) error {
	if status.Code(err) == codes.Unimplemented {
		return fmt.Errorf("this operation is not supported by the current gRPC proxy, either upgrade the version of Coherence on the gRPC proxy or connect to a gRPC proxy that supports the operation: %w", err)
	}
	return err
}

func getInvalidationStrategyString(strategy InvalidationStrategyType) string {
	switch strategy {
	case ListenAll:
		return "ListenAll"
	case ListenAllInvalidate:
		return "ListenAllInvalidate"
	case ListenPresent:
		return "ListenPresent"
	case ListenAuto:
		return "ListenAuto"
	case ListenNone:
		return "ListenNone"
	}
	return "UNKNOWN"
}
