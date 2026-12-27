/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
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

	// Integer.MAX_VALUE on Java
	integerMaxValue = 2147483647

	// ListenAll refreshes resident entries on updates and evicts them on deletion.
	// This default strategy requires a JSON session.
	ListenAll InvalidationStrategyType = 0
	// ListenAllInvalidate evicts entries on any observed change in JSON
	// or POF sessions. Set a positive HighUnits or HighUnitsMemory budget.
	ListenAllInvalidate InvalidationStrategyType = 1

	panicWarning = "recovered from panic, possible connection closed while received channel data: %v"
)

var (
	// ErrBulkExpiryUnsupported indicates that a nonzero PutAllWithExpiry
	// request was rejected locally before sending any entries.
	ErrBulkExpiryUnsupported = errors.New("this Coherence cluster version does not support PutAllWithExpiry")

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
	session           *Session
	name              string                     // Name of the NamedMap or NamedCache
	sessionOpts       *SessionOptions            // Options for the sessions
	cacheOpts         *CacheOptions              // Options for the cache or map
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

	// HighUnitsMemory limits encoded key and value bytes for [ListenAllInvalidate].
	// [ListenAll] uses an estimate of entry memory.
	HighUnitsMemory int64

	// InvalidationStrategy defaults to [ListenAll]. POF sessions require
	// explicit [ListenAllInvalidate].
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

// WithExpiry returns a function to set the default expiry for a [NamedCache]. This option is not valid on [NamedMap].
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
	var (
		err       = bc.ensureClientConnection()
		nearCache = bc.nearCache
	)

	if err != nil {
		return err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	defer bc.session.fenceNear(bc.name)()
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
	var (
		binExtractor  []byte
		binComparator []byte
		err           = bc.ensureClientConnection()
	)

	if err != nil {
		return err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	binExtractor, err = bc.session.serializeControl(extractor)
	if err != nil {
		return err
	}

	if comparator != nil || bc.format != "pof" {
		binComparator, err = bc.session.serializeControl(comparator)
		if err != nil {
			return err
		}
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
	var (
		binExtractor []byte
		err          = bc.ensureClientConnection()
	)

	if err != nil {
		return err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	binExtractor, err = bc.session.serializeControl(extractor)
	if err != nil {
		return err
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
	var (
		err       = bc.ensureClientConnection()
		nearCache = bc.nearCache
	)
	if err != nil {
		return err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	defer bc.session.fenceNear(bc.name)()
	if bc.session.GetProtocolVersion() > 0 {
		err = bc.session.v1StreamManagerCache.truncateCache(newCtx, bc.name)
		if err != nil {
			return err
		}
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

// executeDestroy executes the destroy operation against a baseClient.
func executeDestroy[K comparable, V any](ctx context.Context, bc *baseClient[K, V], nm NamedMap[K, V]) error {
	err := bc.ensureClientConnection()
	if err != nil {
		return err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	defer bc.session.fenceNear(bc.name)()
	request := pb.DestroyRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope}
	if _, err = bc.client.Destroy(newCtx, &request); err != nil {
		return err
	}

	bc.detachListeners(false)
	executeRelease[K, V](bc, nm)

	if manager := bc.eventManager; manager != nil {
		manager.close()
	}

	// make the baseClient as destroyed as it can no longer be used
	bc.destroyed.Store(true)

	return nil
}

// executeRelease releases a NamedCache or NamedMap.
func executeRelease[K comparable, V any](bc *baseClient[K, V], nm NamedMap[K, V]) {
	// A concurrent view either observes this flag or receives Released.
	bc.released.Store(true)
	if bc.session.GetProtocolVersion() == 0 {
		bc.eventManager.dispatch(Released, func() MapLifecycleEvent[K, V] {
			return newMapLifecycleEvent(nm, Released)
		})

		if manager := bc.eventManager; manager != nil {
			manager.close()
		}
	} else {
		bc.generateMapLifecycleEvent(nm, Released)
	}
}

// executeContainsKey executes the containsKey operation against a baseClient.
func executeContainsKey[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K) (bool, error) {
	generation := bc.nearGeneration()
	var (
		result    *wrapperspb.BoolValue
		err       = bc.ensureClientConnection()
		binKey    []byte
		nearCache = bc.nearCache
	)

	if err != nil {
		return false, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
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
	var (
		result   *wrapperspb.BoolValue
		err      = bc.ensureClientConnection()
		binValue []byte
	)
	if err != nil {
		return false, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	binValue, err = bc.valueSerializer.Serialize(value)
	if err != nil {
		return false, err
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
	var (
		result   *wrapperspb.BoolValue
		err      = bc.ensureClientConnection()
		binKey   []byte
		binValue []byte
	)
	if err != nil {
		return false, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return false, err
	}

	binValue, err = bc.valueSerializer.Serialize(value)
	if err != nil {
		return false, err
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
	var (
		result  *wrapperspb.BoolValue
		err     = bc.ensureClientConnection()
		isEmpty bool
	)
	if err != nil {
		return false, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	if bc.session.GetProtocolVersion() > 0 {
		isEmpty, err = bc.session.v1StreamManagerCache.isEmpty(newCtx, bc.name)
		if err != nil {
			return false, err
		}
		result = &wrapperspb.BoolValue{Value: isEmpty}
	} else {
		emptyRequest := pb.IsEmptyRequest{Cache: bc.name}

		result, err = bc.client.IsEmpty(newCtx, &emptyRequest)
		if err != nil {
			return false, err
		}
	}

	return result.Value, nil
}

// executeGet executes the Get operation against a baseClient.
func executeGet[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K) (*V, error) {
	return getWithDefault(ctx, bc, key, nil)
}

func executeGetOrDefault[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, def V) (*V, error) {
	return getWithDefault(ctx, bc, key, &def)
}

func getWithDefault[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, fallback *V) (*V, error) {
	generation := bc.nearGeneration()
	var (
		result      *pb.OptionalValue
		resultBytes *[]byte
		binKey      []byte
		err         = bc.ensureClientConnectionContext(ctx)
		zeroValue   *V
		nearCache   = bc.nearCache
	)

	if err != nil {
		return zeroValue, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	if err = newCtx.Err(); err != nil {
		return nil, err
	}
	if generation != nil && !bc.stableNearKey(key) {
		generation = nil
	}
	hit, fill := bc.lookupNear(generation, key)
	if hit != nil {
		nearCache.registerHit()
		return hit, nil
	}
	if fill != nil {
		defer bc.finishNear(newCtx, key, fill, true)
	}

	binKey, err = bc.keySerializer.Serialize(key)

	if err != nil {
		return zeroValue, err
	}

	if fill != nil {
		defer func(start time.Time) {
			nearCache.registerMissesNanos(time.Since(start).Nanoseconds())
			nearCache.registerMiss()
		}(time.Now())
	}

	if bc.session.GetProtocolVersion() > 0 {
		resultBytes, err = bc.session.v1StreamManagerCache.get(newCtx, bc.name, binKey)
		if newCtx.Err() != nil {
			return nil, newCtx.Err()
		}
		if err != nil {
			return zeroValue, err
		}
		result = ensureOptionalValue(resultBytes)
	} else {
		getRequest := pb.GetRequest{Key: binKey, Cache: bc.name, Format: bc.format, Scope: bc.sessionOpts.Scope}

		result, err = bc.client.Get(newCtx, &getRequest)

		if err != nil {
			return zeroValue, err
		}
	}

	if result.Present {
		v, err1 := bc.valueSerializer.Deserialize(result.Value)
		if err1 != nil {
			return nil, err1
		}

		if fill != nil {
			fill.value = v
			fill.frame = result.Value
			fill.keySize = len(binKey)
		}
		// A present POF null is a mapping, even though typed decoding
		// returns nil. Preserve the historical JSON fallback for null.
		if v == nil && bc.format != "pof" {
			return fallback, nil
		}
		return v, nil
	}

	return fallback, nil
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
	generation := bc.nearGeneration()
	if err := bc.ensureClientConnectionContext(ctx); err != nil {
		return failedStream(&StreamedEntry[K, V]{Err: err})
	}
	if err := ctx.Err(); err != nil {
		return failedStream(&StreamedEntry[K, V]{Err: err})
	}
	ctx, cancel := bc.session.ensureContext(ctx)
	batch, binKeys, err := bc.prepareNearBatch(generation, keys)
	if err != nil {
		batch.finish(ctx, bc, false)
		if cancel != nil {
			cancel()
		}
		return failedStream(&StreamedEntry[K, V]{Err: err})
	}
	out := make(chan *StreamedEntry[K, V], 1)
	go func() {
		defer close(out)
		if cancel != nil {
			defer cancel()
		}
		send := func(row *StreamedEntry[K, V]) error {
			select {
			case out <- row:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		for k, v := range batch.hits {
			if err := send(&StreamedEntry[K, V]{Key: k, Value: *v}); err != nil {
				batch.finish(ctx, bc, false)
				sendEntryError(ctx, out, err)
				return
			}
		}
		if len(binKeys) == 0 {
			return
		}
		err := bc.streamGetAll(ctx, binKeys, func(k, v []byte) error {
			key, err := bc.keySerializer.Deserialize(k)
			if err != nil {
				return err
			}
			if key == nil {
				return errors.New("missing GetAll key")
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
			return send(makeStreamedEntry(key, value, nil))
		})
		batch.finish(ctx, bc, err == nil)
		if err != nil {
			sendEntryError(ctx, out, err)
		}
	}()
	return out
}

// Retire only this request on cancellation or decode failure. In particular,
// a stopped consumer must not block the session's listener stream.
func (bc *baseClient[K, V]) streamGetAll(ctx context.Context, keys [][]byte, emit func([]byte, []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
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
			return ctx.Err()
		}
		if err != nil {
			return err
		}
		if err = emit(row.Key, row.Value); err != nil {
			return err
		}
	}
}

// A schema error can stop decoding midway through a page or bulk response.
// Consume the remainder so the shared v1 receiver can serve the next request.
func drainResponses[T any](responses <-chan T) {
	for range responses {
	}
}

// executeKeySetFilterV1 executes an keySet with filter when connected to v1 gRPC proxy.
func executeKeySetFilterV1[K comparable, V any](ctx context.Context, bc *baseClient[K, V], binFilter []byte, ch chan *StreamedKey[K]) {
	chInvoke, err := bc.session.v1StreamManagerCache.keySetFilter(ctx, bc.name, binFilter)

	if err != nil {
		ch <- &StreamedKey[K]{Err: err}
		return
	}

	getStreamedKeys[K, V](bc, ch, chInvoke)
}

// executeValuesFilterV1 executes an values with filter when connected to v1 gRPC proxy.
func executeValuesFilterV1[K comparable, V any](ctx context.Context, bc *baseClient[K, V], binFilter []byte, binComparator []byte, ch chan *StreamedValue[V]) {
	chInvoke, err := bc.session.v1StreamManagerCache.valuesFilter(ctx, bc.name, binFilter, binComparator)

	if err != nil {
		ch <- &StreamedValue[V]{Err: err}
		return
	}

	getStreamedValuesWithValue[K, V, V](bc, ch, chInvoke)
}

func getStreamedKeys[K comparable, V any](bc *baseClient[K, V], chResponse chan *StreamedKey[K], ch <-chan BinaryKey) {
	defer drainResponses(ch)
	var (
		key *K
		err error
	)

	for v := range ch {
		if v.Err != nil {
			chResponse <- &StreamedKey[K]{Err: v.Err}
			return
		}
		// deserialize key
		if key, err = bc.keySerializer.Deserialize(v.Key); err != nil {
			chResponse <- &StreamedKey[K]{Err: err}
			return
		}

		chResponse <- &StreamedKey[K]{Key: *key}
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

func getStreamedValuesWithValue[K comparable, V any, R any](bc *baseClient[K, V], chResponse chan *StreamedValue[R], ch <-chan BinaryValue) {
	defer drainResponses(ch)
	var (
		value *R
		err   error
	)

	for v := range ch {
		if v.Err != nil {
			chResponse <- &StreamedValue[R]{Err: v.Err}
			return
		}

		// deserialize the result only
		resultSerializer := sessionSerializer[R](bc.session)
		if value, err = resultSerializer.Deserialize(v.Value); err != nil {
			chResponse <- &StreamedValue[R]{Err: err}
			return
		}

		if value == nil {
			chResponse <- &StreamedValue[R]{IsValueEmpty: true}
		} else {
			chResponse <- &StreamedValue[R]{Value: *value}
		}
	}
}

func executeAggregate[K comparable, V, R any](ctx context.Context, bc *baseClient[K, V], keys []K, filter filters.Filter, aggr aggregators.Aggregator[R]) (*R, error) {
	var (
		err              = bc.ensureClientConnection()
		binKeys          = make([][]byte, 0)
		binFilter        = make([]byte, 0)
		binAggregator    []byte
		result           *wrapperspb.BytesValue
		resultSerializer = sessionSerializer[R](bc.session)
		zeroValue        *R
		keysLen          = len(keys)
	)
	if err != nil {
		return zeroValue, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	binAggregator, err = bc.session.serializeControl(aggr)
	if err != nil {
		return zeroValue, err
	}

	if keys != nil && keysLen > 0 {
		if binKeys, err = serializeKeys(bc.keySerializer, keys); err != nil {
			return zeroValue, err
		}
	} else if filter != nil {
		// filter was specified
		binFilter, err = bc.session.serializeControl(filter)
		if err != nil {
			return zeroValue, err
		}
	}
	// else keys and filter are empty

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

	if bc.format == "pof" {
		if decoder, ok := aggr.(interface{ DecodePOFResult([]byte) (*R, error) }); ok {
			return decoder.DecodePOFResult(result.Value)
		}
	}
	return resultSerializer.Deserialize(result.Value)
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
	var (
		err              = bc.ensureClientConnection()
		binKey           []byte
		binProcessor     []byte
		result           *wrapperspb.BytesValue
		resultSerializer = sessionSerializer[R](bc.session)
		zeroValue        *R
	)
	if err != nil {
		return zeroValue, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return zeroValue, err
	}

	binProcessor, err = bc.session.serializeControl(proc)
	if err != nil {
		return zeroValue, err
	}

	defer bc.session.fenceNear(bc.name, binKey)()
	if bc.session.GetProtocolVersion() > 0 {
		value, err := bc.session.v1StreamManagerCache.invokeOne(newCtx, bc.name, binKey, binProcessor)
		if err != nil {
			return nil, err
		}
		return resultSerializer.Deserialize(value)
	}

	// gRPC v0
	request := pb.InvokeRequest{Key: binKey, Cache: bc.name,
		Format: bc.format, Scope: bc.sessionOpts.Scope, Processor: binProcessor}

	result, err = bc.client.Invoke(newCtx, &request)
	if err != nil {
		return zeroValue, err
	}

	return resultSerializer.Deserialize(result.Value)
}

// executeInvokeAll executes the InvokeAll operation with filter or keys, against a baseClient.
func executeInvokeAllFilterOrKeys[K comparable, V any, R any](ctx context.Context, bc *baseClient[K, V], fltr filters.Filter, keys []K, proc processors.Processor) <-chan *StreamedEntry[K, R] {
	var (
		err          = bc.ensureClientConnectionContext(ctx)
		binFilter    = make([]byte, 0)
		binProcessor = make([]byte, 0)
		binKeys      = make([][]byte, 0)
	)

	if err != nil {
		return failedStream(&StreamedEntry[K, R]{Err: err})
	}

	if binProcessor, err = bc.session.serializeControl(proc); err != nil {
		return failedStream(&StreamedEntry[K, R]{Err: err})
	}

	if fltr != nil {
		if binFilter, err = bc.session.serializeControl(fltr); err != nil {
			return failedStream(&StreamedEntry[K, R]{Err: err})
		}
	}
	if len(keys) > 0 {
		// serialize the array of keys
		if binKeys, err = serializeKeys[K](bc.keySerializer, keys); err != nil {
			return failedStream(&StreamedEntry[K, R]{Err: err})
		}
	}

	ctx, cancel := bc.session.ensureContext(ctx)
	out := make(chan *StreamedEntry[K, R], 1)
	targets := bc.session.nearTargets(bc.name)
	finish := targets.fence(binKeys...)
	go func() {
		defer close(out)
		if cancel != nil {
			defer cancel()
		}
		result := sessionSerializer[R](bc.session)
		err := bc.streamInvokeAll(ctx, binProcessor, binKeys, binFilter, func(k, v []byte) error {
			// A row is observable before the terminal response.
			targets.evict(k)
			key, err := bc.keySerializer.Deserialize(k)
			if err != nil {
				return err
			}
			value, err := result.Deserialize(v)
			if err != nil {
				return err
			}
			select {
			case out <- makeStreamedEntry(key, value, nil):
				return nil
			case <-ctx.Done():
				return ctx.Err()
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

func (bc *baseClient[K, V]) streamInvokeAll(ctx context.Context, agent []byte, keys [][]byte, filter []byte, emit func([]byte, []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !bc.listenerActive() {
		return ErrReleased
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
	stream, err := bc.client.InvokeAll(ctx, &pb.InvokeAllRequest{
		Cache: bc.name, Filter: filter, Keys: keys, Processor: agent, Format: bc.format, Scope: bc.sessionOpts.Scope,
	})
	if err != nil {
		return err
	}
	return receiveEntries(ctx, stream.Recv, emit)
}

// executeKeySet executes the KeySet operation against a baseClient.
func executeKeySet[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedKey[K] {
	var (
		err  = bc.ensureClientConnection()
		ch   = make(chan *StreamedKey[K])
		iter keyPageIterator[K, V]
	)

	if bc.getProtocolVersion() > 0 {
		iter = newKeyPageIteratorV1[K, V](ctx, bc)
	} else {
		iter = newKeyPageIterator[K, V](ctx, bc)
	}

	if err != nil {
		return failedStream(&StreamedKey[K]{Err: err})
	}

	go func() {
		defer func() {
			// catch panic of closed channel read in rare circumstances
			if r := recover(); r != nil {
				logMessage(WARNING, panicWarning, r)
				return
			}
		}()

		for {
			result, err1 := iter.Next()

			if errors.Is(err1, ErrDone) {
				close(ch)
				return
			} else if err1 != nil {
				ch <- &StreamedKey[K]{Err: err1}
				close(ch)
				return
			}
			ch <- &StreamedKey[K]{Key: *result}
		}
	}()

	return ch
}

// executeKeySetFilter executes the KeySet operation with filter against a baseClient.
func executeKeySetFilter[K comparable, V any](ctx context.Context, bc *baseClient[K, V], fltr filters.Filter) <-chan *StreamedKey[K] {
	var (
		err       = bc.ensureClientConnection()
		binFilter = make([]byte, 0)
	)

	if err != nil {
		return failedStream(&StreamedKey[K]{Err: err})
	}

	if fltr == nil {
		fltr = filters.Always()
	}
	binFilter, err = bc.session.serializeControl(fltr)
	if err != nil {
		return failedStream(&StreamedKey[K]{Err: err})
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	ch := make(chan *StreamedKey[K])
	go func() {
		defer func() {
			// catch panic of closed channel read in rare circumstances
			if r := recover(); r != nil {
				logMessage(WARNING, panicWarning, r)
				return
			}
		}()

		if cancel != nil {
			defer cancel()
		}

		if bc.session.GetProtocolVersion() > 0 {
			executeKeySetFilterV1(newCtx, bc, binFilter, ch)
			close(ch)
			return
		}

		request := pb.KeySetRequest{Cache: bc.name, Filter: binFilter,
			Format: bc.format, Scope: bc.sessionOpts.Scope}
		valuesClient, err1 := bc.client.KeySet(newCtx, &request)

		if err1 != nil {
			ch <- &StreamedKey[K]{Err: err1}
			close(ch)
			return
		}

		for {
			var (
				m        = new(wrapperspb.BytesValue)
				response *K
			)
			err1 = valuesClient.RecvMsg(m)
			if err1 == io.EOF {
				// end of stream
				close(ch)
				return
			} else if err1 != nil {
				ch <- &StreamedKey[K]{Err: err1}
				close(ch)
				return
			}

			response, err1 = bc.keySerializer.Deserialize(m.Value)

			if err1 != nil {
				ch <- &StreamedKey[K]{Err: err1}
				close(ch)
				return
			}

			ch <- &StreamedKey[K]{Key: *response}
		}
	}()

	return ch
}

// executePutAll executes the PutAll operation against a baseClient.
func executePutAll[K comparable, V any](ctx context.Context, bc *baseClient[K, V], entries map[K]V, ttl time.Duration) error {
	generation := bc.nearGeneration()
	var (
		err       = bc.ensureClientConnection()
		binKey    []byte
		binValue  []byte
		nearCache = bc.nearCache
	)
	if err != nil {
		return err
	}

	if ttl != 0 {
		if bc.session.GetProtocolVersion() == 0 {
			return ErrBulkExpiryUnsupported
		}
		// oracle/coherence#234: Complete and containsKey can both succeed
		// while the proxy has stored null for every key in the request.
		return fmt.Errorf("%w: affected v1 proxies can store null values", ErrBulkExpiryUnsupported)
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	// Associate the actual request frames with their keys for v0 refresh.
	var refreshKeys []K
	if generation != nil && bc.session.GetProtocolVersion() == 0 && !nearCache.invalidates() {
		refreshKeys = make([]K, 0, len(entries))
	}
	e := make([]*pb.Entry, len(entries))
	counterPutAll := 0
	seen := newKeySet(bc.keySerializer, len(entries))
	for k, v := range entries {
		binKey, err = bc.keySerializer.Serialize(k)
		if err != nil {
			return err
		}

		if err = seen.add(binKey); err != nil {
			return err
		}

		binValue, err = bc.valueSerializer.Serialize(v)
		if err != nil {
			return err
		}
		if refreshKeys != nil {
			refreshKeys = append(refreshKeys, k)
		}
		e[counterPutAll] = &pb.Entry{Key: binKey, Value: binValue}
		counterPutAll++
	}

	if targets := bc.session.nearTargets(bc.name); len(e) != 0 && targets != (nearTargets{}) {
		keys := make([][]byte, len(e))
		for i, entry := range e {
			keys[i] = entry.Key
		}
		defer targets.fence(keys...)()
	}
	if bc.session.GetProtocolVersion() > 0 {
		v1Entries := make([]*pb1.BinaryKeyAndValue, counterPutAll)
		for k, v := range e {
			v1Entries[k] = &pb1.BinaryKeyAndValue{Key: v.Key, Value: v.Value}
		}

		err = bc.session.v1StreamManagerCache.putAll(newCtx, bc.name, v1Entries, ttl)
		if err != nil {
			return err
		}
	} else {
		putAllRequest := pb.PutAllRequest{Entry: e, Cache: bc.name, Format: bc.format, Scope: bc.sessionOpts.Scope}

		_, err = bc.client.PutAll(newCtx, &putAllRequest)
		if err != nil {
			return err
		}
	}

	// if we have near cache and the entry exists then update (gRPC v0)
	for i, k := range refreshKeys {
		v := entries[k]
		bc.withNearCache(generation, func() { nearCache.change(k, &v, e[i].Value) })
	}

	return nil
}

// executePutIfAbsent executes the PutIfAbsent operation against a baseClient.
func executePutIfAbsent[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, value V) (*V, error) {
	var (
		err         = bc.ensureClientConnection()
		bytesResult *[]byte
		result      *wrapperspb.BytesValue
		binKey      []byte
		binValue    []byte
		zeroValue   *V
	)

	if err != nil {
		return zeroValue, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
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
	if bc.session.GetProtocolVersion() > 0 {
		bytesResult, err = bc.session.v1StreamManagerCache.putIfAbsent(newCtx, bc.name, binKey, binValue)
		if err != nil {
			return zeroValue, err
		}
		result = ensureBytesValue(bytesResult)
	} else {
		putIfAbsentRequest := pb.PutIfAbsentRequest{Key: binKey, Value: binValue, Cache: bc.name, Format: bc.format,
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
	generation := bc.nearGeneration()
	var (
		result      *wrapperspb.BytesValue
		bytesResult *[]byte
		binKey      []byte
		binValue    []byte
		err         = bc.ensureClientConnection()
		zeroValue   *V
		nearCache   = bc.nearCache
	)

	// check that the expiry value is no > Integer.MAX_VALUE millis on Java, which is 2147483647
	if ttl.Milliseconds() > integerMaxValue {
		return zeroValue, fmt.Errorf("expiry cannot be greater than %d millis or %v", integerMaxValue, integerMaxValue*time.Millisecond)
	}

	if err != nil {
		return zeroValue, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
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
	if bc.session.GetProtocolVersion() > 0 {
		bytesResult, err = bc.session.v1StreamManagerCache.put(newCtx, bc.name, binKey, binValue, ttl)
		if err != nil {
			return zeroValue, err
		}
		result = ensureBytesValue(bytesResult)
	} else {
		putRequest := pb.PutRequest{Key: binKey, Value: binValue, Cache: bc.name,
			Format: bc.format, Ttl: ttl.Milliseconds(), Scope: bc.sessionOpts.Scope}

		result, err = bc.client.Put(newCtx, &putRequest)
		if err != nil {
			return zeroValue, err
		}
	}

	// if we have near cache and the entry exists then update this as well because we do
	// not use synchronous listener in gRPC v0
	if bc.session.GetProtocolVersion() == 0 && nearCache != nil && !nearCache.invalidates() {
		bc.withNearCache(generation, func() { nearCache.change(key, &value, binValue) })
	}

	return bc.valueSerializer.Deserialize(result.Value)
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
	var (
		err         = bc.ensureClientConnection()
		oldValue    *wrapperspb.BytesValue
		bytesResult *[]byte
		binKey      []byte
		zeroValue   *V
		nearCache   = bc.nearCache
	)
	if err != nil {
		return zeroValue, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	binKey, err = bc.keySerializer.Serialize(key)
	if err != nil {
		return zeroValue, err
	}

	defer bc.session.fenceNear(bc.name, binKey)()
	if bc.session.GetProtocolVersion() > 0 {
		bytesResult, err = bc.session.v1StreamManagerCache.remove(newCtx, bc.name, binKey)
		if err != nil {
			return zeroValue, err
		}
		oldValue = ensureBytesValue(bytesResult)
	} else {
		removeRequest := pb.RemoveRequest{Key: binKey, Cache: bc.name, Format: bc.format, Scope: bc.sessionOpts.Scope}

		oldValue, err = bc.client.Remove(newCtx, &removeRequest)
		if err != nil {
			return zeroValue, err
		}
	}

	if bc.session.GetProtocolVersion() == 0 && nearCache != nil && !nearCache.invalidates() {
		nearCache.evict(key)
	}

	return bc.valueSerializer.Deserialize(oldValue.Value)
}

// executeRemoveMapping executes the RemoveMapping operation against a baseClient.
func executeRemoveMapping[K comparable, V any](ctx context.Context, bc *baseClient[K, V], key K, value V) (bool, error) {
	var (
		result    *wrapperspb.BoolValue
		err       = bc.ensureClientConnection()
		binKey    []byte
		binValue  []byte
		nearCache = bc.nearCache
		removed   bool
	)

	if err != nil {
		return false, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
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
	var (
		err         = bc.ensureClientConnection()
		oldValue    *wrapperspb.BytesValue
		binKey      []byte
		binValue    []byte
		bytesResult *[]byte
		zeroValue   *V
	)
	if err != nil {
		return zeroValue, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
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
	generation := bc.nearGeneration()
	var (
		result       *wrapperspb.BoolValue
		err          = bc.ensureClientConnection()
		binKey       []byte
		binPrevValue []byte
		binNewValue  []byte
		replaced     bool
		nearCache    = bc.nearCache
	)

	if err != nil {
		return false, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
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

	if bc.session.GetProtocolVersion() == 0 && nearCache != nil && !nearCache.invalidates() && result.Value {
		bc.withNearCache(generation, func() { nearCache.change(key, &newValue, binNewValue) })
	}
	return result.Value, nil
}

// executeSize executes the size operation against a baseClient.
func executeSize[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) (int, error) {
	err := bc.ensureClientConnection()
	if err != nil {
		return 0, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	if bc.session.GetProtocolVersion() > 0 {
		size, err1 := bc.session.v1StreamManagerCache.size(newCtx, bc.name)
		if err1 != nil {
			return 0, err1
		}
		return int(size), nil
	}

	sizeRequest := pb.SizeRequest{Cache: bc.name}

	size, err := bc.client.Size(newCtx, &sizeRequest)
	if err != nil {
		return 0, err
	}

	return int(size.Value), nil
}

// executeIsReady executes the isReady operation against a baseClient.
func executeIsReady[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) (bool, error) {
	err := bc.ensureClientConnection()
	if err != nil {
		return false, err
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}

	if bc.session.GetProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.isReady(newCtx, bc.name)
	}

	isReadyRequest := pb.IsReadyRequest{Cache: bc.name}

	isReady, err := bc.client.IsReady(newCtx, &isReadyRequest)

	if err != nil {
		return false, ensureError(err)
	}
	return isReady.Value, nil
}

// executeEntrySet executes the KeySet operation against a baseClient.
func executeEntrySet[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedEntry[K, V] {
	var (
		err  = bc.ensureClientConnection()
		ch   = make(chan *StreamedEntry[K, V])
		iter entryPageIterator[K, V]
	)

	if err != nil {
		return failedStream(&StreamedEntry[K, V]{Err: err})
	}

	if bc.getProtocolVersion() > 0 {
		iter = newEntryPageIteratorV1[K, V](ctx, bc)
	} else {
		iter = newEntryPageIterator[K, V](ctx, bc)
	}

	go func() {
		defer func() {
			// catch panic of closed channel read in rare circumstances
			if r := recover(); r != nil {
				logMessage(WARNING, panicWarning, r)
				return
			}
		}()

		for {
			result, err1 := iter.Next()

			if errors.Is(err1, ErrDone) {
				close(ch)
				return
			} else if err1 != nil {
				ch <- &StreamedEntry[K, V]{Err: err1}
				close(ch)
				return
			}
			ch <- makeStreamedEntry(&result.Key, result.Value, nil)
		}
	}()

	return ch
}

// executeValues executes the Values operation against a baseClient.
func executeValues[K comparable, V any, E any](ctx context.Context, bc *baseClient[K, V], fltr filters.Filter, comparator extractors.Comparator[E]) <-chan *StreamedValue[V] {
	var (
		err           = bc.ensureClientConnection()
		binFilter     = make([]byte, 0)
		binComparator = make([]byte, 0)
	)

	if err != nil {
		return failedStream(&StreamedValue[V]{Err: err})
	}

	if fltr == nil {
		fltr = filters.Always()
	}
	binFilter, err = bc.session.serializeControl(fltr)
	if err != nil {
		return failedStream(&StreamedValue[V]{Err: err})
	}

	if comparator != nil {
		binComparator, err = bc.session.serializeControl(comparator)
		if err != nil {
			return failedStream(&StreamedValue[V]{Err: err})
		}
	}

	newCtx, cancel := bc.session.ensureContext(ctx)
	ch := make(chan *StreamedValue[V])
	go func() {
		defer func() {
			// catch panic of closed channel read in rare circumstances
			if r := recover(); r != nil {
				logMessage(WARNING, panicWarning, r)
				return
			}
		}()

		if cancel != nil {
			defer cancel()
		}

		if bc.session.GetProtocolVersion() > 0 {
			executeValuesFilterV1(newCtx, bc, binFilter, binComparator, ch)
			close(ch)
			return
		}
		request := pb.ValuesRequest{Cache: bc.name, Filter: binFilter,
			Format: bc.format, Scope: bc.sessionOpts.Scope, Comparator: binComparator}
		valuesClient, err1 := bc.client.Values(newCtx, &request)

		if err1 != nil {
			ch <- &StreamedValue[V]{Err: err1}
			close(ch)
			return
		}

		for {
			var (
				m        = new(wrapperspb.BytesValue)
				response *V
			)
			err1 = valuesClient.RecvMsg(m)
			if err1 == io.EOF {
				// end of stream
				close(ch)
				return
			} else if err1 != nil {
				ch <- &StreamedValue[V]{Err: err1}
				close(ch)
				return
			}

			response, err1 = bc.valueSerializer.Deserialize(m.Value)

			if err1 != nil {
				ch <- &StreamedValue[V]{Err: err1}
				close(ch)
				return
			}

			if response == nil {
				ch <- &StreamedValue[V]{IsValueEmpty: true}
			} else {
				ch <- &StreamedValue[V]{Value: *response}
			}
		}
	}()

	return ch
}

// executeValuesNoFilter executes the Values operation against a baseClient when no filter is required.
func executeValuesNoFilter[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedValue[V] {
	var (
		err  = bc.ensureClientConnection()
		ch   = make(chan *StreamedValue[V])
		iter valuePageIterator[K, V]
	)

	if err != nil {
		return failedStream(&StreamedValue[V]{Err: err})
	}

	if bc.getProtocolVersion() > 0 {
		iter = newValuePageIteratorV1[K, V](ctx, bc)
	} else {
		iter = newValuePageIterator[K, V](ctx, bc)
	}

	go func() {
		defer func() {
			// catch panic of closed channel read in rare circumstances
			if r := recover(); r != nil {
				logMessage(WARNING, panicWarning, r)
				return
			}
		}()

		for {
			result, err1 := iter.Next()

			if errors.Is(err1, ErrDone) {
				close(ch)
				return
			} else if err1 != nil {
				ch <- &StreamedValue[V]{Err: err1}
				close(ch)
				return
			}
			if result == nil {
				ch <- &StreamedValue[V]{IsValueEmpty: true}
			} else {
				ch <- &StreamedValue[V]{Value: *result}
			}
		}
	}()

	return ch
}

func (bc *baseClient[K, V]) getProtocolVersion() int32 {
	return bc.session.GetProtocolVersion()
}

// generateMapLifecycleEvent emits the [MapLifeCycleEvent] for v1 clients.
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
		emit(eventType)
	}
}

// generateMapEvent emits the [MapEvent] for v1 clients.
func (bc *baseClient[K, V]) generateMapEvent(client interface{}, eventResponse *pb1.MapEventMessage) {
	if namedMap, ok := client.(NamedMap[K, V]); ok {
		bc.dispatchMapEvent(newMapEventV1(namedMap, eventResponse), eventResponse.FilterIds)
	}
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

// A bulk request must never collapse two input keys into one POF entry.
// Track the actual frames, including the Java type tag, before dispatch.
type encodedKeySet map[string]struct{}

func newKeySet[K comparable](serializer Serializer[K], n int) encodedKeySet {
	if n > 1 && serializer.Format() == "pof" {
		return make(encodedKeySet, n)
	}
	return nil
}

func (s encodedKeySet) add(data []byte) error {
	if s == nil {
		return nil
	}
	if _, ok := s[string(data)]; ok {
		return fmt.Errorf("%w: duplicate encoded key", pof.ErrUnsupported)
	}
	s[string(data)] = struct{}{}
	return nil
}

func serializeKeys[K comparable](serializer Serializer[K], keys []K) ([][]byte, error) {
	binKeys := make([][]byte, 0, len(keys))
	seen := newKeySet(serializer, len(keys))
	for _, k := range keys {
		data, err := serializer.Serialize(k)
		if err != nil {
			return nil, err
		}
		if err := seen.add(data); err != nil {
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
	}
	return "UNKNOWN"
}
