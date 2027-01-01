/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

var (
	// ErrViewUnavailable means there is no complete local image to read.
	ErrViewUnavailable = errors.New("continuous query cache unavailable")
	// ErrViewClosed indicates that this view or its source has been closed.
	ErrViewClosed = errors.New("continuous query cache closed")
	// ErrViewCapacity indicates a configured entry, byte or dirty-key limit.
	ErrViewCapacity = errors.New("continuous query cache capacity exceeded")
)

// ViewState describes the availability of a ContinuousQueryCache.
type ViewState string

const (
	ViewStarting   ViewState = "starting"
	ViewReady      ViewState = "ready"
	ViewRecovering ViewState = "recovering"
	ViewFailed     ViewState = "failed"
	ViewClosed     ViewState = "closed"
)

// ViewStatus reports committed rows and encoded bytes. PendingKeys counts
// distinct keys, including work in flight. QueueHighWater is its lifetime
// maximum. PendingBytes includes queued, in-flight and staged repair frames. ResyncCount
// counts successful replacements, excluding initial load and failed attempts.
// LastError retains the latest gap or failure after a successful recovery.
type ViewStatus struct {
	State                        ViewState
	Generation, ResyncCount      uint64
	PendingBytes, QueueHighWater int
	Entries, Bytes, PendingKeys  int
	LastError                    error
}

// ViewOption configures a read-only continuous view.
type ViewOption func(*viewOptions)
type viewMode struct {
	server   *serverProjection
	keysOnly bool
	project  func(context.Context, []byte) ([]byte, error)
}

type viewOptions struct {
	viewMode
	entries, bytes, dirty, buffer, attempts int
	recoveryTimeout, verification           time.Duration
}

// WithViewVerification requests periodic comparison with a full filtered
// query. A mismatch on a quiet view triggers a rebuild. Zero (the default)
// disables verification. This is best effort and adds server traffic.
func WithViewVerification(interval time.Duration) ViewOption {
	return func(o *viewOptions) { o.verification = interval }
}

// WithViewRecovery sets a single timeout and a maximum number of attempts
// for rebuilding after each detected gap. Defaults are 30s and five attempts.
func WithViewRecovery(timeout time.Duration, attempts int) ViewOption {
	return func(o *viewOptions) { o.recoveryTimeout, o.attempts = timeout, attempts }
}

// WithViewBufferBytes bounds queued events, in-flight changes and staged live
// repairs together. The default is 8 MiB.
func WithViewBufferBytes(n int) ViewOption { return func(o *viewOptions) { o.buffer = n } }

// WithViewCapacity bounds the number of matching entries and their combined
// serialized key/value bytes. Defaults are 10,000 entries and 64 MiB.
func WithViewCapacity(entries, bytes int) ViewOption {
	return func(o *viewOptions) { o.entries, o.bytes = entries, bytes }
}

// WithViewDirtyKeys limits distinct pending keys, including keys being
// reconciled. The default is 1,024.
func WithViewDirtyKeys(n int) ViewOption { return func(o *viewOptions) { o.dirty = n } }

type viewImage struct {
	rows  map[string]string
	bytes int
}

// ContinuousQueryCache is a read-only local view over a NamedMap or
// NamedCache. Call Close when finished. Closing a view never releases its
// source. Changes are asynchronous and reads are not linearizable.
type ContinuousQueryCache[K comparable, V any] struct {
	source    NamedMap[K, V]
	bc        *baseClient[K, V]
	options   viewOptions
	predicate *viewPredicate
	life      context.Context
	stop      context.CancelCauseFunc
	done      chan struct{}

	mu       sync.Mutex
	readOnly bool // permanent write restriction shared by all writer aliases
	changed  chan struct{}
	status   ViewStatus
	image    viewImage
	active   *viewGeneration[K, V]
	watchers map[*viewWatch]struct{}
	indexes  map[*viewIndex]struct{}
}

// Keep one frozen frame for the scan and use its root in every nested
// restriction and subscription, independent of later caller mutations.
type viewPredicate struct {
	filters.Filter
	ctl.Frozen
	frame        []byte
	selectedKeys encodedKeySet // only for AggregateViewKeys
}

func (p *viewPredicate) MarshalJSON() ([]byte, error) { return p.frame[1:], nil }

// Freeze once so callbacks, later chunks and recovery cannot observe
// mutations of the caller's filter operands or change collection order.
func (s *Session) freezePredicate(predicate filters.Filter) (*viewPredicate, error) {
	frame, err := s.serializeControl(predicate)
	if err != nil {
		return nil, err
	}
	return &viewPredicate{Frozen: ctl.Frozen(frame[1:]), frame: frame}, nil
}

// NewContinuousQueryCache subscribes before scanning the backing service,
// then waits for a complete, reconciled image. The caller's context bounds
// initialization only. The source and its session remain caller-owned.
func NewContinuousQueryCache[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, options ...ViewOption) (*ContinuousQueryCache[K, V], error) {
	return newContinuousQueryCache(ctx, source, predicate, viewMode{}, options...)
}

func newContinuousQueryCache[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, mode viewMode, options ...ViewOption) (*ContinuousQueryCache[K, V], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.New("a view requires a source")
	}
	if !filters.IsViewPredicate(predicate) {
		return nil, fmt.Errorf("unsupported view predicate %T", predicate)
	}
	opt := viewOptions{viewMode: mode, entries: 10000, bytes: 64 << 20, dirty: 1024, buffer: 8 << 20, recoveryTimeout: 30 * time.Second, attempts: 5}
	for _, option := range options {
		if option == nil {
			return nil, errors.New("nil view option")
		}
		option(&opt)
	}
	if opt.verification < 0 {
		return nil, errors.New("view verification interval cannot be negative")
	}
	if opt.entries < 1 || opt.bytes < 1 || opt.dirty < 1 || opt.buffer < 1 || opt.recoveryTimeout <= 0 || opt.attempts < 1 {
		return nil, errors.New("view limits must be positive")
	}
	bc := source.getBaseClient()
	if bc.extend != nil {
		return nil, ErrUnsupportedOperation
	}
	frozen, err := bc.session.freezePredicate(predicate)
	if err != nil {
		return nil, err
	}
	if opt.server != nil {
		if err = opt.server.freeze(bc.session, frozen, opt); err != nil {
			return nil, err
		}
	}
	return openFrozenView(ctx, source, frozen, opt, 0)
}

func openFrozenView[K comparable, V any](ctx context.Context, source NamedMap[K, V], frozen *viewPredicate, opt viewOptions, previous uint64) (*ContinuousQueryCache[K, V], error) {
	life, stop := context.WithCancelCause(context.Background())
	c := &ContinuousQueryCache[K, V]{
		source: source, bc: source.getBaseClient(), options: opt,
		predicate: frozen,
		life:      life, stop: stop,
		done: make(chan struct{}), changed: make(chan struct{}),
		status: ViewStatus{State: ViewStarting, Generation: previous},
	}
	go c.run(ctx)
	if err := c.WaitReady(ctx); err != nil {
		c.terminate(ViewClosed, err)
		if ctx.Err() == nil {
			<-c.done
		}
		return nil, err
	}
	return c, nil
}

func (c *ContinuousQueryCache[K, V]) signalLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *ContinuousQueryCache[K, V]) terminate(state ViewState, cause error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.terminateLocked(state, cause)
}

func (c *ContinuousQueryCache[K, V]) terminateLocked(state ViewState, cause error) {
	if c.status.State == ViewClosed || c.status.State == ViewFailed {
		return
	}
	c.status.State, c.status.LastError = state, cause
	c.active = nil
	c.image = viewImage{}
	for w := range c.watchers {
		w.clear()
		w.signal()
		w.delivery().signal()
	}
	c.dropIndexesLocked(c.readErrorLocked())
	c.stop(cause)
	c.signalLocked()
}

// Close stops all view activity and waits for its subscriptions to detach.
// It can be called repeatedly or concurrently.
func (c *ContinuousQueryCache[K, V]) Close() {
	c.terminate(ViewClosed, ErrViewClosed)
	<-c.done
}

// Status returns the current state and local counts without contacting the server.
func (c *ContinuousQueryCache[K, V]) Status() ViewStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.status
	s.Entries, s.Bytes = len(c.image.rows), c.image.bytes
	if c.active != nil {
		s.PendingKeys, s.PendingBytes = c.active.pending, c.active.pendingBytes
	}
	return s
}

func (c *ContinuousQueryCache[K, V]) readErrorLocked() error {
	switch c.status.State {
	case ViewReady:
		return nil
	case ViewClosed:
		if c.status.LastError == ErrViewClosed {
			return ErrViewClosed
		}
		return errors.Join(ErrViewClosed, c.status.LastError)
	default:
		return errors.Join(ErrViewUnavailable, c.status.LastError)
	}
}

// WaitReady waits for a complete image, a terminal error or ctx cancellation.
func (c *ContinuousQueryCache[K, V]) WaitReady(ctx context.Context) error {
	for {
		c.mu.Lock()
		state, changed, err := c.status.State, c.changed, c.readErrorLocked()
		c.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if state != ViewStarting && state != ViewRecovering {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// Size returns the number of locally visible rows.
func (c *ContinuousQueryCache[K, V]) Size() (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.image.rows), c.readErrorLocked()
}

func (c *ContinuousQueryCache[K, V]) lookup(key K) (string, bool, error) {
	k, err := c.bc.keySerializer.Serialize(key)
	if err != nil {
		return "", false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err = c.readErrorLocked(); err != nil {
		return "", false, err
	}
	value, present := c.image.rows[string(k)]
	return value, present, nil
}

// ContainsKey reports local membership, including a present null.
func (c *ContinuousQueryCache[K, V]) ContainsKey(key K) (bool, error) {
	_, present, err := c.lookup(key)
	return present, err
}

func (c *ContinuousQueryCache[K, V]) decode(frame string) (V, error) {
	var zero V
	v, err := c.bc.valueSerializer.Deserialize([]byte(frame))
	if v == nil || err != nil {
		return zero, err
	}
	return *v, nil
}

// Lookup returns a detached local value and membership from one committed
// image. A mapped null returns (nil, true, nil). No source read is made.
func (c *ContinuousQueryCache[K, V]) Lookup(key K) (*V, bool, error) {
	frame, present, err := c.lookup(key)
	if err != nil || !present {
		return nil, false, err
	}
	value, err := c.bc.valueSerializer.Deserialize([]byte(frame))
	if err != nil {
		return nil, false, err
	}
	return value, true, nil
}

// Get returns a detached value and an explicit membership flag.
// A mapped null yields the zero value of V. Use [ContinuousQueryCache.Lookup]
// to distinguish these values.
func (c *ContinuousQueryCache[K, V]) Get(key K) (V, bool, error) {
	v, ok, err := c.Lookup(key)
	if v == nil {
		var zero V
		return zero, ok, err
	}
	return *v, ok, err
}

// NullableSnapshot returns one detached local image. A present key may have
// a nil pointer. Test map membership to distinguish that key from a miss.
func (c *ContinuousQueryCache[K, V]) NullableSnapshot() (map[K]*V, error) {
	return viewSnapshot(c, func(frame string) (*V, error) {
		return c.bc.valueSerializer.Deserialize([]byte(frame))
	})
}

// Snapshot returns a detached copy of one committed local image. Nulls
// become zero values. Use NullableSnapshot to retain them.
func (c *ContinuousQueryCache[K, V]) Snapshot() (map[K]V, error) {
	return viewSnapshot(c, c.decode)
}

func viewSnapshot[K comparable, V, T any](c *ContinuousQueryCache[K, V], decode func(string) (T, error)) (map[K]T, error) {
	c.mu.Lock()
	err := c.readErrorLocked()
	rows := maps.Clone(c.image.rows)
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	result := make(map[K]T, len(rows))
	for k, v := range rows {
		key, err := c.bc.valueKey(k)
		if err != nil {
			return nil, err
		}
		value, err := decode(v)
		if err != nil {
			return nil, err
		}
		result[key] = value
	}
	return result, nil
}
