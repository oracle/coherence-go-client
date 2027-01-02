/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"iter"
)

// ViewChangeKind describes a change to a local image.
type ViewChangeKind string

const (
	// ViewInsert includes rows in an initial or replacement image.
	ViewInsert ViewChangeKind = "insert"
	// ViewUpdate indicates that the stored value frame changed.
	ViewUpdate ViewChangeKind = "update"
	// ViewDelete includes rows leaving the predicate.
	ViewDelete ViewChangeKind = "delete"
	// ViewReset withdraws the prior image after a gap.
	ViewReset ViewChangeKind = "reset"
	// ViewSynchronized marks the end of a complete image.
	ViewSynchronized ViewChangeKind = "synchronized"
)

// ViewChange describes a committed membership or value change. Inserts
// have a new value, deletes an old value, and updates both. A nil pointer
// on a present side denotes null. Key sets omit both values. Reset and
// synchronization markers have no key or values.
type ViewChange[K comparable, V any] struct {
	Kind               ViewChangeKind
	Generation         uint64
	Key                K
	OldValue, NewValue *V
}

// Changes subscribes when iteration starts. It emits the current image as
// inserts, ViewSynchronized, and then local changes. After a gap discard
// the old image on ViewReset. Wait for ViewSynchronized before using the
// replacement. Updates may coalesce. This is not a durable event log.
//
// maxPending bounds the queued changes including markers, and maxBytes
// bounds their total serialized key, old and new value bytes. Allow space
// for a complete image plus its marker. Overflow fails only this consumer
// with ErrViewCapacity. Break or cancel ctx to unsubscribe.
func (c *ContinuousQueryCache[K, V]) Changes(ctx context.Context, maxPending, maxBytes int) iter.Seq2[ViewChange[K, V], error] {
	return watchView(ctx, c, c.bc.valueSerializer, maxPending, maxBytes, nil, nil)
}

// Changes follows [ContinuousQueryCache.Changes] using only projected values.
// Changes to the source that leave the projection unchanged are omitted.
func (s *ProjectedQueryCache[K, V, E]) Changes(ctx context.Context, maxPending, maxBytes int) iter.Seq2[ViewChange[K, E], error] {
	return watchView(ctx, s.view, s.codec, maxPending, maxBytes, nil, nil)
}

// Changes follows [ContinuousQueryCache.Changes] for membership only.
// No values are requested or decoded.
func (s *ContinuousKeySet[K, V]) Changes(ctx context.Context, maxPending, maxBytes int) iter.Seq2[ViewChange[K, struct{}], error] {
	return watchView[K, V, struct{}](ctx, s.view, nil, maxPending, maxBytes, nil, nil)
}

// Frames in the queue refer to immutable strings. No serialization or
// application code runs under the publication lock.
type viewNotice struct {
	kind          ViewChangeKind
	generation    uint64
	key, old, new string
}

func (n viewNotice) size() int { return len(n.key) + len(n.old) + len(n.new) }

type viewWatch struct {
	selected             *viewWatch         // optional delivery queue, same view lock
	cancel               context.CancelFunc // current predicate, cancelled by withdrawal
	key                  string             // empty means all keys
	limit, budget, bytes int
	queue                []viewNotice
	err                  error
	wake                 chan struct{}
}

func (w *viewWatch) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *viewWatch) push(n viewNotice) {
	if w.key != "" && n.key != "" && n.key != w.key {
		return
	}
	if w.err != nil {
		return
	}
	if len(w.queue) >= w.limit || n.size() > w.budget-w.bytes {
		w.fail(ErrViewCapacity)
		return
	} else {
		w.bytes += n.size()
		w.queue = append(w.queue, n)
	}
	w.signal()
}

func (w *viewWatch) image(rows map[string]string, gen uint64) {
	for k, v := range rows {
		w.push(viewNotice{kind: ViewInsert, generation: gen, key: k, new: v})
		if w.err != nil {
			return
		}
	}
	w.push(viewNotice{kind: ViewSynchronized, generation: gen})
}

func (c *ContinuousQueryCache[K, V]) notifyLocked(key, newValue string, exists bool) {
	if len(c.watchers) == 0 {
		return
	}
	old, had := c.image.rows[key]
	if had == exists && old == newValue {
		return
	}
	kind := ViewUpdate
	if !had {
		kind = ViewInsert
	} else if !exists {
		kind = ViewDelete
	}
	for w := range c.watchers {
		w.push(viewNotice{kind: kind, generation: c.status.Generation, key: key, old: old, new: newValue})
	}
}

func (c *ContinuousQueryCache[K, V]) nextNotice(ctx context.Context, w *viewWatch) (viewNotice, error) {
	for {
		c.mu.Lock()
		err := w.err
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		} else if err == nil && (c.status.State == ViewClosed || c.status.State == ViewFailed) {
			err = c.readErrorLocked()
		}
		if err != nil {
			c.mu.Unlock()
			return viewNotice{}, err
		}
		if len(w.queue) > 0 {
			n := w.queue[0]
			w.queue[0] = viewNotice{}
			w.queue = w.queue[1:]
			w.bytes -= n.size()
			c.mu.Unlock()
			return n, nil
		}
		c.mu.Unlock()
		select {
		case <-w.wake:
		case <-ctx.Done():
		}
	}
}

func decodeNotice[K comparable, E any](n viewNotice, decode func(string) (K, error), codec Serializer[E]) (event ViewChange[K, E], err error) {
	event.Kind, event.Generation = n.kind, n.generation
	if n.key == "" {
		return event, nil
	}
	event.Key, err = decode(n.key)
	if err == nil && n.old != "" {
		event.OldValue, err = codec.Deserialize([]byte(n.old))
	}
	if err == nil && n.new != "" {
		event.NewValue, err = codec.Deserialize([]byte(n.new))
	}
	return event, err
}

func watchView[K comparable, V, E any](ctx context.Context, c *ContinuousQueryCache[K, V], codec Serializer[E], limit, budget int, key *K, match func(K, *E) bool) iter.Seq2[ViewChange[K, E], error] {
	return func(yield func(ViewChange[K, E], error) bool) {
		var zero ViewChange[K, E]
		if err := context.Cause(ctx); err != nil {
			yield(zero, err)
			return
		}
		if limit < 1 || budget < 1 {
			yield(zero, errors.New("view change limits must be positive"))
			return
		}
		w := &viewWatch{limit: limit, budget: budget, wake: make(chan struct{}, 1)}
		if key != nil {
			frame, err := c.bc.keySerializer.Serialize(*key)
			if err != nil {
				yield(zero, err)
				return
			}
			w.key = string(frame)
		}
		defer c.attachWatch(ctx, w)()
		deliverNotices(ctx, c, codec, w, match, yield)
	}
}

func (c *ContinuousQueryCache[K, V]) attachWatch(ctx context.Context, w *viewWatch) func() {
	c.mu.Lock()
	if c.watchers == nil {
		c.watchers = make(map[*viewWatch]struct{})
	}
	c.watchers[w] = struct{}{}
	if c.status.State == ViewReady {
		w.image(c.image.rows, c.status.Generation)
	}
	c.mu.Unlock()
	detach := func() {
		c.mu.Lock()
		delete(c.watchers, w)
		w.clear()
		c.mu.Unlock()
	}
	// Cancellation also frees pending frames if the caller is paused
	// inside a callback and has not returned control to the iterator.
	stop := context.AfterFunc(ctx, detach)
	return func() { stop(); detach() }

}

func deliverNotices[K comparable, V, E any](ctx context.Context, c *ContinuousQueryCache[K, V], codec Serializer[E], w *viewWatch, match func(K, *E) bool, yield func(ViewChange[K, E], error) bool) {
	var zero ViewChange[K, E]
	for {
		n, err := c.nextNotice(ctx, w)
		if err != nil {
			yield(zero, err)
			return
		}
		if match != nil && n.key != "" {
			var selected bool
			n, selected, err = selectNotice(n, c.bc.valueKey, codec, func(k K, v *E) (bool, error) { return match(k, v), nil })
			if err == nil && !selected {
				continue
			}
		}
		var event ViewChange[K, E]
		if err == nil {
			event, err = decodeNotice(n, c.bc.valueKey, codec)
		}
		// A decoder may block. A reset or closure during decoding
		// invalidates even the item already removed from the queue.
		c.mu.Lock()
		stale := n.kind != ViewReset && (c.status.State != ViewReady || c.status.Generation != n.generation)
		c.mu.Unlock()
		if stale {
			continue
		}
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		if err != nil {
			yield(zero, err)
			return
		}
		if event.Kind == ViewReset {
			c.bc.session.withdrawFronts(true)
		}
		if !yield(event, nil) {
			return
		}
	}
}
