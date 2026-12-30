/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"iter"
)

// SelectionLimits bounds two queues of immutable view changes. MaxStaged
// and MaxStagedBytes apply before filtering, including full image replay.
// MaxPending and MaxBytes apply to selected changes only. Both count
// markers as items and charge the encoded key and present value frames.
// All limits must be positive.
type SelectionLimits struct {
	MaxStaged, MaxStagedBytes int
	MaxPending, MaxBytes      int
}

// ChangesSelected runs match serially on an independent worker over
// detached committed values, including nil for mapped nulls. It charges
// only matching transitions to the delivery queue. Changes crossing the
// predicate become inserts or deletes. A predicate error or overflow in
// either queue fails only this subscription. A reset discards both queues.
//
// Respect the predicate context. Withdrawal, cancellation and early stop
// cancel the current evaluation. A nil predicate selects every row.
func (c *ContinuousQueryCache[K, V]) ChangesSelected(ctx context.Context, match func(context.Context, K, *V) (bool, error), limits SelectionLimits) iter.Seq2[ViewChange[K, V], error] {
	return selectedChanges(ctx, c, c.bc.valueSerializer, match, limits)
}

// ChangesSelected filters detached projected values before delivery.
func (s *ProjectedQueryCache[K, V, E]) ChangesSelected(ctx context.Context, match func(context.Context, K, *E) (bool, error), limits SelectionLimits) iter.Seq2[ViewChange[K, E], error] {
	return selectedChanges(ctx, s.view, s.codec, match, limits)
}

// ChangesSelected filters membership by key without loading source values.
func (s *ContinuousKeySet[K, V]) ChangesSelected(ctx context.Context, match func(context.Context, K) (bool, error), limits SelectionLimits) iter.Seq2[ViewChange[K, struct{}], error] {
	return selectedChanges(ctx, s.view, nil, func(ctx context.Context, k K, _ *struct{}) (bool, error) {
		if match == nil {
			return true, nil
		}
		return match(ctx, k)
	}, limits)
}

func (w *viewWatch) delivery() *viewWatch {
	if w.selected != nil {
		return w.selected
	}
	return w
}

// Called under the view lock. A worker outside the lock may still own a
// detached notice. It rechecks generation and subscription before enqueue.
func (w *viewWatch) clear() {
	if w.cancel != nil {
		w.cancel()
		w.cancel = nil
	}
	w.queue = nil
	w.bytes = 0
	if w.selected != nil {
		w.selected.clear()
	}
}

func (w *viewWatch) fail(err error) {
	w.clear()
	w.err = err
	w.signal()
	if w.selected != nil {
		w.selected.err = err
		w.selected.signal()
	}
}

func selectedChanges[K comparable, V, E any](ctx context.Context, c *ContinuousQueryCache[K, V], codec Serializer[E], match func(context.Context, K, *E) (bool, error), limits SelectionLimits) iter.Seq2[ViewChange[K, E], error] {
	return func(yield func(ViewChange[K, E], error) bool) {
		var zero ViewChange[K, E]
		if err := context.Cause(ctx); err != nil {
			yield(zero, err)
			return
		}
		if limits.MaxStaged < 1 || limits.MaxStagedBytes < 1 || limits.MaxPending < 1 || limits.MaxBytes < 1 {
			yield(zero, errors.New("selection limits must be positive"))
			return
		}
		out := &viewWatch{limit: limits.MaxPending, budget: limits.MaxBytes, wake: make(chan struct{}, 1)}
		w := &viewWatch{limit: limits.MaxStaged, budget: limits.MaxStagedBytes, wake: make(chan struct{}, 1), selected: out}
		worker, stop := context.WithCancel(ctx)
		defer c.attachWatch(worker, w)()
		defer stop()
		go filterChanges(worker, c, codec, match, w)
		deliverNotices(ctx, c, codec, out, nil, yield)
	}
}

func filterChanges[K comparable, V, E any](ctx context.Context, c *ContinuousQueryCache[K, V], codec Serializer[E], match func(context.Context, K, *E) (bool, error), w *viewWatch) {
	for {
		n, err := c.nextNotice(ctx, w)
		if err != nil {
			return
		}
		c.mu.Lock()
		if ctx.Err() != nil || w.err != nil {
			c.mu.Unlock()
			return
		}
		if c.status.Generation != n.generation || c.status.State != ViewReady {
			c.mu.Unlock()
			continue
		}
		selected := true
		if match != nil && n.key != "" {
			sub, cancel := context.WithCancel(ctx)
			w.cancel = cancel
			c.mu.Unlock()
			n, selected, err = filterNotice(sub, n, c.bc.valueKey, codec, match)
			c.mu.Lock()
			withdrawn := sub.Err() != nil
			cancel()
			w.cancel = nil
			if withdrawn {
				c.mu.Unlock()
				continue
			}
		}
		if err == nil && selected {
			w.selected.push(n)
			err = w.selected.err
		}
		if err != nil {
			w.fail(err)
			delete(c.watchers, w)
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
	}
}

func filterNotice[K comparable, E any](ctx context.Context, n viewNotice, decode func(string) (K, error), codec Serializer[E], match func(context.Context, K, *E) (bool, error)) (result viewNotice, selected bool, err error) {
	// A predicate runs on our worker, outside the caller's panic boundary.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("view selection panic: %v", p)
		}
	}()
	return selectNotice(n, decode, codec, func(k K, v *E) (bool, error) {
		if err := context.Cause(ctx); err != nil {
			return false, err
		}
		return match(ctx, k, v)
	})
}
