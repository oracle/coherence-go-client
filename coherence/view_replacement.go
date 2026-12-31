/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import "context"

// ToKeys builds a fresh keys-only view with the same source, frozen predicate
// and limits. Success closes this handle and retires its changes and indexes.
// The caller owns the returned handle. On failure a healthy original stays live.
func (c *ContinuousQueryCache[K, V]) ToKeys(ctx context.Context) (*ContinuousKeySet[K, V], error) {
	next, err := c.replaceMode(ctx, true)
	if err != nil {
		return nil, err
	}
	return &ContinuousKeySet[K, V]{view: next}, nil
}

// ToValues loads a fresh full image. The existing resident limits now include
// value bytes. Success closes this keys-only handle. The caller owns the new view.
func (s *ContinuousKeySet[K, V]) ToValues(ctx context.Context) (*ContinuousQueryCache[K, V], error) {
	return s.view.replaceMode(ctx, false)
}

func (c *ContinuousQueryCache[K, V]) replaceMode(ctx context.Context, keysOnly bool) (*ContinuousQueryCache[K, V], error) {
	g, err := c.admitSource(ctx)
	if err != nil {
		return nil, err
	}
	// Construction owns a separate lifecycle, stream, subscriptions and budget.
	// Bind only its bootstrap to the old generation. Do not hold a view lock
	// while waiting for server acknowledgements, a scan or application codecs.
	init, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(g.ctx, cancel)
	defer stop()
	opt := c.options
	opt.viewMode = viewMode{keysOnly: keysOnly}
	next, err := openFrozenView(init, c.source, c.predicate, opt, c.Status().Generation)
	if err != nil {
		c.mu.Lock()
		stateErr := c.replacementErrorLocked(ctx, g)
		c.mu.Unlock()
		if stateErr != nil {
			return nil, stateErr
		}
		return nil, err
	}
	if err = c.handover(ctx, g, next); err != nil {
		next.Close()
		return nil, err
	}
	<-c.done
	return next, nil
}

func (c *ContinuousQueryCache[K, V]) replacementErrorLocked(ctx context.Context, g *viewGeneration[K, V]) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := c.readErrorLocked(); err != nil {
		return err
	}
	if c.active != g {
		return ErrViewUnavailable
	}
	return nil
}

// Only this goroutine can see the candidate. Check both images in one
// critical section so a gap, close or competing replacement wins exactly once.
func (c *ContinuousQueryCache[K, V]) handover(ctx context.Context, g *viewGeneration[K, V], next *ContinuousQueryCache[K, V]) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	next.mu.Lock()
	defer next.mu.Unlock()
	if err := c.replacementErrorLocked(ctx, g); err != nil {
		return err
	}
	if err := next.readErrorLocked(); err != nil {
		return err
	}
	c.terminateLocked(ViewClosed, ErrViewClosed)
	return nil
}
