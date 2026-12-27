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
	"maps"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// Only the worker writes the private image. Receivers record keys under
// the publication lock, including events ahead of either acknowledgement.
type viewGeneration[K comparable, V any] struct {
	view                  *ContinuousQueryCache[K, V]
	stream                viewStream[K, V]
	wake                  chan struct{}
	dirty, flight         map[string]struct{}
	pending, pendingBytes int
}

func (c *ContinuousQueryCache[K, V]) run(initial context.Context) {
	defer close(c.done)
	lifecycle := NewMapLifecycleListener[K, V]().
		OnReleased(func(MapLifecycleEvent[K, V]) { c.terminate(ViewClosed, ErrReleased) }).
		OnDestroyed(func(MapLifecycleEvent[K, V]) { c.terminate(ViewClosed, ErrDestroyed) })
	closed := NewSessionLifecycleListener().OnClosed(func(SessionLifecycleEvent) { c.terminate(ViewClosed, ErrClosed) })
	c.source.AddLifecycleListener(lifecycle)
	defer c.source.RemoveLifecycleListener(lifecycle)
	c.bc.session.AddSessionLifecycleListener(closed)
	defer c.bc.session.RemoveSessionLifecycleListener(closed)
	if c.bc.session.IsClosed() {
		c.terminate(ViewClosed, ErrClosed)
		return
	}
	if c.bc.released.Load() || c.bc.destroyed.Load() {
		c.terminate(ViewClosed, ErrReleased)
		return
	}

	g := &viewGeneration[K, V]{view: c, wake: make(chan struct{}, 1), dirty: make(map[string]struct{})}
	g.stream.bc = c.bc
	for i := range g.stream.groups {
		g.stream.groups[i].filterID = nextFilterID()
	}
	c.mu.Lock()
	if c.life.Err() != nil {
		c.mu.Unlock()
		return
	}
	c.active = g
	c.status.Generation++
	c.mu.Unlock()
	defer g.stream.close()
	if err := g.bootstrap(initial); err != nil {
		c.terminate(ViewFailed, err)
		return
	}
	for {
		select {
		case <-c.life.Done():
			return
		case <-g.wake:
			if err := g.refresh(); err != nil {
				c.terminate(ViewFailed, err)
				return
			}
		}
	}
}

func (g *viewGeneration[K, V]) bootstrap(parent context.Context) error {
	c := g.view
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(c.life, cancel)
	defer stop()
	ctx, timeout := c.bc.session.ensureContext(ctx)
	if timeout != nil {
		defer timeout()
	}
	o := &viewObserver{event: g.event, lost: g.lost, lifecycle: g.lifecycle}
	if err := g.stream.open(ctx, c.source, o); err != nil {
		return err
	}
	if err := g.stream.subscribe(ctx, c.predicate); err != nil {
		return err
	}
	stage := viewImage{rows: make(map[string]string)}
	err := g.stream.query(ctx, c.predicate.frame, func(k, v []byte) error {
		return g.collect(&stage, nil, k, v)
	})
	if err != nil {
		return err
	}
	return g.reconcile(ctx, stage)
}

func (g *viewGeneration[K, V]) lifecycle(event MapLifecycleEventType) {
	if event == Destroyed {
		g.view.terminate(ViewClosed, ErrDestroyed)
		return
	}
	g.lost(errors.New("view source truncated"))
}

func (g *viewGeneration[K, V]) lost(err error) {
	if g.view.bc.session.IsClosed() {
		g.view.terminate(ViewClosed, ErrClosed)
		return
	}
	g.view.terminate(ViewFailed, err)
}

func (g *viewGeneration[K, V]) event(ids []int64, _ int32, key, _ []byte) {
	if len(key) == 0 {
		g.lost(errors.New("missing view event key"))
		return
	}
	for _, id := range ids {
		if id == g.stream.groups[0].filterID || id == g.stream.groups[1].filterID {
			g.mark(string(key))
			return
		}
	}
}

func (g *viewGeneration[K, V]) mark(key string) {
	c := g.view
	c.mu.Lock()
	if c.active != g {
		c.mu.Unlock()
		return
	}
	if _, ok := g.dirty[key]; !ok {
		if _, busy := g.flight[key]; !busy {
			if g.pending >= c.options.dirty || len(key) > c.options.bytes-g.pendingBytes {
				c.mu.Unlock()
				g.lost(fmt.Errorf("%w: dirty keys", ErrViewCapacity))
				return
			}
			g.pending++
			g.pendingBytes += len(key)
		}
		g.dirty[key] = struct{}{}
	}
	c.mu.Unlock()
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

func (g *viewGeneration[K, V]) refresh() error {
	c := g.view
	c.mu.Lock()
	if c.active != g || len(g.dirty) == 0 {
		c.mu.Unlock()
		return nil
	}
	stage := viewImage{rows: maps.Clone(c.image.rows), bytes: c.image.bytes}
	c.mu.Unlock()
	ctx, cancel := c.bc.session.ensureContext(c.life)
	if cancel != nil {
		defer cancel()
	}
	return g.reconcile(ctx, stage)
}

func (g *viewGeneration[K, V]) reconcile(ctx context.Context, stage viewImage) error {
	c := g.view
	for {
		c.mu.Lock()
		if c.active != g || ctx.Err() != nil {
			c.mu.Unlock()
			return ctx.Err()
		}
		for k := range g.flight {
			if _, again := g.dirty[k]; !again {
				g.pending--
				g.pendingBytes -= len(k)
			}
		}
		g.flight = nil
		if len(g.dirty) == 0 {
			c.image = stage
			c.status.State = ViewReady
			c.signalLocked()
			c.mu.Unlock()
			return nil
		}
		g.flight, g.dirty = g.dirty, make(map[string]struct{})
		c.mu.Unlock()
		if err := g.repair(ctx, &stage); err != nil {
			return err
		}
	}
}

func (bc *baseClient[K, V]) valueKey(raw string) (K, error) {
	var zero K
	key, err := bc.keySerializer.Deserialize([]byte(raw))
	if err != nil {
		return zero, err
	}
	if key == nil || !reflect.ValueOf(*key).Comparable() {
		return zero, errors.New("invalid view key")
	}
	return *key, nil
}

func (bc *baseClient[K, V]) viewKey(raw string) (K, string, error) {
	k, err := bc.valueKey(raw)
	if err != nil {
		return k, "", err
	}
	// POF keys have already been checked for exact wire identity. Java
	// and Go can use different escape sequences for the same JSON key.
	if bc.format == "pof" {
		return k, raw, nil
	}
	frame, err := bc.keySerializer.Serialize(k)
	if err != nil {
		return k, "", err
	}
	roundTrip, err := bc.valueKey(string(frame))
	if err != nil || k != roundTrip {
		return k, "", fmt.Errorf("unstable JSON view key %T", k)
	}
	return k, string(frame), nil
}

func (g *viewGeneration[K, V]) collect(stage *viewImage, want map[string]K, rawKey, rawValue []byte) error {
	c := g.view
	_, k, err := c.bc.viewKey(string(rawKey))
	if err != nil {
		return err
	}
	if want != nil {
		if _, ok := want[k]; !ok {
			return nil
		}
	}
	if len(rawValue) == 0 {
		return errors.New("missing view entry value")
	}
	if _, exists := stage.rows[k]; exists {
		return errors.New("duplicate view key")
	}
	if len(stage.rows) >= c.options.entries || len(k)+len(rawValue) > c.options.bytes-stage.bytes {
		return fmt.Errorf("%w: matching entries", ErrViewCapacity)
	}
	if _, err := c.bc.valueSerializer.Deserialize(rawValue); err != nil {
		return err
	}
	stage.rows[k] = string(rawValue)
	stage.bytes += len(k) + len(rawValue)
	return nil
}

func (g *viewGeneration[K, V]) repair(ctx context.Context, stage *viewImage) error {
	c := g.view
	keys := make([]K, 0, len(g.flight))
	for raw := range g.flight {
		k, err := c.bc.valueKey(raw)
		if err != nil {
			return err
		}
		keys = append(keys, k)
	}
	want, unique, restrict, err := c.bc.reconciliationKeys(ctx, keys)
	if err != nil {
		return err
	}
	// Remove only from staging. A partial batch never changes membership
	// in the published image. Re-dirtied keys must pass through again.
	for k := range want {
		if old, ok := stage.rows[k]; ok {
			delete(stage.rows, k)
			stage.bytes -= len(k) + len(old)
		}
	}
	collect := func(k, v []byte) error { return g.collect(stage, want, k, v) }
	if !restrict {
		return g.stream.query(ctx, c.predicate.frame, collect)
	}
	for len(unique) > 0 {
		n := min(len(unique), 256)
		frame, err := c.bc.session.serializeControl(filters.InKeySet(c.predicate, unique[:n]...))
		if err != nil {
			return err
		}
		if err = g.stream.query(ctx, frame, collect); err != nil {
			return err
		}
		unique = unique[n:]
	}
	return nil
}
