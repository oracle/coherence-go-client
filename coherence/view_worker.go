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
	"io"
	"reflect"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Only the worker writes the private image. Receivers record keys under
// the publication lock, including events ahead of either acknowledgement.
type viewGeneration[K comparable, V any] struct {
	view                               *ContinuousQueryCache[K, V]
	stream                             viewStream[K, V]
	wake                               chan struct{}
	ctx                                context.Context
	cancel                             context.CancelCauseFunc
	dirty, flight                      map[string]viewChange
	pending, pendingBytes, stagedBytes int
	published                          bool // worker only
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

	ctx, cancel := c.bc.session.ensureContext(initial)
	g, err := c.initialize(ctx, false)
	if cancel != nil {
		cancel()
	}
	for err == nil {
		g.maintain()
		if c.life.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(c.life, c.options.recoveryTimeout)
		g, err = c.initialize(ctx, true)
		cancel()
	}
	c.terminate(ViewFailed, err)
}

// Each attempt gets a new stream, listener IDs, staging area and cancellation
// scope. Registration and every query share the same overall deadline.
func (c *ContinuousQueryCache[K, V]) initialize(ctx context.Context, recovery bool) (*viewGeneration[K, V], error) {
	var last error
	for attempt := 0; attempt < c.options.attempts; attempt++ {
		// After an abrupt v0 disconnect, the old proxy may still be
		// removing the same filters. Back off even on the first restore.
		if attempt > 0 || (recovery && c.bc.getProtocolVersion() == 0) {
			select {
			case <-ctx.Done():
				return nil, errors.Join(ctx.Err(), last)
			case <-c.life.Done():
				return nil, context.Cause(c.life)
			case <-time.After(100 * time.Millisecond << min(attempt, 4)):
			}
		}
		if ctx.Err() != nil {
			return nil, errors.Join(ctx.Err(), last)
		}
		g := c.startGeneration()
		if g == nil {
			return nil, context.Cause(c.life)
		}
		err := g.bootstrap(ctx, recovery)
		if err == nil {
			return g, nil
		}
		// During construction propagate rejection and bad data directly.
		// A stream lost mid-scan can still restart within the caller's deadline.
		interrupted := g.ctx.Err() != nil || status.Code(err) == codes.Unavailable || errors.Is(err, io.EOF)
		g.lost(err)
		last = context.Cause(g.ctx)
		g.stream.close()
		if c.life.Err() != nil || (!recovery && (!interrupted || errors.Is(last, ErrViewCapacity))) || errors.Is(last, errImageCapacity) {
			break
		}
	}
	return nil, last
}

func (c *ContinuousQueryCache[K, V]) startGeneration() *viewGeneration[K, V] {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.life.Err() != nil {
		return nil
	}
	g := &viewGeneration[K, V]{view: c, wake: make(chan struct{}, 1), dirty: make(map[string]viewChange)}
	g.ctx, g.cancel = context.WithCancelCause(c.life)
	g.stream.bc = c.bc
	g.stream.keysOnly = c.options.keysOnly
	g.stream.server = c.options.server
	for i := range g.stream.groups {
		g.stream.groups[i].filterID = nextFilterID()
	}
	c.active = g
	c.status.Generation++
	return g
}

func (g *viewGeneration[K, V]) maintain() {
	defer g.stream.close()
	var verify <-chan time.Time
	if interval := g.view.options.verification; interval > 0 {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		verify = ticker.C
	}
	for {
		var err error
		select {
		case <-g.ctx.Done():
			return
		case <-g.wake:
			err = g.refresh()
		case <-verify:
			err = g.verify()
		}
		if err != nil {
			g.lost(err)
			return
		}
	}
}

// The worker is the sole writer of the committed rows. Compare in place
// without retaining a second copy. Ignore inconclusive comparisons during
// concurrent changes, including updates received partway through the scan.
func (g *viewGeneration[K, V]) verify() error {
	c := g.view
	c.mu.Lock()
	if c.active != g || g.pending != 0 {
		c.mu.Unlock()
		return nil
	}
	rows := c.image.rows
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(g.ctx, c.bc.session.GetRequestTimeout())
	defer cancel()
	n := 0
	differs := false
	err := g.stream.query(ctx, c.predicate.frame, func(k, v []byte) error {
		_, key, err := c.bc.viewKey(string(k))
		if err != nil {
			return err
		}
		if project := c.options.project; project != nil {
			v, err = project(ctx, v)
			if err != nil {
				return err
			}
		}
		frame, ok := rows[key]
		if !ok || frame != string(v) {
			differs = true
		}
		n++
		return nil
	})
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active == g && g.pending == 0 && (differs || n != len(rows)) {
		g.retireLocked(errors.New("view differs from backing query"))
	}
	return nil
}

func (g *viewGeneration[K, V]) bootstrap(parent context.Context, recovery bool) error {
	c := g.view
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(g.ctx, cancel)
	defer stop()
	o := &viewObserver{projected: c.options.server != nil, event: g.event, lost: g.lost, lifecycle: g.lifecycle}
	if err := g.stream.open(ctx, c.source, o); err != nil {
		return err
	}
	if err := g.stream.subscribe(ctx, c.predicate); err != nil {
		return err
	}
	stage := viewImage{rows: make(map[string]string)}
	err := g.stream.query(ctx, c.predicate.frame, func(k, v []byte) error {
		_, raw, err := c.bc.viewKey(string(k))
		if err != nil {
			return err
		}
		return g.collect(ctx, &stage, raw, v)
	})
	if err != nil {
		return err
	}
	return g.reconcile(ctx, stage, recovery)
}

func (g *viewGeneration[K, V]) lifecycle(event MapLifecycleEventType) {
	if event != Destroyed {
		g.lost(errors.New("view source truncated"))
		return
	}
	c := g.view
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active == g {
		c.terminateLocked(ViewClosed, ErrDestroyed)
	}
}

func (g *viewGeneration[K, V]) lost(err error) {
	c := g.view
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active == g {
		g.retireLocked(err)
	}
}

// Revoke the generation on the receiving goroutine, before the worker can
// commit a result or a reader can acquire the old image after a detected gap.
func (g *viewGeneration[K, V]) retireLocked(err error) {
	c := g.view
	if c.bc.session.IsClosed() {
		c.terminateLocked(ViewClosed, ErrClosed)
		return
	}
	c.active = nil
	c.image = viewImage{}
	c.dropIndexesLocked(ErrViewUnavailable)
	if c.status.State == ViewReady {
		for w := range c.watchers {
			w.queue = nil
			w.bytes = 0
			w.push(viewNotice{kind: ViewReset, generation: c.status.Generation})
		}
	}
	c.status.State, c.status.LastError = ViewRecovering, err
	g.cancel(err)
	c.signalLocked()
}

func (g *viewGeneration[K, V]) reconcile(ctx context.Context, stage viewImage, recovery bool) error {
	c := g.view
	for {
		c.mu.Lock()
		if c.active != g || ctx.Err() != nil {
			c.mu.Unlock()
			return errors.Join(ctx.Err(), context.Cause(g.ctx))
		}
		g.finishLocked()
		if len(g.dirty) == 0 {
			g.published = true
			c.image = stage
			c.status.State = ViewReady
			for w := range c.watchers {
				w.image(stage.rows, c.status.Generation)
			}
			if recovery {
				c.status.ResyncCount++
			}
			c.signalLocked()
			c.mu.Unlock()
			return nil
		}
		g.takeLocked()
		c.mu.Unlock()
		keys := make([]K, 0, len(g.flight))
		for raw := range g.flight {
			k, err := c.bc.valueKey(raw)
			if err != nil {
				return err
			}
			keys = append(keys, k)
		}
		if err := g.repair(ctx, &stage, keys); err != nil {
			return err
		}
	}
}

var errImageCapacity = fmt.Errorf("%w: matching entries", ErrViewCapacity)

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

func (g *viewGeneration[K, V]) collect(ctx context.Context, stage *viewImage, k string, rawValue []byte) error {
	c := g.view
	if !c.options.keysOnly && len(rawValue) == 0 {
		return errors.New("missing view entry value")
	}
	if _, exists := stage.rows[k]; exists {
		return errors.New("duplicate view key")
	}
	if project := c.options.project; project != nil {
		var err error
		rawValue, err = project(ctx, rawValue)
		if err != nil {
			return err
		}
	}
	if len(stage.rows) >= c.options.entries || len(k)+len(rawValue) > c.options.bytes-stage.bytes {
		return errImageCapacity
	}
	// Initial images are already bounded by the resident limit. Repair
	// answers coexist with a published image until atomic commit.
	if g.published {
		if err := g.reserveStaging(len(k) + len(rawValue)); err != nil {
			return err
		}
	}
	if !c.options.keysOnly && c.options.project == nil {
		if _, err := c.bc.valueSerializer.Deserialize(rawValue); err != nil {
			return err
		}
	}
	stage.rows[k] = string(rawValue)
	stage.bytes += len(k) + len(rawValue)
	return nil
}

func (g *viewGeneration[K, V]) repair(ctx context.Context, stage *viewImage, keys []K) error {
	c := g.view
	plan, err := c.bc.reconciliationKeys(ctx, keys)
	if err != nil {
		return err
	}
	// Remove only from staging. A partial batch never changes membership
	// in the published image. Re-dirtied keys must pass through again.
	for k := range plan.want {
		if old, ok := stage.rows[k]; ok {
			delete(stage.rows, k)
			stage.bytes -= len(k) + len(old)
		}
	}
	plan.keysOnly = c.options.keysOnly
	return c.bc.readRepairs(ctx, c.predicate, plan, g.stream.query,
		func(k string, v []byte) error { return g.collect(ctx, stage, k, v) })
}
