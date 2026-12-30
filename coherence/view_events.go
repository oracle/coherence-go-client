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
	"slices"
)

var errPendingCapacity = fmt.Errorf("%w: pending events", ErrViewCapacity)

// A queued change owns its frames. The zero value requires a filtered
// read, including when an event races the snapshot or an earlier repair.
type viewChange struct {
	enter  bool
	remove bool
	value  string
}

func (g *viewGeneration[K, V]) event(ids []int64, kind int32, key, value []byte) {
	remove := slices.Contains(ids, g.stream.groups[0].filterID)
	upsert := slices.Contains(ids, g.stream.groups[1].filterID)
	if !remove && !upsert && len(ids) > 0 {
		return
	}
	if len(key) == 0 {
		g.lost(errors.New("missing view event key"))
		return
	}
	c := g.view
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active != g {
		return
	}
	queued, exists := g.dirty[string(key)]
	inflight, busy := g.flight[string(key)]
	fresh := !exists && !busy
	// Only unambiguous live deltas can bypass the server query. In
	// particular a lite event never supplies a replacement value.
	// A newer complete delta supersedes a pending delta. If a server
	// read is in flight its response may already include this event.
	querying := busy && inflight == (viewChange{})
	direct := c.status.State == ViewReady && !querying && remove != upsert
	event := eventTypeFromID(kind)
	enter := direct && upsert && (event == EntryInserted || event == EntryUpdated)
	if c.options.keysOnly || !enter {
		value = nil
	}
	size := g.pendingBytes - len(queued.value)
	if !exists {
		size += len(key)
	}
	if (fresh && g.pending >= c.options.dirty) || len(value) > c.options.buffer-size {
		g.retireLocked(errPendingCapacity)
		return
	}
	if fresh {
		g.pending++
	}
	g.pendingBytes = size + len(value)
	c.status.QueueHighWater = max(c.status.QueueHighWater, g.pending)
	g.dirty[string(key)] = viewChange{enter: c.options.keysOnly && enter, remove: direct && remove && (event == EntryUpdated || event == EntryDeleted), value: string(value)}
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

// Only the worker takes or finishes a batch. The receiver may add to dirty
// while the worker is decoding frames or awaiting any of the query chunks.
func (g *viewGeneration[K, V]) takeLocked() {
	g.flight, g.dirty = g.dirty, make(map[string]viewChange)
}

func (g *viewGeneration[K, V]) finishLocked() {
	for k, change := range g.flight {
		if _, again := g.dirty[k]; !again {
			g.pending--
		}
		g.pendingBytes -= len(k) + len(change.value)
	}
	g.pendingBytes -= g.stagedBytes
	g.stagedBytes = 0
	g.flight = nil
}

func (g *viewGeneration[K, V]) reserveStaging(n int) error {
	c := g.view
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active != g {
		return context.Cause(g.ctx)
	}
	if n > c.options.buffer-g.pendingBytes {
		g.retireLocked(errPendingCapacity)
		return errPendingCapacity
	}
	g.stagedBytes += n
	g.pendingBytes += n
	return nil
}

func (g *viewGeneration[K, V]) refresh() error {
	c := g.view
	c.mu.Lock()
	if c.active != g || len(g.dirty) == 0 {
		c.mu.Unlock()
		return nil
	}
	g.takeLocked()
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(g.ctx, c.bc.session.GetRequestTimeout())
	defer cancel()
	// Stage only affected rows. Missing values in the resulting delta are
	// removals, including successful filtered reads that omitted a key.
	stage := viewImage{rows: make(map[string]string)}
	affected := make(map[string]string, len(g.flight))
	var repair []K
	for raw, change := range g.flight {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, k, err := c.bc.viewKey(raw)
		if err != nil {
			return err
		}
		if _, duplicate := affected[k]; duplicate {
			return errors.New("ambiguous view key encoding")
		}
		if k == raw {
			k = raw // share immutable flight bytes
		} else if err = g.reserveStaging(len(k)); err != nil {
			return err
		}
		affected[k] = raw
		switch {
		case change.remove:
		case change.enter:
			stage.rows[k] = ""
			stage.bytes += len(k)
		case change.value != "" && c.options.project != nil:
			// The pending event owns the source bytes. Charge the additional
			// projected bytes until this batch commits or is retired.
			data, err := c.options.project(ctx, []byte(change.value))
			if err != nil {
				return err
			}
			if err = g.reserveStaging(len(data)); err != nil {
				return err
			}
			stage.rows[k] = string(data)
			stage.bytes += len(k) + len(data)
		case change.value != "":
			// Reuse the owned event frames already charged to the buffer.
			if _, err = c.bc.valueSerializer.Deserialize([]byte(change.value)); err != nil {
				return err
			}
			stage.rows[k] = change.value
			stage.bytes += len(k) + len(change.value)
		default:
			repair = append(repair, key)
		}
	}
	if len(repair) > 0 {
		if err := g.repair(ctx, &stage, repair); err != nil {
			return err
		}
	}
	return g.commit(ctx, stage, affected)
}

func (g *viewGeneration[K, V]) commit(ctx context.Context, stage viewImage, affected map[string]string) error {
	c := g.view
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active != g || ctx.Err() != nil {
		return ctx.Err()
	}
	properties := g.stagePropertiesLocked(ctx, stage, affected)
	if c.active != g || ctx.Err() != nil {
		return ctx.Err()
	}
	count, size := len(c.image.rows), c.image.bytes
	for k, raw := range affected {
		if _, again := g.dirty[raw]; again {
			// Keep the previous committed row until the next batch. Never
			// expose a response overtaken by an event in a later chunk.
			delete(affected, k)
			continue
		}
		if old, ok := c.image.rows[k]; ok {
			count--
			size -= len(k) + len(old)
		}
		if value, ok := stage.rows[k]; ok {
			count++
			size += len(k) + len(value)
		}
	}
	if count > c.options.entries || size > c.options.bytes {
		g.retireLocked(errImageCapacity)
		return errImageCapacity
	}
	c.updateIndexesLocked(size, stage, affected, properties)
	for k := range affected {
		value, ok := stage.rows[k]
		c.notifyLocked(k, value, ok)
		if ok {
			c.image.rows[k] = value
		} else {
			delete(c.image.rows, k)
		}
	}
	c.image.bytes = size
	g.finishLocked()
	return nil
}
