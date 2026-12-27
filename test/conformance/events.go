/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

const retainedGenerations = 8
const maxEvents = 1024

type history struct {
	first int
	rows  []object
}

type journal struct {
	mu          sync.Mutex
	id, format  string
	generation  int
	generations map[int]*history
	changed     chan struct{}
	failure     error
}

func newJournal(id, format string) *journal {
	j := &journal{id: id, format: format, generations: make(map[int]*history), changed: make(chan struct{})}
	j.advance()
	return j
}

func (j *journal) advance() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.generation++
	j.generations[j.generation] = &history{}
	delete(j.generations, j.generation-retainedGenerations)
}

func (j *journal) current() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.generation
}

func (j *journal) record(mask filters.MapEventMask, e coherence.MapEvent[string, any]) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.failure != nil {
		return
	}
	row, err := j.event(mask, e)
	if err == nil {
		j.append(row)
	} else {
		j.failure = err
	}
	close(j.changed)
	j.changed = make(chan struct{})
}

func (j *journal) append(row object) {
	h := j.generations[j.generation]
	if len(h.rows) == maxEvents {
		h.first++
		h.rows[0] = nil
		h.rows = h.rows[1:]
	}
	row["generation"] = j.generation
	row["sequence"] = h.first + len(h.rows) + 1
	h.rows = append(h.rows, row)
}

func (j *journal) event(mask filters.MapEventMask, e coherence.MapEvent[string, any]) (object, error) {
	key, err := e.Key()
	if err != nil {
		return nil, err
	}
	if key == nil {
		return nil, errors.New("missing key in event")
	}
	row := object{"subscriptionId": j.id, "filterId": int(mask), "mask": int(mask), "lite": mask == 20, "type": string(e.Type()), "key": *key}
	if mask == 20 {
		return row, nil
	}
	old, err := e.OldValue()
	if err != nil {
		return nil, err
	}
	next, err := e.NewValue()
	if err != nil {
		return nil, err
	}
	row["old"], err = presence(j.format, old, e.Type() != coherence.EntryInserted)
	if err != nil {
		return nil, err
	}
	row["new"], err = presence(j.format, next, e.Type() != coherence.EntryDeleted)
	return row, err
}

func (j *journal) poll(ctx context.Context, args object) (object, error) {
	gen, err := integer(args["generation"])
	if err != nil || gen < 1 {
		return nil, invalid("invalid generation")
	}
	after, err := integer(args["afterSequence"])
	if err != nil || after < 0 {
		return nil, invalid("invalid cursor")
	}
	ms := 0
	if raw, ok := args["waitMs"]; ok {
		ms, err = integer(raw)
		if err != nil || ms < 0 {
			return nil, invalid("invalid waitMs")
		}
	}
	// The outer watchdog takes precedence over a longer poll.
	timer := time.NewTimer(time.Duration(min(ms, 120001)) * time.Millisecond)
	defer timer.Stop()
	for {
		j.mu.Lock()
		h := j.generations[gen]
		changed := j.changed
		failure := j.failure
		if h == nil || after < h.first || after > h.first+len(h.rows) {
			j.mu.Unlock()
			return nil, &fault{"CURSOR_EXPIRED", "cursor is outside the retained event history"}
		}
		rows := make([]object, h.first+len(h.rows)-after)
		copy(rows, h.rows[after-h.first:])
		j.mu.Unlock()
		if failure != nil {
			return nil, failure
		}
		if len(rows) > 0 || ms == 0 {
			return object{"events": rows, "nextSequence": after + len(rows)}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			ms = 0
		case <-changed:
		}
	}
}
