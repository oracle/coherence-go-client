/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"
)

// A receive loop may finish after its replacement has already published.
// None of the old callbacks (including a terminal destroy) may affect it.
func TestViewGenerationFence(t *testing.T) {
	life, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	v := &ContinuousQueryCache[string, int]{
		life: life, stop: stop, changed: make(chan struct{}),
		bc:      &baseClient[string, int]{session: &Session{}},
		options: viewOptions{dirty: 4, buffer: 1024},
	}
	old := v.startGeneration()
	id := old.stream.groups[1].filterID
	old.lost(errors.New("interrupted"))
	current := v.startGeneration()
	v.image = viewImage{rows: map[string]string{"a": "12"}, bytes: 3}
	v.status.State = ViewReady
	before := v.Status()
	old.event([]int64{id}, 2, []byte("a"), []byte("100"))
	old.lifecycle(Truncated)
	old.lifecycle(Destroyed)
	old.lost(errors.New("late EOF"))
	if err := old.commit(old.ctx, viewImage{}, map[string]string{"a": "a"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	current.event([]int64{id}, 2, []byte("a"), []byte("200"))
	if v.active != current || v.Status() != before || v.image.rows["a"] != "12" || len(old.dirty) != 0 {
		t.Errorf("stale generation modified view: %+v", v.Status())
	}
}

func TestViewEventRouting(t *testing.T) {
	life, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	v := &ContinuousQueryCache[string, int]{life: life, options: viewOptions{dirty: 5, buffer: 1024}}
	g := v.startGeneration()
	remove, upsert := g.stream.groups[0].filterID, g.stream.groups[1].filterID
	v.status.State = ViewReady
	// Both registered IDs, a missing ID, a mismatched kind or an empty
	// full value require a filtered read. Explicit null is still a value.
	g.event([]int64{remove, upsert}, 2, []byte("a"), []byte("value"))
	g.event(nil, 1, []byte("b"), []byte("value"))
	g.event([]int64{upsert}, 3, []byte("c"), nil)
	g.event([]int64{upsert}, 2, []byte("d"), nil)
	g.event([]int64{upsert}, 1, []byte("e"), []byte{0x15, 0x64})
	for _, k := range []string{"a", "b", "c", "d"} {
		if change, ok := g.dirty[k]; !ok || change != (viewChange{}) {
			t.Fatalf("key %s: %+v", k, change)
		}
	}
	if change := g.dirty["e"]; change.value != "\x15\x64" || change.remove {
		t.Fatal(change)
	}
}
