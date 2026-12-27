/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

type route struct {
	filter   filters.Filter
	listener coherence.MapListener[string, any]
}

type subscription struct {
	id     string
	client *client
	routes []route
	view   *coherence.ContinuousQueryCache[string, any]
	held   bool
	before uint64
	log    *journal
}

func validateFilters(format string, raw any) error {
	list, ok := raw.([]any)
	if !ok || len(list) != 2 {
		return invalid("expected S3 filters")
	}
	for i, mask := range []json.Number{"20", "41"} {
		o, _ := list[i].(object)
		_, t, err := predicate(format, o["predicate"])
		if err != nil || t != 10 || o["id"] != mask || o["mask"] != mask || o["lite"] != (i == 0) {
			return invalid("expected remove-lite 20 then upsert-full 41")
		}
	}
	return nil
}

func (p *peer) subscribe(ctx context.Context, args object) (object, error) {
	if p.sub != nil {
		return nil, invalid("already subscribed")
	}
	id, err := text(args, "subscriptionId")
	if err != nil {
		return nil, err
	}
	view, err := flag(args, "view")
	if err != nil {
		return nil, err
	}
	if err = validateFilters(p.format, args["filters"]); err != nil {
		return nil, err
	}
	c, err := p.open(ctx, 2, p.near())
	if err != nil {
		return nil, err
	}
	s := &subscription{id: id, client: c, log: newJournal(id, p.format)}
	if err = s.register(ctx, view); err != nil {
		s.close()
		return nil, err
	}
	p.sub = s
	reply := s.ready()
	delete(reply, "state")
	reply["acknowledged"] = true
	return reply, nil
}

func (s *subscription) register(ctx context.Context, view bool) error {
	pred := filters.Greater(extractors.Identity[int32](), int32(10))
	for i, mask := range []filters.MapEventMask{0x14, 0x29} {
		r := route{filter: filters.NewEventFilter(mask, pred)}
		r.listener = coherence.NewMapListener[string, any]().OnAny(func(e coherence.MapEvent[string, any]) { s.log.record(mask, e) })
		add := s.client.cache.AddFilterListener
		if i == 0 {
			add = s.client.cache.AddFilterListenerLite
		}
		if err := add(ctx, r.listener, r.filter); err != nil {
			return err
		}
		s.routes = append(s.routes, r)
	}
	if view {
		v, err := coherence.NewContinuousQueryCache(ctx, s.client.cache, pred)
		if err != nil {
			return err
		}
		s.view = v
	}
	return nil
}

func (s *subscription) ready() object {
	return object{"state": "ready", "generation": s.log.current(), "subscriptions": []string{s.id}, "viewReady": s.view != nil}
}

func (s *subscription) close() {
	s.client.resume()
	if s.view != nil {
		s.view.Close()
	}
	s.client.close()
}

func (s *subscription) interrupt(ctx context.Context) (object, error) {
	count := 1
	if s.view != nil {
		count++
		s.before = s.view.Status().Generation
	}
	if err := s.client.interrupt(ctx, count); err != nil {
		return nil, err
	}
	s.held = true
	return object{"generation": s.log.current(), "state": "interrupted", "reconnectHeld": true}, nil
}

func (s *subscription) resume(ctx context.Context) (object, error) {
	if !s.held {
		return nil, invalid("no interruption pending")
	}
	s.log.advance()
	s.client.resume()
	s.held = false
	// A new acknowledged listener operation must pass the source handle's
	// restoration gate. A writable transport alone is insufficient.
	key := "barrier-" + uuid.NewString()
	l := coherence.NewMapListener[string, any]()
	for {
		err := s.client.cache.AddKeyListenerLite(ctx, l, key)
		if err == nil {
			break
		}
		if !errors.Is(err, coherence.ErrListenerUnavailable) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	if err := s.client.cache.RemoveKeyListener(ctx, l, key); err != nil {
		return nil, err
	}
	if s.view != nil {
		if err := s.view.WaitReady(ctx); err != nil {
			return nil, err
		}
		if s.view.Status().Generation <= s.before {
			return nil, &fault{"INTERRUPTED", "view has not rebuilt"}
		}
	}
	return s.ready(), nil
}

func (p *peer) subscriptionOp(ctx context.Context, op string, args object) (object, error) {
	s := p.sub
	switch op {
	case "events":
		return s.log.poll(ctx, args)
	case "interrupt":
		return s.interrupt(ctx)
	case "resume":
		return s.resume(ctx)
	case "snapshot":
		if s.view == nil {
			return nil, invalid("view was not requested")
		}
		rows, err := s.view.Snapshot()
		if err != nil {
			return nil, &fault{"INTERRUPTED", err.Error()}
		}
		out, err := entries(p.format, rows)
		return object{"entries": out, "generation": s.log.current(), "state": "ready"}, err
	case "unsubscribe":
		defer func() { s.close(); p.sub = nil }()
		for _, r := range s.routes {
			if err := s.client.cache.RemoveFilterListener(ctx, r.listener, r.filter); err != nil {
				return nil, err
			}
		}
		return object{"acknowledged": true, "generation": s.log.current()}, nil
	default:
		return nil, unsupported(op)
	}
}
