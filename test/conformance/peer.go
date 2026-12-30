/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

type cache = coherence.NamedCache[string, any]
type client struct {
	*relay
	session *coherence.Session
	cache   cache
}

func (c *client) close() {
	c.session.Close()
	c.relay.close()
}

type peer struct {
	inflight                                     <-chan struct{}
	address, scope, name, format, role, protocol string
	direct                                       *client
	sub                                          *subscription
	closed                                       bool
}

func (p *peer) open(ctx context.Context, version int32, near bool) (*client, error) {
	reg, err := registry(version)
	if err != nil {
		return nil, err
	}
	r, err := newRelay(p.address, p.protocol)
	if err != nil {
		return nil, err
	}
	s, err := coherence.NewSession(ctx, coherence.WithAddress(r.address), coherence.WithPlainText(), coherence.WithScope(p.scope),
		coherence.WithFormat(p.format), coherence.WithPOFRegistry(reg), coherence.WithRequestTimeout(budget), coherence.WithReadyTimeout(budget))
	if err != nil {
		r.close()
		return nil, err
	}
	c := &client{relay: r, session: s}
	if fmt.Sprintf("v%d", s.GetProtocolVersion()) != p.protocol || s.GetOptions().Format != p.format {
		c.close()
		return nil, unsupported("negotiated protocol or format mismatch")
	}
	var options []func(*coherence.CacheOptions)
	if near {
		strategy := coherence.ListenAllInvalidate
		if os.Getenv("GO_S4_NEAR") == "update" {
			strategy = coherence.ListenAll
		}
		options = append(options, coherence.WithNearCache(&coherence.NearCacheOptions{InvalidationStrategy: strategy, HighUnits: 16}))
	}
	c.cache, err = coherence.GetNamedCache[string, any](s, p.name, options...)
	if err != nil {
		c.close()
		return nil, err
	}
	return c, nil
}

func (p *peer) near() bool {
	mode := os.Getenv("GO_S4_NEAR")
	return mode == "invalidate" || mode == "update" || (p.format == "json" && mode == "")
}

func (p *peer) hello(ctx context.Context, args object) (object, error) {
	if p.direct != nil {
		return nil, invalid("already initialized")
	}
	protocol, _ := args["protocol"].(string)
	if args["contractVersion"] != json.Number("1") || (protocol != "v0" && protocol != "v1") {
		return nil, unsupported("expected contract 1 and protocol v0 or v1")
	}
	if _, err := pofvectors.Load(); err != nil {
		return nil, err
	}
	p.protocol = protocol
	c, err := p.open(ctx, 2, false)
	if err != nil {
		return nil, err
	}
	p.direct = c
	selection := "negotiated"
	if protocol == "v0" {
		selection = "relay-v1-unimplemented"
	}
	return object{
		"contractVersion": 1, "protocol": protocol, "protocolSelection": selection, "format": p.format, "role": p.role, "cache": p.name, "scope": p.scope,
		"client":  clientInfo(),
		"fixture": object{"revision": pofvectors.Revision, "sha256": pofvectors.Digest, "commit": pofvectors.JavaCommit},
		"capabilities": object{
			"protocols": []string{"v0", "v1"}, "formats": []string{"json", "pof"},
			"view": true, "nearCache": p.near(), "events": true, "interrupt": true,
			"accountV1Edit": p.format == "pof", "rawWireEvidence": false, "ackUidAvailable": false,
			"previousPresence": "unavailable", "barriers": []string{},
		},
	}, nil
}

func (p *peer) lookup(ctx context.Context, c cache, key string) (object, error) {
	val, err := c.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	// Go collapses absent and present null on a typed Get. The runner
	// requires quiescent reads for this two-call distinction.
	present := true
	if val == nil {
		present, err = c.ContainsKey(ctx, key)
		if err != nil {
			return nil, err
		}
	}
	return presence(p.format, val, present)
}

func (p *peer) mutate(ctx context.Context, op, key string, args object) (object, error) {
	preflight, err := flag(args, "preflightPresence")
	if err != nil {
		return nil, err
	}
	var value any
	if op == "put" {
		v, ok := args["value"]
		if !ok {
			return nil, invalid("missing value")
		}
		value, err = decode(p.format, v)
		if err != nil {
			return nil, err
		}
	}
	c := p.direct.cache
	var had any
	source := "unavailable"
	if preflight {
		had, err = c.ContainsKey(ctx, key)
		if err != nil {
			return nil, err
		}
		source = "preflight-serialized"
	}
	var old *any
	if op == "put" {
		old, err = c.Put(ctx, key, value)
	} else {
		old, err = c.Remove(ctx, key)
	}
	if err != nil {
		return nil, err
	}
	if !preflight && old != nil {
		had = true
	}
	prev, err := presence(p.format, old, had)
	return object{"previous": prev, "presenceSource": source}, err
}

func (p *peer) edit(ctx context.Context, key string, args object) (object, error) {
	if p.format != "pof" || args["readerVersion"] != json.Number("1") || args["typeId"] != json.Number("10002") {
		return nil, unsupported("expected POF Account v1 editor")
	}
	patch, _ := args["patch"].(object)
	n, err := long(patch["balance"])
	if err != nil || len(patch) != 1 {
		return nil, invalid("expected balance patch only")
	}
	editor, err := p.open(ctx, 1, false)
	if err != nil {
		return nil, err
	}
	defer editor.close()
	val, err := editor.cache.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, invalid("missing Account")
	}
	a, ok := (*val).(account)
	if !ok {
		return nil, invalid("expected Account")
	}
	a.balance = n
	if _, err = editor.cache.Put(ctx, key, a); err != nil {
		return nil, err
	}
	return object{"value": object{"typeId": 10002, "version": 1, "fields": object{"owner": a.owner, "balance": strconv.FormatInt(n, 10)}}, "dataVersion": a.state.DataVersion()}, nil
}

func (p *peer) query(ctx context.Context, args object) (object, error) {
	filter, _, err := predicate(p.format, args["predicate"])
	if err != nil {
		return nil, err
	}
	rows := map[string]any{}
	for e := range p.direct.cache.EntrySetFilter(ctx, filter) {
		if e.Err != nil {
			return nil, e.Err
		}
		if _, ok := rows[e.Key]; ok {
			return nil, fmt.Errorf("duplicate key %q", e.Key)
		}
		rows[e.Key] = e.Value
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, err := entries(p.format, rows)
	return object{"entries": out}, err
}

func (p *peer) close() {
	if p.sub != nil {
		p.sub.close()
		p.sub = nil
	}
	if p.direct != nil {
		p.direct.close()
		p.direct = nil
	}
	p.closed = true
}

func (p *peer) execute(ctx context.Context, op string, args object) (object, error) {
	if p.closed {
		return nil, &fault{"CLOSED", "role closed"}
	}
	if op == "close" {
		p.close()
		return object{"closed": true}, nil
	}
	if op == "hello" {
		return p.hello(ctx, args)
	}
	if p.direct == nil {
		return nil, invalid("hello required")
	}
	if p.sub != nil && p.sub.held && op != "events" && op != "resume" {
		return nil, &fault{"INTERRUPTED", "reconnect held"}
	}
	switch op {
	case "get", "nearGet", "put", "remove", "editAccountV1":
		key, err := text(args, "key")
		if err != nil {
			return nil, err
		}
		switch op {
		case "get":
			return p.lookup(ctx, p.direct.cache, key)
		case "nearGet":
			if !p.near() {
				return nil, unsupported("near cache unavailable")
			}
			if p.sub == nil {
				return nil, invalid("subscribe first")
			}
			return p.lookup(ctx, p.sub.client.cache, key)
		case "editAccountV1":
			return p.edit(ctx, key, args)
		default:
			return p.mutate(ctx, op, key, args)
		}
	case "query":
		return p.query(ctx, args)
	case "subscribe":
		return p.subscribe(ctx, args)
	case "snapshot", "events", "unsubscribe", "interrupt", "resume":
		if p.sub == nil || args["subscriptionId"] != p.sub.id {
			return nil, invalid("unknown subscription")
		}
		return p.subscriptionOp(ctx, op, args)
	default:
		return nil, unsupported("unknown operation")
	}
}
