/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"context"
	"errors"
	"io"
	"regexp"
	"strings"
)

// Trace holds only the W3C fields. It never carries baggage, credentials
// or the context of the worker that happens to serialize the message.
type Trace struct{ Parent, State string }

type traceKey struct{}

var (
	parentPattern   = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)
	stateKeyPattern = regexp.MustCompile(`^([a-z][_a-z0-9*/-]{0,255}|[a-z0-9][_a-z0-9*/-]{0,240}@[a-z][_a-z0-9*/-]{0,13})$`)
)

// W3C Trace Context v00. A tracestate key can occur at most once.
func (t Trace) valid() bool {
	if len(t.Parent) != 55 || !parentPattern.MatchString(t.Parent) ||
		t.Parent[3:35] == "00000000000000000000000000000000" ||
		t.Parent[36:52] == "0000000000000000" {
		return false
	}
	if len(t.State) > 512 || strings.Count(t.State, ",") >= 32 {
		return false
	}
	seen := make(map[string]bool)
	for part := range strings.SplitSeq(t.State, ",") {
		part = strings.Trim(part, " \t")
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok || !stateKeyPattern.MatchString(k) || seen[k] || len(v) == 0 || len(v) > 256 {
			return false
		}
		seen[k] = true
		for i := range len(v) {
			if v[i] < 0x20 || v[i] > 0x7e || v[i] == '=' {
				return false
			}
		}
	}
	return true
}

func WithTrace(ctx context.Context, parent, state string) (context.Context, error) {
	t := Trace{parent, state}
	if t != (Trace{}) && !t.valid() {
		return nil, errors.New("invalid Extend W3C trace context")
	}
	return t.Context(ctx), nil
}

func (t Trace) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, traceKey{}, t)
}

func TraceFrom(ctx context.Context) Trace {
	t, _ := ctx.Value(traceKey{}).(Trace)
	return t
}

// Each factory appends a map after the last property in that message,
// including optional properties omitted from this particular request.
func (m *message) serviceTrace(ctx context.Context, version int64) {
	if version >= 2 {
		m.writeTrace(2, TraceFrom(ctx))
	}
}

func (m *message) cacheTrace(ctx context.Context, kind, version int64) {
	if version < 12 {
		return
	}
	var field int64
	switch kind {
	case size, ready:
		field = 1
	case containsValue, getAll, putAll, clearCache:
		field = 2
	case aggregateKeys, aggregateFilter, continuous, invokeKeys, invoke, remove:
		field = 3
	case invokeFilter:
		field = 4
	case index, put, query:
		field = 5
	case listenerKey:
		field = 6
	case listenerFilter:
		field = 7
	default:
		return
	}
	m.writeTrace(field, TraceFrom(ctx))
}

func (m *message) writeTrace(field int64, t Trace) {
	if t.Parent == "" {
		return
	}
	n := int64(1)
	if t.State != "" {
		n++
	}
	m.ints(field, pofMap, n)
	write := func(v string) {
		m.ints(pofString, int64(len(v)))
		*m = append(*m, v...)
	}
	write("traceparent")
	write(t.Parent)
	if t.State != "" {
		write("tracestate")
		write(t.State)
	}
}

// Malformed POF invalidates a message. Invalid metadata in a well-framed
// map supplies no parent and must not discard a cache event or confirmation.
func (d *decoder) trace() Trace {
	switch d.number(32) {
	case pofNull, -36: // null or compact empty collection
		return Trace{}
	case pofMap:
	default:
		d.err = errWire
		return Trace{}
	}
	n := d.number(32)
	if n < 0 || n > 64 {
		d.err = errWire
		return Trace{}
	}
	var t Trace
	var parent, state, invalid bool
	for range n {
		k := d.traceString()
		v := d.traceString()
		if d.err != nil {
			return Trace{}
		}
		switch k {
		case "traceparent":
			invalid = invalid || parent
			t.Parent, parent = v, true
		case "tracestate":
			invalid = invalid || state
			t.State, state = v, true
		}
	}
	if invalid || !t.valid() {
		return Trace{}
	}
	return t
}

// Skip oversized optional metadata without allocating a frame-sized string.
// A sentinel outside the W3C alphabet makes a recognized field invalid.
func (d *decoder) traceString() string {
	switch d.number(32) {
	case -35: // compact empty string
		return ""
	case pofString:
	default:
		d.err = errWire
		return ""
	}
	n := d.number(32)
	if d.err != nil || n < 0 || n > int64(d.Len()) {
		d.err = errWire
		return ""
	}
	if n > 512 {
		_, d.err = d.Seek(n, io.SeekCurrent)
		return "\x00"
	}
	b := make([]byte, n)
	_, d.err = io.ReadFull(d.Reader, b)
	return string(b)
}

// Response metadata is scoped to this reply. A partial response already
// has a cookie at field 6 and two filter properties at 7 and 8.
func (d *decoder) endResponse(version, kind int64) {
	field := d.number(32)
	if field == -1 {
		return
	}
	index := int64(6)
	if kind == partial {
		index = 9
	}
	// CacheService 2, pre-negotiation Messaging 4, and NamedCache 12 or later.
	if (version != 2 && version != 4 && version < 12) || field != index {
		d.err = errWire
		return
	}
	d.trace()
	d.expect(-1)
}
