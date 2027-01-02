/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// NamedCacheProtocol 10 through 13. PartialResponse has its own type and continuation
// properties. Neither a gRPC page token nor a LimitFilter anchor is valid here.
const (
	size              = 1
	containsValue     = 3
	putAll            = 7
	clearCache        = 8
	query             = 41
	index             = 42
	aggregateKeys     = 51
	aggregateFilter   = 52
	invoke            = 53
	invokeKeys        = 54
	invokeFilter      = 55
	ready             = 61
	continuous        = 62
	partial           = 1000
	integerDecoration = 13
	external          = 21
	maxRows           = 1 << 20
	maxPages          = 4096
	maxResultBytes    = 128 << 20
	maxCookie         = 64 << 10
	pofBoolean        = -11
	keySetFormat      = -43 // compact POF integer 1
	entrySetFormat    = -44 // compact POF integer 2
)

type Pair struct{ Key, Value []byte }

// Use Binary.calculateNaturalPartition(0) on the associated Binary, but
// never substitute the associated key for the cache key itself.
func (h *Handle) key(k []byte) ([]byte, error) {
	if len(k) < 2 || k[0] != external {
		return nil, errors.New("missing POF key")
	}
	affinity := k
	if h.AssociatedKey != nil {
		a, err := h.AssociatedKey(k)
		if err != nil {
			return nil, err
		}
		if a != nil {
			affinity = a
		}
	}
	return decorate(k, affinity)
}

func decorate(k, affinity []byte) ([]byte, error) {
	hash := int32(^crc32.ChecksumIEEE(affinity))
	if hash == 0 {
		hash = 17
	}
	if hash == math.MinInt32 {
		return nil, errors.New("reserved Extend partition decoration")
	}
	return append(packed([]byte{integerDecoration}, int64(hash)), k...), nil
}

func undecorate(k []byte) []byte {
	if len(k) == 0 || k[0] != integerDecoration {
		return k
	}
	r := bytes.NewReader(k[1:])
	n, err := readPacked(r, 32)
	if err != nil || n == math.MinInt32 {
		return nil
	}
	return k[len(k)-r.Len():]
}

// Controls are POF objects in the protocol writer. Keys and values are
// opaque Binary instances with their own application serializer marker.
func (m *message) control(i int64, frame []byte) error {
	if len(frame) < 2 || frame[0] != external {
		return errWire
	}
	m.ints(i)
	*m = append(*m, frame[1:]...)
	return nil
}

func (m *message) binary(b []byte) {
	m.ints(pofBinary, int64(len(b)))
	*m = append(*m, b...)
}

type operation struct {
	code          int64
	action        ContinuousAction
	keysOnly      bool
	discardValues bool
	fields        message
	mutation      bool
	allowed       map[string]struct{}
	seen          map[string]struct{}
	traversal     *traversal
	truncate      bool
	limit         *PageRequest
	filterCookie  []byte
}

// Keep duplicate detection and the byte budget across all fragments.
type traversal struct {
	cookies map[string]struct{}
	bytes   int
}

func (h *Handle) selection(code int64, keys [][]byte, filter, agent []byte) (operation, error) {
	op := operation{code: code, mutation: code == invokeKeys || code == invokeFilter, seen: make(map[string]struct{})}
	switch code {
	case getAll, invokeKeys, aggregateKeys:
		if len(keys) > maxRows {
			return op, errWire
		}
		op.allowed = make(map[string]struct{}, len(keys))
		op.fields.ints(1, pofCollection, int64(len(keys)))
		for _, k := range keys {
			if _, ok := op.allowed[string(k)]; ok {
				return op, errors.New("duplicate Extend key")
			}
			wire, err := h.key(k)
			if err != nil {
				return op, err
			}
			op.allowed[string(k)] = struct{}{}
			op.fields.binary(wire)
			if len(op.fields) > maxFrame {
				return op, errWire
			}
		}
	default:
		if code == query || code == invokeFilter {
			op.traversal = &traversal{cookies: make(map[string]struct{})}
		}
		if err := op.fields.control(1, filter); err != nil {
			return op, err
		}
	}
	if code != getAll && code != query {
		if err := op.fields.control(2, agent); err != nil {
			return op, err
		}
	}
	return op, nil
}

func (h *Handle) execute(ctx context.Context, op operation, previous *Session, cookie []byte) (reply, *Session, error) {
	var result reply
	var owner *Session
	if h.released.Load() {
		return result, nil, ErrReleased
	}
	err := h.client.runOn(ctx, previous, func(ctx context.Context, s *Session) error {
		// Recheck the actual factory after reconnect, before rebinding.
		if h.released.Load() {
			return ErrReleased
		}
		if op.code == continuous && s.cacheVersion() < 13 {
			return ErrContinuousUnsupported
		}
		if op.code == ready && s.cacheVersion() < 11 {
			return ErrReadyUnsupported
		}
		if err := h.bind(ctx, s); err != nil {
			return err
		}
		if h.released.Load() {
			return ErrReleased
		}
		owner = s
		var err error
		result, err = h.exchangeOperation(ctx, s, op, cookie)
		return err
	})
	return result, owner, err
}

// The caller holds the connection gate and has bound this handle.
func (h *Handle) exchangeOperation(ctx context.Context, s *Session, op operation, cookie []byte) (reply, error) {
	ch := s.caches[h.name].id
	s.next++
	m := op.request(ctx, ch, s.cacheVersion(), s.next, cookie)
	kind := int64(0)
	if op.traversal != nil || op.limit != nil {
		kind = partial
	}
	out, err := s.exchangeWith(ctx, m, kind, op.mutation, func(frame []byte) (reply, error) {
		return op.decode(frame, ch, kind, s.cacheVersion(), s.next)
	})
	if err == nil && op.truncate {
		// The local acknowledgement can precede the truncate event.
		s.caches[h.name].pageEpoch.Add(1)
	}
	return out, err
}

func (op operation) request(ctx context.Context, ch, version, id int64, cookie []byte) message {
	m := request(ch, op.code, version, id)
	m = append(m, op.fields...)
	if op.keysOnly {
		m.ints(2, pofTrue)
	}
	if op.limit != nil {
		m.ints(4)
		if op.filterCookie == nil {
			m.ints(pofNull)
		} else {
			m = append(m, op.filterCookie...)
		}
	} else if cookie != nil {
		m.ints(3)
		m.binary(cookie)
	}
	m.cacheTrace(ctx, op.code, version)
	if op.code == continuous {
		// ContinuousAggregationRequest extends AggregateFilterRequest.
		// Its operation follows the optional inherited trace at property 3.
		m.ints(4, pofInt32, int64(op.action))
	}
	return m
}

func (op operation) decode(frame []byte, ch, kind, version, id int64) (reply, error) {
	var out reply
	d := decoder{Reader: bytes.NewReader(frame)}
	field, err := d.responseHeader(ch, kind, version, id, false)
	if err != nil {
		return reply{}, err
	}
	if op.code == query {
		if field != 2 {
			return reply{}, errWire
		}
		if op.keysOnly {
			d.expect(keySetFormat, 4)
		} else {
			d.expect(entrySetFormat, 5)
		}
	} else if field != 3 {
		return reply{}, errWire
	}
	switch op.code {
	case size:
		d.expect(pofInt32)
		out.count = int(d.number(32))
		if out.count < 0 {
			return reply{}, errWire
		}
	case containsValue, ready:
		d.expect(pofBoolean)
		n := d.number(32)
		if n != 0 && n != 1 {
			return reply{}, errWire
		}
		out.flag = n == 1
	case index, putAll, clearCache:
		d.expect(pofNull)
	case aggregateKeys, aggregateFilter, invoke, continuous:
		if op.code == continuous && op.mutation {
			d.expect(pofNull)
			break
		}
		// A present null is still a complete serialized Binary.
		v, err := pof.NewRawValue(d.blob(pofBinary))
		if err != nil {
			return reply{}, errWire
		}
		out.value = v
	case query, invokeKeys, invokeFilter, getAll:
		if op.keysOnly {
			d.expect(pofCollection)
		} else {
			d.expect(pofMap)
		}
		n := d.number(32)
		// Each row includes at least a Binary marker, length and two key bytes.
		if d.err != nil || n < 0 || n > int64(maxRows-len(op.seen)) || n > int64(d.Len()/4) {
			return reply{}, errWire
		}
		for i := int64(0); i < n; i++ {
			key := undecorate(d.blob(pofBinary))
			if _, err := pof.NewRawValue(key); err != nil || bytes.Equal(key, []byte{external, pofNullByte}) {
				return reply{}, errWire
			}
			if _, ok := op.allowed[string(key)]; op.allowed != nil && !ok {
				return reply{}, errWire
			}
			if _, dup := op.seen[string(key)]; dup {
				return reply{}, errWire
			}
			op.seen[string(key)] = struct{}{}
			var value []byte
			if !op.keysOnly {
				value = d.blob(pofBinary)
				if _, err := pof.NewRawValue(value); err != nil || d.err != nil {
					return reply{}, errWire
				}
			}
			if op.discardValues {
				value = nil
			}
			out.rows = append(out.rows, Pair{key, value})
		}
	default:
		return reply{}, errWire
	}
	if op.limit != nil {
		out.filterCookie = op.limit.readState(&d, frame, len(out.rows))
	} else if kind == partial {
		state := op.traversal
		if state == nil || len(frame) > maxResultBytes-state.bytes {
			return reply{}, fmt.Errorf("%w: traversal limit", errWire)
		}
		state.bytes += len(frame)
		// POF omits the null Binary cookie on the final page. The next
		// two properties are separate LimitFilter state, unused here.
		switch d.number(32) {
		case 6:
			out.cookie = d.blob(pofBinary)
			if _, dup := state.cookies[string(out.cookie)]; dup || len(state.cookies) >= maxPages-1 || len(out.cookie) > maxCookie {
				return reply{}, fmt.Errorf("%w: invalid continuation or page limit", errWire)
			}
			state.cookies[string(out.cookie)] = struct{}{}
			d.expect(7)
		case 7:
		default:
			return reply{}, errWire
		}
		d.expect(pofNull, 8, pofNull)
	}
	d.endResponse(version, kind)
	if d.err != nil {
		return reply{}, d.err
	}
	if d.Len() != 0 {
		return reply{}, fmt.Errorf("%w: trailing operation %d data", errWire, op.code)
	}
	return out, nil
}

func (h *Handle) stream(ctx context.Context, op operation, emit func([]byte, []byte) error) (err error) {
	// An invocation may have already applied a page before the next
	// fragment is canceled, refused or loses its original connection.
	var partialWrite bool
	defer func() {
		if partialWrite && err != nil && !errors.Is(err, ErrUncertain) {
			err = errors.Join(ErrUncertain, err)
		}
	}()
	var owner *Session
	var cookie []byte

	for {
		r, s, err := h.execute(ctx, op, owner, cookie)
		if err != nil {
			return err
		}
		partialWrite = op.mutation && r.cookie != nil
		for _, row := range r.rows {
			if op.code == query {
				if h.released.Load() {
					return ErrReleased
				}
				if s.IsClosed() || h.client.current.Load() != s {
					return errors.New("Extend query lost its original connection")
				}
			}
			if err = contextError(ctx); err != nil {
				return err
			}
			if err = emit(row.Key, row.Value); err != nil {
				return err
			}
		}
		if r.cookie == nil {
			return nil
		}

		owner, cookie = s, r.cookie
	}
}

var ErrReadyUnsupported = errors.New("cache readiness requires Extend NamedCache protocol 11")

func (h *Handle) IsReady(ctx context.Context) (bool, error) {
	r, _, err := h.execute(ctx, operation{code: ready}, nil, nil)
	return r.flag, err
}

func (h *Handle) Size(ctx context.Context) (int, error) {
	r, _, err := h.execute(ctx, operation{code: size}, nil, nil)
	return r.count, err
}

func (h *Handle) Clear(ctx context.Context) error {
	_, _, err := h.execute(ctx, operation{code: clearCache, mutation: true}, nil, nil)
	return err
}

func (h *Handle) ContainsValue(ctx context.Context, b []byte) (bool, error) {
	op := operation{code: containsValue}
	op.fields.ints(1)
	op.fields.binary(b)
	r, _, err := h.execute(ctx, op, nil, nil)
	return r.flag, err
}

func (h *Handle) Index(ctx context.Context, add bool, extractor []byte, sorted bool, cmp []byte) error {
	op := operation{code: index, mutation: true}
	if add {
		op.fields.ints(1, pofTrue)
	}
	if err := op.fields.control(2, extractor); err != nil {
		return err
	}
	if sorted {
		op.fields.ints(3, pofTrue)
	}
	if len(cmp) > 0 {
		if err := op.fields.control(4, cmp); err != nil {
			return err
		}
	}
	_, _, err := h.execute(ctx, op, nil, nil)
	return err
}

func (h *Handle) GetAll(ctx context.Context, keys [][]byte, emit func([]byte, []byte) error) error {
	op, err := h.selection(getAll, keys, nil, nil)
	if err != nil {
		return err
	}
	return h.stream(ctx, op, emit)
}

// scan selects the same wire shape for public queries and watched view
// repairs. A fully indexed InKeySet keys-only query can return an absent
// key in an occupied partition. Keep the explicit restriction, but ask
// storage for entries so it checks existence. Validate and charge the full
// reply, then drop values before application decoding or image accounting.
func (h *Handle) scan(filter, extractor []byte, keysOnly bool) (operation, error) {
	if extractor != nil {
		if keysOnly {
			return operation{}, errWire
		}
		return h.selection(invokeFilter, nil, filter, extractor)
	}
	op, err := h.selection(query, nil, filter, nil)
	if err != nil || !keysOnly {
		return op, err
	}
	// The control encoder allows InKeySetFilter only at the root.
	const inKeySetFilter = 72
	op.discardValues = bytes.HasPrefix(filter, packed([]byte{external}, inKeySetFilter))
	op.keysOnly = !op.discardValues
	return op, nil
}

func (h *Handle) Query(ctx context.Context, filter []byte, keysOnly bool, emit func([]byte, []byte) error) error {
	op, err := h.scan(filter, nil, keysOnly)
	if err != nil {
		return err
	}
	return h.stream(ctx, op, emit)
}

func (h *Handle) InvokeAll(ctx context.Context, keys [][]byte, filter, agent []byte, emit func([]byte, []byte) error) error {
	code := int64(invokeKeys)
	if len(filter) > 0 {
		code = invokeFilter
	}
	op, err := h.selection(code, keys, filter, agent)
	if err != nil {
		return err
	}
	return h.stream(ctx, op, emit)
}

var ErrContinuousUnsupported = errors.New("continuous aggregation requires Extend NamedCache protocol 13")

type ContinuousAction int32

const (
	ContinuousRegister ContinuousAction = 1
	ContinuousRemove   ContinuousAction = 2
	ContinuousQuery    ContinuousAction = 3
)

func (h *Handle) Continuous(ctx context.Context, filter, agent []byte, action ContinuousAction) ([]byte, error) {
	if action != ContinuousRegister && action != ContinuousRemove && action != ContinuousQuery {
		return nil, errWire
	}
	op, err := h.selection(continuous, nil, filter, agent)
	if err != nil {
		return nil, err
	}
	op.action, op.mutation = action, action != ContinuousQuery
	r, _, err := h.execute(ctx, op, nil, nil)
	if err != nil || op.mutation {
		return nil, err
	}
	return r.value.Bytes(), nil
}

func (h *Handle) Aggregate(ctx context.Context, keys [][]byte, filter, agent []byte) ([]byte, error) {
	code := int64(aggregateKeys)
	if len(filter) > 0 {
		code = aggregateFilter
	}
	op, err := h.selection(code, keys, filter, agent)
	if err != nil {
		return nil, err
	}
	r, _, err := h.execute(ctx, op, nil, nil)
	return r.value.Bytes(), err
}

func (h *Handle) Invoke(ctx context.Context, key, agent []byte) ([]byte, error) {
	k, err := h.key(key)
	if err != nil {
		return nil, err
	}
	op := operation{code: invoke, mutation: true}
	op.fields.ints(1)
	op.fields.binary(k)
	if err = op.fields.control(2, agent); err != nil {
		return nil, err
	}
	r, _, err := h.execute(ctx, op, nil, nil)
	return r.value.Bytes(), err
}

func (h *Handle) PutTTL(ctx context.Context, k, v []byte, ttl int64) ([]byte, error) {
	r, err := h.call(ctx, put, k, v, ttl)
	return r.value.Bytes(), err
}

func (h *Handle) PutAll(ctx context.Context, rows []Pair, ttl int64) error {
	if len(rows) == 0 {
		return nil
	}
	op, err := h.putAllOperation(rows, ttl)
	if err != nil {
		return err
	}
	r, _, err := h.execute(ctx, op, nil, nil)
	if err == nil && len(r.rows) != 0 {
		return errPutResult
	}
	return err
}

var errPutResult = fmt.Errorf("%w: unexpected expiry result", ErrUncertain)

// The v10 baseline does not include CacheProcessors.PutAllWithExpiry (493).
var ErrBundleExpiryUnsupported = errors.New("bundled expiry requires Extend NamedCache protocol 11 and processor 493")

func (h *Handle) putAllOperation(rows []Pair, ttl int64) (operation, error) {
	if len(rows) > maxRows {
		return operation{}, errWire
	}
	for _, row := range rows {
		if len(row.Key) < 2 || len(row.Value) < 2 || row.Key[0] != external || row.Value[0] != external {
			return operation{}, errWire
		}
	}
	if ttl != 0 {
		return h.putAllExpiring(rows, ttl)
	}
	op := operation{code: putAll, mutation: true}
	op.fields.ints(1, pofMap, int64(len(rows)))
	for _, row := range rows {
		k, err := h.key(row.Key)
		if err != nil {
			return operation{}, err
		}
		op.fields.binary(k)
		op.fields.binary(row.Value)
		if len(op.fields) > maxFrame {
			return operation{}, errWire
		}
	}
	return op, nil
}

// WriteBundle chooses the surviving callers after waiting for the shared
// connection and any replacement cache channel. A non-nil processor means
// keyed removal. Both operations have a single reply, never a page cookie.
func (h *Handle) WriteBundle(ctx context.Context, ttl int64, remove []byte, claim func() ([]Pair, error)) ([]Pair, error) {
	if h.released.Load() {
		return nil, ErrReleased
	}
	var result reply
	err := h.client.run(ctx, func(ctx context.Context, s *Session) error {
		if ttl != 0 && s.cacheVersion() < 11 {
			return ErrBundleExpiryUnsupported
		}
		if err := h.bind(ctx, s); err != nil {
			return err
		}
		if h.released.Load() {
			return ErrReleased
		}
		if err := contextError(ctx); err != nil {
			return err
		}
		rows, err := claim()
		if err != nil || len(rows) == 0 {
			return err
		}
		var op operation
		if remove == nil {
			op, err = h.putAllOperation(rows, ttl)
		} else {
			keys := make([][]byte, len(rows))
			for i := range rows {
				keys[i] = rows[i].Key
			}
			op, err = h.selection(invokeKeys, keys, nil, remove)
		}
		if err != nil {
			return err
		}
		result, err = h.exchangeOperation(ctx, s, op, nil)
		if err == nil && remove == nil && len(result.rows) != 0 {
			return errPutResult
		}
		return err
	})
	return result.rows, err
}
