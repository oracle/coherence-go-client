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
	"io"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

const (
	destroyCache     = 2
	listenerKey      = 11
	listenerFilter   = 12
	mapEvent         = 13
	noStorageMembers = 56
)

// Event is a NamedCache notification. Lifecycle markers never represent
// entries. Only the TRANSFORMED state suppresses ordinary key routing.
type Event struct {
	Trace                                    Trace
	ID                                       int32
	Filters                                  []int64
	Key, New, Old                            []byte
	Synthetic, Transformed, Priming, Expired bool
	Truncated, Destroyed                     bool
}

// Event 13 uses sparse POF fields. NamedCache versions 10 through 13 include truncate (v6),
// priming (v7) and expired (v9). A v6 priming request alone would not
// establish the availability of the explicit priming bit on replies.
func decodeEvent(d *decoder, version int64) (Event, error) {
	var e Event
	d.expect(version)
	last := int64(-1)
	for d.err == nil {
		i := d.number(32)
		if i == -1 {
			break
		}
		if i <= last {
			return Event{}, errWire
		}
		last = i
		switch i {
		case 0, 6:
			n := d.number(32)
			if n == pofInt32 {
				n = d.number(32)
			} else if n <= -42 && n >= -64 {
				n = -42 - n
			} else {
				return Event{}, errWire
			}
			if i == 0 {
				e.ID = int32(n)
			} else {
				if n < 0 || n > 2 {
					return Event{}, errWire
				}
				e.Transformed = n == 2
			}
		case 1:
			tag := d.number(32)
			if tag == pofNull {
				continue
			}
			if tag != pofUniformArray {
				return Event{}, errWire
			}
			d.expect(pofInt64)
			n := d.number(32)
			if n < 0 || n > int64(d.Len()) || n > maxRows {
				return Event{}, errWire
			}
			for range n {
				id := d.number(64)
				// Java allocates a slot for every matched filter, including filters
				// owned by another proxy listener. Zero has no local registration.
				if id == 0 {
					continue
				}
				if id < 0 {
					return Event{}, errWire
				}
				e.Filters = append(e.Filters, id)
			}
		case 2, 3, 4:
			tag := d.number(32)
			if tag == pofNull {
				continue
			}
			if tag != pofBinary {
				return Event{}, errWire
			}
			b := d.readBlob()
			if i == 2 {
				b = undecorate(b)
			}
			if _, err := pof.NewRawValue(b); err != nil {
				return Event{}, errWire
			}
			switch i {
			case 2:
				e.Key = b
			case 3:
				e.New = b
			case 4:
				e.Old = b
			}
		case 10:
			if version < 12 {
				return Event{}, errWire
			}
			e.Trace = d.trace()
		case 5, 7, 8, 9:
			d.expect(pofTrue)
			switch i {
			case 5:
				e.Synthetic = true
			case 7:
				e.Truncated = true
			case 8:
				e.Priming = true
			case 9:
				e.Expired = true
			}
		default:
			return Event{}, errWire
		}
	}
	if d.err != nil || d.Len() != 0 {
		return Event{}, errWire
	}
	if e.Truncated {
		if e.ID != 0 || e.Key != nil || e.New != nil || e.Old != nil || len(e.Filters) != 0 || e.Priming || e.Expired || e.Transformed {
			return Event{}, errWire
		}
	} else if e.Key == nil || (e.ID != 1 && e.ID != 2 && e.ID != 3 && !(e.ID == 2|8|64 && e.Priming && e.Synthetic)) {
		return Event{}, errWire
	}
	return e, nil
}

// NoStorageMembers deactivates listener coverage without establishing
// that the cache was destroyed. From v12 it may include a trace at 0.
var errNoStorage = errors.New("Extend cache has no storage members")

func decodeNoStorage(d *decoder, version int64) error {
	d.expect(version)
	end := d.number(32)
	if version >= 12 && end == 0 {
		d.trace()
		end = d.number(32)
	}
	if end != -1 || d.err != nil || d.Len() != 0 {
		return errWire
	}
	return nil
}

// Only a clean notification for a specific cache channel can deactivate a
// handle. A connection failure or a close carrying an exception is a gap.
func closedChannel(d *decoder) (int64, error) {
	v := d.number(32)
	if v != messaging && v != 4 {
		return 0, errWire
	}
	d.expect(0, pofInt32)
	ch := d.number(32)
	d.expect(1, pofNull)
	end := d.number(32)
	if end == 2 && v == 4 {
		d.trace()
		end = d.number(32)
	}
	if end != -1 {
		return 0, errWire
	}
	if d.err != nil || d.Len() != 0 || ch <= 0 {
		return 0, errWire
	}
	return ch, nil
}

// Watch owns an independent, non-migrating session. Its single reader
// handles idle notifications and serializes them with registration ACKs.
type Watch struct {
	h          *Handle
	cache      *Cache
	reply      chan []byte
	pending    atomic.Bool
	destroying atomic.Bool // queue DestroyCache awaits its service reply, even after channel close
	done       chan struct{}
	err        error
}

func (h *Handle) Watch(ctx context.Context, receive func(Event), ended func(error)) (*Watch, error) {
	if h.released.Load() {
		return nil, ErrReleased
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(h.client.life, cancel)
	defer func() { stop(); cancel() }()
	s, err := h.client.connect(ctx)
	if err != nil {
		return nil, err
	}
	c, err := s.Ensure(ctx, h.name)
	if err == nil {
		err = s.conn.SetDeadline(time.Time{})
	}
	if err == nil && h.released.Load() {
		err = ErrReleased
	}
	if err != nil {
		s.Close()
		return nil, err
	}
	w := &Watch{h: h, cache: c, reply: make(chan []byte), done: make(chan struct{})}
	detach := context.AfterFunc(h.client.life, s.Close)
	go func() {
		defer close(w.done)
		defer detach()
		defer s.Close()
		w.err = w.read(receive)
		if ended != nil {
			ended(w.err)
		}
	}()
	return w, nil
}

func (w *Watch) Close()      { w.cache.session.Close() }
func (w *Watch) Wait() error { <-w.done; return w.err }

func (w *Watch) read(receive func(Event)) error {
	s := w.cache.session
	for {
		b, err := s.readFrame()
		if err != nil {
			return err
		}
		d := decoder{Reader: bytes.NewReader(b)}
		ch, kind := d.number(32), d.number(32)
		switch {
		case ch == w.cache.id && kind == noStorageMembers:
			if err := decodeNoStorage(&d, s.cacheVersion()); err != nil {
				return err
			}
			return errNoStorage
		case ch == w.cache.id && kind == mapEvent:
			event, err := decodeEvent(&d, s.cacheVersion())
			if err != nil {
				return err
			}
			receive(event)
		case ch == 0 && kind == notifyClosed:
			id, err := closedChannel(&d)
			if err != nil || id != w.cache.id {
				return errWire
			}
			receive(Event{Destroyed: true})
			if !w.destroying.Load() {
				return ErrReleased
			}
		case ch == w.cache.id && (kind == 0 || kind == partial) ||
			w.destroying.Load() && ch == s.serviceID && kind == 0:
			if !w.pending.Swap(false) {
				return errWire
			}
			select {
			case w.reply <- b:
			case <-s.closed:
				return net.ErrClosed
			}
		default:
			return errWire
		}
	}
}

func (w *Watch) Change(ctx context.Context, key, filter []byte, id int64, add, lite, prime bool) error {
	s := w.cache.session
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.unlock()
	if w.h.released.Load() {
		return ErrReleased
	}
	ch := w.cache.id
	s.next++
	var m message
	offset, code := int64(2), int64(listenerKey)
	if key != nil {
		k, err := w.h.key(key)
		if err != nil {
			return err
		}
		m = request(ch, code, s.cacheVersion(), s.next)
		m.ints(1)
		m.binary(k)
	} else {
		if id <= 0 || prime {
			return errWire
		}
		code = listenerFilter
		m = request(ch, code, s.cacheVersion(), s.next)
		if err := m.control(1, filter); err != nil {
			return err
		}
		m.ints(2, pofInt64, id)
		offset = 3
	}
	if add {
		m.ints(offset, pofTrue)
	}
	if lite {
		m.ints(offset+1, pofTrue)
	}
	if prime {
		m.ints(offset+3, pofTrue)
	}
	m.cacheTrace(ctx, code, s.cacheVersion())
	return w.exchange(ctx, m, func(b []byte) error { return decodeAck(b, ch, s.cacheVersion(), s.next) })
}

// Scan runs a view image or repair on the same channel as its acknowledged
// registrations. Neither a continuation nor a reconnect can migrate it to
// a foreground connection. Only an extraction processor is used here.
func (w *Watch) Scan(ctx context.Context, filter, extractor []byte, keysOnly bool, emit func([]byte, []byte) error) error {
	op, err := w.h.scan(filter, extractor, keysOnly)
	if err != nil {
		return err
	}
	s := w.cache.session
	if err = s.acquire(ctx); err != nil {
		return err
	}
	defer s.unlock()
	var page reply
	for {
		if w.h.released.Load() {
			return ErrReleased
		}
		s.next++
		m := op.request(ctx, w.cache.id, s.cacheVersion(), s.next, page.cookie)
		err = w.exchange(ctx, m, func(frame []byte) error {
			var decodeErr error
			page, decodeErr = op.decode(frame, w.cache.id, partial, s.cacheVersion(), s.next)
			return decodeErr
		})
		if err != nil {
			return err
		}
		for _, row := range page.rows {
			if w.h.released.Load() {
				return ErrReleased
			}
			if s.IsClosed() {
				return net.ErrClosed
			}
			if err = contextError(ctx); err != nil {
				return err
			}
			if err = emit(row.Key, row.Value); err != nil {
				return err
			}
		}
		if page.cookie == nil {
			return nil
		}
	}
}

// The session gate permits exactly one response route at a time.
func (w *Watch) exchange(ctx context.Context, m message, decode func([]byte) error) error {
	return w.send(ctx, m, false, decode)
}

func (w *Watch) send(ctx context.Context, m message, mutation bool, decode func([]byte) error) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s := w.cache.session
	b, err := m.frame()
	if err != nil {
		return err
	}
	if err = contextError(ctx); err != nil {
		return err
	}
	// A late ACK cannot restore a canceled ownership change. Retire the
	// entire generation so only committed registrations can be restored.
	stop := context.AfterFunc(ctx, s.Close)
	defer stop()
	w.pending.Store(true)
	n, err := s.conn.Write(b)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	if err == nil {
		select {
		case frame := <-w.reply:
			err = decode(frame)
		case <-w.done:
			err = w.err
		case <-ctx.Done():
			err = contextError(ctx)
		}
	}
	if err != nil || ctx.Err() != nil {
		s.Close()
		if ctx.Err() != nil {
			err = contextError(ctx)
		}
		if mutation && !errors.Is(err, errRejected) {
			return errors.Join(ErrUncertain, err)
		}
	}
	return err
}

func decodeAck(b []byte, ch, version, id int64) error {
	d := decoder{Reader: bytes.NewReader(b)}
	field, err := d.responseHeader(ch, 0, version, id, false)
	if err != nil {
		return err
	}
	if version == serviceMin || version == serviceCurrent {
		// CacheService.DestroyCache confirms completion with Boolean.TRUE.
		d.expect(pofBoolean, 1)
	} else {
		d.expect(pofNull)
	}
	d.endResponse(version, 0)
	if field != 3 || d.err != nil || d.Len() != 0 {
		return errWire
	}
	return nil
}

// Prime obtains a single initial event on an isolated proxy. The Java
// listener proxy remembers priming per key and suppresses old values on
// subsequent ordinary updates. Keep the long-lived registration ordinary.
func (h *Handle) Prime(ctx context.Context, key []byte) (Event, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	events := make(chan Event, 1)
	w, err := h.Watch(ctx, func(e Event) {
		if e.Priming && bytes.Equal(e.Key, key) {
			select {
			case events <- e:
			default:
			}
		}
	}, nil)
	if err != nil {
		return Event{}, err
	}
	defer func() { w.Close(); _ = w.Wait() }()
	if err = w.Change(ctx, key, nil, 0, true, false, true); err != nil {
		return Event{}, err
	}
	select {
	case e := <-events:
		return e, nil
	case <-w.done:
		return Event{}, w.err
	case <-ctx.Done():
		return Event{}, context.Cause(ctx)
	}
}

func (h *Handle) Truncate(ctx context.Context) error {
	op := operation{code: clearCache, mutation: true, truncate: true}
	op.fields.ints(1, pofTrue)
	_, _, err := h.execute(ctx, op, nil, nil)
	return err
}

func (h *Handle) Destroy(ctx context.Context) error {
	return h.client.run(ctx, func(ctx context.Context, s *Session) error {
		if err := h.bind(ctx, s); err != nil {
			return err
		}
		s.next++
		m := request(s.serviceID, destroyCache, s.serviceVersion(), s.next)
		if err := m.field(1, h.name); err != nil {
			return err
		}
		m.serviceTrace(ctx, s.serviceVersion())
		_, err := s.exchangeWith(ctx, m, 0, true, func(frame []byte) (reply, error) {
			return reply{}, decodeAck(frame, s.serviceID, s.serviceVersion(), s.next)
		})
		if err == nil {
			h.Deactivate()
			s.retire(s.caches[h.name])
		}
		return err
	})
}

// Foreground channels never register entry listeners. Their unsolicited
// lifecycle markers can precede unrelated responses, including the ACK
// for a destroy. An observing channel processes the lifecycle callback.
func (s *Session) readResponse() ([]byte, error) {
	for {
		b, err := s.readFrame()
		if err != nil {
			return nil, err
		}
		d := decoder{Reader: bytes.NewReader(b)}
		ch, kind := d.number(32), d.number(32)
		switch {
		case ch > 0 && kind == noStorageMembers:
			if err := decodeNoStorage(&d, s.cacheVersion()); err != nil {
				return nil, err
			}
		case ch != 0 && kind == mapEvent:
			e, err := decodeEvent(&d, s.cacheVersion())
			if err != nil || !e.Truncated {
				return nil, errWire
			}
		case ch == 0 && kind == notifyClosed:
			ch, err = closedChannel(&d)
			if err != nil {
				return nil, err
			}
		default:
			return b, nil
		}
		known := slices.Contains(s.retired, ch)
		for _, c := range s.caches {
			if c.id == ch {
				known = true
				c.pageEpoch.Add(1)
				if kind == notifyClosed {
					c.destroyed = true
				}
				break
			}
		}
		if !known {
			return nil, errWire
		}
	}
}
