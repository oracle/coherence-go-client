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
	"io"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

const (
	ensureTopic            = 5
	ensurePublisher        = 8
	ensureSimpleSubscriber = 12
)

var (
	ErrTopicsUnavailable = errors.New("Extend Topics profile unavailable")
	ErrNotOwner          = errors.New("Extend subscriber no longer owns the delivered position")
	ErrRejectedCommit    = errors.New("Extend commit rejected")
)

// TopicChannel owns exactly one accepted channel on a dedicated connection.
// Neither a cache generation nor a new subscriber can inherit its pending
// requests, positions or ownership. The reader is the only writer of pending
// delivery state. A session gate admits one request at a time.
type TopicChannel struct {
	client       *Client
	s            *Session
	id, kind     int64
	name, group  string
	MemberID     int64
	ChannelCount int32
	batchBytes   int64
	stop         func() bool
	pending      atomic.Pointer[topicRequest]
	done         chan struct{}
	err          error
	delivered    map[delivery]struct{}
	lastCommit   map[int32]Position
	allocation   atomic.Uint64
	selected     []int32
}

type delivery struct {
	channel  int32
	position Position
}

type topicRequest struct {
	channel, id   int64
	destroy, seek bool
	decode        func(*decoder)
	result        chan struct{}
}

func (c *Client) Topic(ctx context.Context, name string, count int32) (*TopicChannel, error) {
	return c.openTopic(ctx, name, ensureTopic, count, "", nil)
}
func (c *Client) Publisher(ctx context.Context, name string, count int32) (*TopicChannel, error) {
	return c.openTopic(ctx, name, ensurePublisher, count, "", nil)
}
func (c *Client) Subscriber(ctx context.Context, name, group string, channels []int32) (*TopicChannel, error) {
	return c.openTopic(ctx, name, ensureSimpleSubscriber, 0, group, channels)
}

func (c *Client) openTopic(ctx context.Context, name string, kind int64, count int32, group string, channels []int32) (*TopicChannel, error) {
	if strings.TrimSpace(name) == "" || count < 0 || len(channels) > maxTopicBatch {
		return nil, errors.New("invalid Extend topic options")
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.life, cancel)
	defer func() { stop(); cancel() }()
	if c.IsClosed() {
		return nil, net.ErrClosed
	}
	s, err := c.topicConnect(ctx)
	if err != nil {
		if errors.Is(err, errRejected) {
			return nil, fmt.Errorf("%w: %w", ErrTopicsUnavailable, err)
		}
		return nil, err
	}
	t := &TopicChannel{client: c, s: s, name: name, kind: kind, group: group, done: make(chan struct{})}
	t.stop = context.AfterFunc(c.life, s.Close)
	if err = t.ensure(ctx, count, channels); err != nil {
		t.Close()
		return nil, err
	}
	return t, nil
}

// Ensure and accept are synchronous. Only after acceptance can this handle
// receive unsolicited notifications. Connections never offer cache protocols.
func (t *TopicChannel) ensure(ctx context.Context, count int32, channels []int32) error {
	s := t.s
	s.next++
	m := request(s.serviceID, t.kind, 1, s.next)
	if err := m.field(1, t.name); err != nil {
		return err
	}
	if t.kind == ensurePublisher && count > 0 {
		m.ints(10, pofInt32, int64(count))
	}
	if t.kind == ensureSimpleSubscriber {
		t.delivered = make(map[delivery]struct{})
		t.selected = slices.Clone(channels)
		slices.Sort(t.selected)
		t.lastCommit = make(map[int32]Position)
		m.ints(12, pofTrue) // CompleteOnEmpty
		if t.group != "" {
			if err := m.field(13, t.group); err != nil {
				return err
			}
		}
		if len(channels) > 0 {
			if err := m.field(14, channels); err != nil {
				return err
			}
		}
	}
	_, err := s.exchangeWith(ctx, m, 0, true, func(frame []byte) (reply, error) {
		d := decoder{Reader: bytes.NewReader(frame)}
		if err := d.topicHeader(s.serviceID, s.next, false); err != nil {
			return reply{}, err
		}
		d.opened(t)
		return reply{}, d.topicEnd()
	})
	if err != nil {
		return fmt.Errorf("ensure Extend topic channel: %w", err)
	}
	if t.kind == ensureTopic && count > 0 {
		s.next++
		m = request(s.serviceID, 4, 1, s.next)
		if err = m.field(1, t.name); err != nil {
			return err
		}
		m.ints(2, pofInt32, int64(count), 3, pofInt32, int64(count))
		_, err = s.exchangeWith(ctx, m, 0, true, func(frame []byte) (reply, error) {
			d := decoder{Reader: bytes.NewReader(frame)}
			if err := d.topicHeader(s.serviceID, s.next, false); err != nil {
				return reply{}, err
			}
			t.ChannelCount = d.boxedInt()
			if t.ChannelCount < count {
				return reply{}, errWire
			}
			return reply{}, d.topicEnd()
		})
		if err != nil {
			return err
		}
	}
	s.next++
	m = request(0, acceptChannel, messaging, s.next)
	m.ints(1, pofInt32, t.id)
	m.token(2, s.identity)
	r, err := s.exchange(ctx, m, 0, acceptChannelResponse, messaging, nil, false)
	if err != nil {
		return err
	}
	if r.channel != t.id {
		return errWire
	}
	return s.conn.SetDeadline(time.Time{})
}

func (d *decoder) topicHeader(channel, id int64, seek bool) error {
	field, err := d.responseHeader(channel, 0, 1, id, false)
	if err != nil {
		return err
	}
	if seek {
		if field != 2 {
			return errWire
		}
		d.expect(entrySetFormat, 5)
		return d.err
	}
	if field != 3 {
		return errWire
	}
	return nil
}
func (d *decoder) topicEnd() error {
	d.expect(-1)
	if d.err != nil {
		return d.err
	}
	if d.Len() != 0 {
		return errWire
	}
	return nil
}

func (t *TopicChannel) ID() int32    { return int32(t.id) }
func (t *TopicChannel) Closed() bool { return t.s.IsClosed() }
func (t *TopicChannel) Close()       { t.stop(); t.s.Close() }

// Start must be called exactly once after the owner is installed. Callbacks
// must not block the reader waiting for a reply on this same connection.
func (t *TopicChannel) Start(notify func(string)) {
	t.client.topicChannels.Add(1)
	go func() {
		t.err = t.readTopics(notify)
		t.Close()
		t.client.topicChannels.Add(-1)
		close(t.done)
		notify("Closed")
	}()
}

func (t *TopicChannel) readTopics(notify func(string)) error {
	for {
		frame, err := t.s.readFrame()
		if err != nil {
			return err
		}
		d := decoder{Reader: bytes.NewReader(frame)}
		ch, kind := d.number(32), d.number(32)
		if d.err != nil {
			return errWire
		}
		if kind == 0 {
			r := t.pending.Swap(nil)
			if r == nil || r.channel != ch {
				return errWire
			}
			d = decoder{Reader: bytes.NewReader(frame)}
			if err = d.topicHeader(ch, r.id, r.seek); err != nil {
				return err
			}
			r.decode(&d)
			if err = d.topicEnd(); err != nil {
				return err
			}
			r.result <- struct{}{}
			continue
		}
		event, terminal, err := t.notification(ch, kind, &d)
		if err != nil {
			return err
		}
		if event != "" {
			notify(event)
		}
		if terminal {
			// DestroyEvent and NotifyChannelClosed can precede the matching
			// service reply. Neither confirms the destroy request by itself.
			if r := t.pending.Load(); r == nil || !r.destroy {
				return net.ErrClosed
			}
		}
	}
}

func (t *TopicChannel) notification(ch, kind int64, d *decoder) (string, bool, error) {
	if ch == 0 && kind == notifyClosed {
		id, err := closedChannel(d)
		if err != nil || id != t.id {
			return "", false, errWire
		}
		return "", true, nil
	}
	if ch != t.id {
		return "", false, errWire
	}
	d.expect(1)
	switch {
	case t.kind == ensureTopic && kind == 4:
		// The stock proxy can omit the topic name on this dedicated channel.
		d.expect(0)
		switch d.number(32) {
		case pofNull:
		case pofString:
			_ = d.readBlob()
		default:
			return "", false, errWire
		}
		if d.Len() > 1 {
			d.expect(1)
			if string(d.blob(pofString)) != t.name {
				return "", false, errWire
			}
		}
		return "Destroyed", true, d.topicEnd()
	case t.kind == ensurePublisher && kind == 6:
		d.expect(10)
		event := d.topicEnum(publisherEvent)
		if d.Len() > 1 {
			d.expect(20, pofUniformArray, pofInt32)
			d.channels(true)
		}
		switch event {
		case "Connected", "ChannelsFreed":
			return event, false, d.topicEnd()
		case "Destroyed", "Released", "Disconnected":
			return event, true, d.topicEnd()
		}
	case t.kind == ensureSimpleSubscriber && kind == 25:
		// SubscriberConnector.SubscriberEvent.Type ordinal. GroupDestroyed
		// is zero and can be omitted. Channel lists are primitive POF arrays
		// (populated) or uniform collections (allocated).
		i := d.number(32)
		typ := int32(0)
		if i == 10 {
			typ = d.boxedInt()
			i = d.number(32)
		}
		if i == 11 {
			d.expect(pofUniformArray, pofInt32)
			d.channels(true)
			i = d.number(32)
		}
		var allocated []int32
		if i == 12 {
			d.expect(pofUniformCollection, pofInt32)
			allocated = d.channels(true)
			i = d.number(32)
		}
		if d.err != nil || i != -1 || d.Len() != 0 {
			return "", false, errWire
		}
		if typ == 1 || typ == 2 || typ == 8 {
			// Multi-request navigation must not cross an allocation change
			// or a connector disconnect on the same TCP connection.
			t.allocation.Add(1)
		}
		switch typ {
		case 0:
			return "GroupDestroyed", true, nil
		case 1:
			t.restrict(allocated)
			return "ChannelAllocation", false, nil
		case 2:
			clear(t.delivered)
			clear(t.lastCommit)
			return "ChannelsLost", false, nil
		case 3:
			return "ChannelPopulated", false, nil
		case 4:
			return "ChannelHead", false, nil
		case 5:
			return "Unsubscribed", true, nil
		case 6:
			return "Destroyed", true, nil
		case 7:
			return "Released", true, nil
		case 8:
			// A Java connector can disconnect and reacquire storage
			// while the subscriber proxy and its TCP channel stay open.
			clear(t.delivered)
			clear(t.lastCommit)
			return "Disconnected", false, nil
		}
	}
	return "", false, errWire
}

func (t *TopicChannel) call(ctx context.Context, serviceCall bool, op int64, fields message, mutation bool, decode func(*decoder)) error {
	if err := t.s.acquire(ctx); err != nil {
		return err
	}
	defer t.s.unlock()
	return t.exchange(ctx, serviceCall, op, fields, mutation, decode)
}

// The caller owns the connection gate. On cancellation the socket is
// retired. Wait for the reader to finish with any captured result before
// returning. A lost confirmation cannot initiate another offer or commit.
func (t *TopicChannel) exchange(ctx context.Context, serviceCall bool, op int64, fields message, mutation bool, decode func(*decoder)) error {
	return t.exchangeBound(ctx, serviceCall, op, fields, mutation, nil, decode)
}

func (t *TopicChannel) exchangeBound(ctx context.Context, serviceCall bool, op int64, fields message, mutation bool, allocation *uint64, decode func(*decoder)) error {
	s := t.s
	ch := t.id
	s.next++
	if serviceCall {
		ch = s.serviceID
	}
	m := request(ch, op, 1, s.next)
	if serviceCall {
		if err := m.field(1, t.name); err != nil {
			return err
		}
	}
	m = append(m, fields...)
	b, err := m.frame()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err = contextError(ctx); err != nil {
		return err
	}
	if s.IsClosed() {
		return net.ErrClosed
	}
	stop := context.AfterFunc(ctx, s.Close)
	defer stop()
	r := &topicRequest{channel: ch, id: s.next, decode: decode, destroy: serviceCall && op == 3, seek: !serviceCall && op == 23, result: make(chan struct{}, 1)}
	t.pending.Store(r)
	defer t.pending.Store(nil)
	if allocation != nil && *allocation != t.allocation.Load() {
		return ErrNotOwner
	}
	n, err := s.conn.Write(b)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	if err != nil {
		s.Close()
		<-t.done
	} else {
		select {
		case <-r.result:
			return nil
		case <-t.done:
			select {
			case <-r.result:
				return nil
			default:
			}
			err = t.err
		}
	}
	if ctx.Err() != nil {
		err = contextError(ctx)
	}
	if mutation && (r.seek || !errors.Is(err, errRejected)) {
		return fmt.Errorf("%w: %w", ErrUncertain, err)
	}
	return err
}
