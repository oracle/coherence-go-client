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
	"math/rand/v2"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// System POF IDs from coherence-pof-config.xml. The simple queue and deque
// use the same single-partition cache layout. Paged queues do not.
const (
	maybePaged       = 792
	queueKey         = 840
	queueOfferResult = 841
	queuePollResult  = 842
	queuePoll        = 844
	queueOffer       = 845
	queuePeek        = 846
)

var (
	ErrQueueLayout   = errors.New("expected a provisioned simple Extend queue")
	ErrOfferRejected = errors.New("Extend queue rejected the offer")
)

// Queue owns a single, non-migrating NamedCache channel. The same reader
// handles the index probe, operations and unsolicited lifecycle messages.
type Queue struct {
	w    *Watch
	hash int32
}

func (c *Client) OpenQueue(ctx context.Context, name string, event func(Event), ended func(error)) (*Queue, error) {
	h := Handle{client: c, name: name}
	w, err := h.Watch(ctx, event, ended)
	if err != nil {
		return nil, err
	}
	q := &Queue{w: w, hash: int32(^crc32.ChecksumIEEE([]byte(name)))}
	if err = q.checkLayout(ctx); err != nil {
		q.Close()
		return nil, err
	}
	return q, nil
}

// Java MaybePagedQueueProcessor returns false only for the simple queue
// index. True means paged and null is unknown. Never add an index to a
// caller-supplied cache. A peek also exercises the actual queue processor.
func (q *Queue) checkLayout(ctx context.Context) error {
	var probe message
	probe.ints(maybePaged, 1, -1)
	err := q.invoke(ctx, math.MaxInt64, probe, false, func(b []byte) error {
		if !bytes.Equal(b, []byte{external, 0x4a, 0}) {
			return ErrQueueLayout
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, errRejected) {
			return errors.Join(ErrQueueLayout, err)
		}
		return err
	}
	_, err = q.Read(ctx, false, false)
	return err
}

func (q *Queue) Close()       { q.w.Close() }
func (q *Queue) Closed() bool { return q.w.cache.session.IsClosed() }

// QueueKey.calculateQueueHash uses the complemented CRC of the UTF-8 name.
// The associated key is a boxed Integer. Keep its explicit POF width even
// for small values. The actual key still contains the signed long ID.
func queueRoutingKey(hash int32, id int64) ([]byte, error) {
	var key, associated message
	key.ints(external, queueKey, 0, 0, pofInt32, int64(hash), 1, pofInt64, id, -1)
	associated.ints(external, pofInt32, int64(hash))
	return decorate(key, associated)
}

func (q *Queue) invoke(ctx context.Context, id int64, processor message, mutation bool, decode func([]byte) error) error {
	k, err := queueRoutingKey(q.hash, id)
	if err != nil {
		return err
	}
	op := operation{code: invoke, mutation: mutation}
	op.fields.ints(1)
	op.fields.binary(k)
	op.fields.ints(2)
	op.fields = append(op.fields, processor...)
	return q.call(ctx, op, func(r reply) error { return decode(r.value.Bytes()) })
}

func (q *Queue) call(ctx context.Context, op operation, decode func(reply) error) error {
	w := q.w
	s := w.cache.session
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.unlock()
	ch := w.cache.id
	s.next++
	m := op.request(ctx, ch, s.cacheVersion(), s.next, nil)
	return w.send(ctx, m, op.mutation, func(b []byte) error {
		r, err := op.decode(b, ch, 0, s.cacheVersion(), s.next)
		if err != nil {
			return err
		}
		return decode(r)
	})
}

func (q *Queue) Size(ctx context.Context) (int32, error) {
	var n int32
	err := q.call(ctx, operation{code: size}, func(r reply) error {
		n = int32(r.count)
		return nil
	})
	return n, err
}

func (q *Queue) Clear(ctx context.Context) error {
	return q.call(ctx, operation{code: clearCache, mutation: true}, func(reply) error { return nil })
}

func (q *Queue) Destroy(ctx context.Context) error {
	w := q.w
	s := w.cache.session
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.unlock()
	s.next++
	m := request(s.serviceID, destroyCache, s.serviceVersion(), s.next)
	if err := m.field(1, w.cache.name); err != nil {
		return err
	}
	m.serviceTrace(ctx, s.serviceVersion())
	w.destroying.Store(true)
	defer w.Close()
	return w.send(ctx, m, true, func(b []byte) error {
		return decodeAck(b, s.serviceID, s.serviceVersion(), s.next)
	})
}

// Following QueueKey.randomHead/randomTail, only the sign selects the end.
// The processor assigns the real index atomically on the storage owner.
func (q *Queue) Offer(ctx context.Context, head bool, value []byte, ttl int64) (int64, error) {
	if len(value) < 2 || value[0] != external || value[1] == 0x64 || len(value) > maxFrame || ttl < -1 {
		return 0, errors.New("invalid Extend queue value or expiry")
	}
	// #nosec G404 -- a queue invocation key is only a lock distribution hint.
	key := int64(rand.Int32N(math.MaxInt32)) + 1
	if head {
		key = -key
	}
	var agent message
	agent.ints(queueOffer, 2, 0)
	agent.binary(value)
	agent.ints(1, pofNull)
	if ttl != 0 {
		agent.ints(2, pofInt64, ttl)
	}
	agent.ints(-1)
	var index int64
	var accepted bool
	err := q.invoke(ctx, key, agent, true, func(b []byte) error {
		var err error
		index, accepted, err = decodeQueueOffer(b)
		return err
	})
	if err != nil {
		return 0, err
	}
	if !accepted {
		return 0, ErrOfferRejected
	}
	return index, nil
}

func decodeQueueOffer(b []byte) (int64, bool, error) {
	d := decoder{Reader: bytes.NewReader(b)}
	d.expect(external, queueOfferResult, 1, 0, pofInt64)
	id := d.number(64)
	d.expect(1)
	status := d.boxedInt()
	d.expect(-1)
	if d.err != nil || d.Len() != 0 || status < 1 || status > 3 || status == 1 && id == math.MinInt64 {
		return 0, false, errWire
	}
	// 2 = capacity, 3 = retry. Neither confirms an insertion or triggers
	// a second offer.
	return id, status == 1, nil
}

func (q *Queue) Read(ctx context.Context, tail, poll bool) ([]byte, error) {
	id := int64(math.MaxInt64) // QueueKey.ID_HEAD
	if tail {
		id = math.MinInt64 // QueueKey.ID_TAIL
	}
	op := int64(queuePeek)
	if poll {
		op = queuePoll
	}
	var agent message
	agent.ints(op, 1, -1)
	var value []byte
	err := q.invoke(ctx, id, agent, poll, func(b []byte) error {
		var err error
		value, err = decodeQueuePoll(b)
		return err
	})
	if err != nil {
		return nil, err
	}
	return value, nil
}

func decodeQueuePoll(b []byte) ([]byte, error) {
	d := decoder{Reader: bytes.NewReader(b)}
	d.expect(external, queuePollResult, 1, 0, pofInt64)
	id := d.number(64)
	var value []byte
	if id != math.MinInt64 {
		d.expect(1)
		value = d.blob(pofBinary)
		if _, err := pof.NewRawValue(value); err != nil || len(value) < 2 || value[1] == 0x64 {
			return nil, fmt.Errorf("%w: invalid queue element", errWire)
		}
	}
	d.expect(-1)
	if d.err != nil || d.Len() != 0 {
		return nil, errWire
	}
	return value, nil
}
