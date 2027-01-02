/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	legacy "github.com/oracle/coherence-go-client/v2/proto"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// A view or one-shot prime owns a stream. Its filter IDs, ACKs and cache
// ID cannot alias an identical subscription on another stream. No
// application callbacks or value deserializers run on this receive path.
type viewObserver struct {
	prime       func(int32, *pb.MapEventMessage)
	primeLegacy func(*legacy.MapEventResponse)
	projected   bool
	cacheID     int32
	event       func(ids []int64, kind int32, key, value []byte)
	lifecycle   func(MapLifecycleEventType)
	lost        func(error)
}

func (o *viewObserver) receive(r *pb.NamedCacheResponse) {
	switch r.Type {
	case pb.ResponseType_Truncated:
		o.lifecycle(Truncated)
	case pb.ResponseType_Destroyed:
		o.lifecycle(Destroyed)
	case pb.ResponseType_MapEvent:
		if r.Message == nil {
			o.lost(errors.New("missing map event"))
			return
		}
		e, err := unwrapMapEvent(r)
		if err != nil {
			o.lost(err)
			return
		}
		if o.prime != nil {
			o.prime(r.CacheId, e)
			return
		}
		o.deliver(e.FilterIds, e.Id, e.Key, e.NewValue, e.TransformationState == pb.MapEventMessage_TRANSFORMED)
	}
}

func (o *viewObserver) deliver(ids []int64, kind int32, key, value []byte, transformed bool) {
	// An ordinary event never supplies a server projection. Ambiguous
	// upserts are resolved by the existing bounded filtered repair.
	if o.projected && !transformed {
		value = nil
	}
	o.event(ids, kind, key, value)
}

type viewStream[K comparable, V any] struct {
	server     *serverProjection
	keysOnly   bool
	watch      *extend.Watch
	bc         *baseClient[K, V]
	legacy     *mapEventManager[K, V]
	manager    *streamManagerV1
	stream     *listenerStream
	cancel     func()
	groups     [2]listenerGroup[K, V]
	registered int
}

func (s *viewStream[K, V]) open(ctx context.Context, source NamedMap[K, V], observer *viewObserver) error {
	if s.bc.extend != nil {
		w, stream, err := watchStream(ctx, s.bc.extend, func(e extend.Event) {
			switch {
			case e.Truncated:
				observer.lifecycle(Truncated)
			case e.Destroyed:
				observer.lifecycle(Destroyed)
			default:
				observer.deliver(e.Filters, e.ID, e.Key, e.New, e.Transformed)
			}
		}, observer.lost)
		if err != nil {
			return err
		}
		s.watch, s.cancel = w, w.Close
		s.stream = stream
		return nil
	}
	if s.bc.getProtocolVersion() == 0 {
		// A one-shot prime has a single budget for INIT, registration and
		// delivery. A persistent view must outlive its construction context.
		parent := context.Background()
		var init context.Context
		if observer.primeLegacy != nil {
			parent, init = ctx, ctx
		}
		manager, err := startMapEvents(parent, source, s.bc, observer, init)
		if err != nil {
			return err
		}
		s.legacy = manager
		s.stream = &manager.eventStream.listenerStream
		s.cancel = manager.close
		return nil
	}
	m := &streamManagerV1{session: s.bc.session, proxyProtocol: cacheServiceProtocol, requests: make(map[int64]proxyRequestChannel), view: observer}
	if err := m.openStream(ctx); err != nil {
		return err
	}
	s.manager = m
	s.stream = &m.eventStream.listenerStream
	s.cancel = m.eventStream.cancel
	req, err := m.newEnsureCacheRequest(s.bc.name)
	if err != nil {
		return err
	}
	result, err := m.cacheResponse(ctx, req, pb.NamedCacheRequestType_EnsureCache)
	if err != nil {
		return err
	}
	observer.cacheID = result.CacheId
	return nil
}

func (s *viewStream[K, V]) subscribe(ctx context.Context, predicate filters.Filter) error {
	add := filters.MaskInserted | filters.MaskUpdatedEntered
	if !s.keysOnly {
		add |= filters.MaskUpdatedWithin
	}
	for i, mask := range []filters.MapEventMask{
		filters.MaskDeleted | filters.MaskUpdatedLeft,
		add,
	} {
		var frame []byte
		var err error
		if i == 1 && s.server != nil {
			frame = s.server.upsert
		} else {
			frame, err = s.bc.session.encodeControl(filters.NewEventFilter(mask, predicate))
			if err != nil {
				return err
			}
		}
		g := &s.groups[i]
		g.filter, g.lite = frame, i == 0 || s.keysOnly
		if err = s.change(ctx, g, true); err != nil {
			return fmt.Errorf("subscribe view mask %#x: %w", int(mask), err)
		}
		s.registered++
	}
	return nil
}

func (s *viewStream[K, V]) change(ctx context.Context, g *listenerGroup[K, V], subscribe bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.watch != nil {
		return s.watch.Change(ctx, nil, g.filter, g.filterID, subscribe, g.lite, false)
	}
	var op *pendingAck
	var err error
	if s.legacy != nil {
		op, err = s.legacy.sendListener(g, subscribe, g.lite, false)
	} else {
		op, err = s.manager.sendListener(ctx, s.bc.name, subscribe, ensureKeyOrFilterGrpcV1(nil, g.filter), g.lite, false, false, g.filterID)
	}
	if err != nil {
		return err
	}
	return op.wait(ctx)
}

func (s *viewStream[K, V]) close() {
	if s.stream == nil {
		return
	}
	select {
	case <-s.stream.done:
		return
	default:
	}
	// Roll back even if registration two failed. A bounded cleanup context
	// is independent of the expired construction or recovery deadline.
	ctx, cancel := context.WithTimeout(context.Background(), min(2*time.Second, s.bc.session.GetRequestTimeout()))
	defer cancel()
	stop := context.AfterFunc(ctx, s.cancel)
	for i := s.registered - 1; i >= 0; i-- {
		if err := s.change(ctx, &s.groups[i], false); err != nil {
			break
		}
	}
	stop()
	s.cancel()
	<-s.stream.done
}

func (s *viewStream[K, V]) query(ctx context.Context, frame []byte, emit func([]byte, []byte) error) error {
	if s.server != nil {
		return s.queryProjection(ctx, frame, emit)
	}
	if s.keysOnly {
		return s.queryKeys(ctx, frame, emit)
	}
	if s.watch != nil {
		return s.watch.Scan(ctx, frame, nil, false, emit)
	}
	if s.manager != nil {
		return s.manager.queryEntries(ctx, s.bc.name, frame, nil, emit)
	}
	return s.bc.queryEntries(ctx, frame, nil, emit)
}

func (s *viewStream[K, V]) queryKeys(ctx context.Context, filter []byte, emit func([]byte, []byte) error) error {
	if s.watch != nil {
		return s.watch.Scan(ctx, filter, nil, true, emit)
	}
	return s.bc.queryScalar(ctx, s.manager, pb.NamedCacheRequestType_QueryKeys, filter, nil, emit)
}
