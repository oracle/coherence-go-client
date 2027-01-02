/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	legacy "github.com/oracle/coherence-go-client/v2/proto"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// Resolve explicit sets into the same key registrations used for single
// keys. Both proxies label the resulting events by key. The set instance
// remains part of the registration, including when two sets overlap.
func (bc *baseClient[K, V]) changePrimingSet(ctx context.Context, l MapListener[K, V], filter filters.Filter, keys []any, action listenerAction, compensating *bool) error {
	type target struct {
		key   K
		frame []byte
	}
	targets := make([]target, 0, len(keys))
	if action == removeListener {
		// Use the frozen registration even if the caller changed a pointer key.
		// The change token excludes every other registry writer.
		for _, g := range bc.listeners.keys {
			if _, ok := g.listeners[listenerOwner{g, l, filter}]; ok {
				targets = append(targets, target{g.representative, g.key})
			}
		}
	} else {
		seen := make(encodedKeySet, len(keys))
		for _, raw := range keys {
			key, ok := raw.(K)
			if !ok {
				return errors.New("priming key does not match the map key type")
			}
			frame, err := bc.keySerializer.Serialize(key)
			if err != nil {
				return err
			}
			if _, exists := seen[string(frame)]; exists {
				return errors.New("duplicate priming key")
			}
			seen[string(frame)] = struct{}{}
			decoded, err := bc.keySerializer.Deserialize(frame)
			if err != nil {
				return err
			}
			if decoded == nil {
				return errors.New("missing priming key")
			}
			targets = append(targets, target{*decoded, frame})
		}
	}
	for i, t := range targets {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if !bc.listeners.set.recovery.available() {
			return ErrListenerUnavailable
		}
		if err := bc.changeOne(ctx, l, &t.key, t.frame, filter, action, compensating); err != nil {
			return fmt.Errorf("priming key %d of %d: %w", i+1, len(targets), err)
		}
	}
	return nil
}

// restorePrimes runs under the listener change token after the ordinary
// registrations have been acknowledged. Delivery remains paused until the
// whole generation is ready. Extend primes during watch restoration.
func (bc *baseClient[K, V]) restorePrimes(ctx context.Context) error {
	if bc.extend != nil || !bc.listenerActive() {
		return nil
	}
	for _, g := range bc.listeners.keys {
		for _, flags := range g.listeners {
			if flags.priming {
				if err := bc.primeGRPC(ctx, g.key, bc.listeners.set.routes[g.selector()].installed.synchronous); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}

// primeGRPC uses a temporary Events or SubChannel stream with its own
// registration and ACK. Never pass ordinary updates from that stream to
// shared listeners. The prime may precede or follow its acknowledgement.
func (bc *baseClient[K, V]) primeGRPC(ctx context.Context, key []byte, synchronous bool) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	type sample struct {
		id    int32
		event *mapEvent[K, V]
	}
	result := make(chan sample, 1)
	receive := func(id int32, e *mapEvent[K, V]) {
		if !e.isPriming {
			return
		}
		select {
		case result <- sample{id, e}:
		default:
			cancel(errors.New("duplicate priming event"))
		}
	}
	observer := &viewObserver{
		primeLegacy: func(e *legacy.MapEventResponse) { receive(0, newMapEvent(bc.grpcSource, e)) },
		prime:       func(id int32, e *pb.MapEventMessage) { receive(id, newMapEventV1(bc.grpcSource, e)) },
		lost:        func(err error) { cancel(err) },
		lifecycle:   func(MapLifecycleEventType) { cancel(ErrListenerUnavailable) },
	}
	stream := viewStream[K, V]{bc: bc}
	defer stream.close()
	if err := stream.open(ctx, bc.grpcSource, observer); err != nil {
		return err
	}
	var op *pendingAck
	var err error
	if stream.legacy != nil {
		op, err = stream.legacy.sendListener(&listenerGroup[K, V]{key: key}, true, false, true)
	} else {
		op, err = stream.manager.sendListener(ctx, bc.name, true, ensureKeyOrFilterGrpcV1(key, nil), false, synchronous, true, 0)
	}
	if err != nil {
		return err
	}
	if err = op.wait(ctx); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case got := <-result:
		e := got.event
		if got.id != observer.cacheID || e.transformed || e.eventType != EntryUpdated || !bytes.Equal(*e.keyBytes, key) {
			return errors.New("unexpected key priming response")
		}
		if !bc.listenerActive() {
			return ErrReleased
		}
		if err = context.Cause(ctx); err != nil {
			return err
		}
		bc.dispatchMapEvent(e, nil)
		return nil
	}
}
