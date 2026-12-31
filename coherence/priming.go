/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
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
