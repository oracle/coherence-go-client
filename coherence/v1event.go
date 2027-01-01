/*
 * Copyright (c) 2024, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"

// newMapEvent creates and returns a pointer to a new [MapEvent].
func newMapEventV1[K comparable, V any](source NamedMap[K, V], response *pb1.MapEventMessage) *mapEvent[K, V] {
	return &mapEvent[K, V]{
		source:        source,
		transformed:   response.TransformationState == pb1.MapEventMessage_TRANSFORMED,
		eventType:     listenerEventType(response.Id, response.Priming, response.Synthetic),
		keyBytes:      &response.Key,
		oldValueBytes: &response.OldValue,
		newValueBytes: &response.NewValue,
		hasExpiry:     true,
		isExpired:     response.Expired,
		isSynthetic:   response.Synthetic,
		isPriming:     response.Priming,
	}
}
