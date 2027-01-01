/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"fmt"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

var (
	errPOFSubscription = fmt.Errorf("%w: POF messaging filters and transformers", pof.ErrUnsupported)
	errPOFNullMessage  = fmt.Errorf("%w: null POF message", pof.ErrUnsupported)
	errPOFRawMessage   = fmt.Errorf("%w: opaque POF message", pof.ErrUnsupported)
)

func checkMessageType[V any](s *Session) error {
	if s.GetTransport() == TransportExtend && !s.sessOpts.POFMessaging {
		return ErrUnsupportedOperation
	}
	if s.sessOpts.Format != "pof" {
		return nil
	}
	if !s.sessOpts.POFMessaging {
		return errPOFMessaging
	}
	if reflect.TypeFor[V]() == reflect.TypeFor[pof.RawValue]() {
		return errPOFRawMessage
	}
	return nil
}

// Queue absence and an empty topic batch are signalled by their envelopes.
// A missing or null value in a present message must never look like either.
type portableMessage[V any] struct{ pof.Serializer[V] }

func messageSerializer[V any](s *Session) Serializer[V] {
	if s.sessOpts.Format == "pof" {
		return portableMessage[V]{pof.NewSerializer[V](s.pofCodec)}
	}
	return sessionSerializer[V](s)
}

func (s portableMessage[V]) Serialize(value V) ([]byte, error) {
	switch any(value).(type) {
	case pof.RawValue, *pof.RawValue:
		return nil, errPOFRawMessage
	}
	b, err := s.Serializer.Serialize(value)
	if err != nil {
		return nil, err
	}
	if len(b) == 2 && b[0] == 0x15 && b[1] == 0x64 {
		return nil, errPOFNullMessage
	}
	return b, nil
}

func (s portableMessage[V]) Deserialize(data []byte) (*V, error) {
	v, err := s.Serializer.Deserialize(data)
	if err == nil && v == nil {
		return nil, errPOFNullMessage
	}
	return v, err
}
