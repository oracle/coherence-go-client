/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	"github.com/oracle/coherence-go-client/v2/internal/jsonresult"
)

const (
	jsonSerializationPrefix = 21
)

var _ Serializer[string] = JSONSerializer[string]{format: defaultFormat}

// Serializer defines how to serialize/ de-serialize objects.
type Serializer[T any] interface {
	// Serialize serializes an object of type T and returns the []byte representation.
	Serialize(object T) ([]byte, error)

	// Deserialize deserialized an object and returns the correct type of T.
	Deserialize(data []byte) (*T, error)

	// Format returns the format used for the serializer.
	Format() string
}

// NewSerializer returns a new [Serializer] based upon the format and the type.
func NewSerializer[T any](format string) Serializer[T] {
	if format == "pof" {
		return pof.NewSerializer[T](nil)
	}
	// Retain the historical JSON fallback for callers of the public factory.
	// NewSession validates the format before making any network requests.
	return JSONSerializer[T]{format: defaultFormat}
}

func sessionSerializer[T any](s *Session) Serializer[T] {
	if s.sessOpts.Format == "pof" {
		return pof.NewSerializer[T](s.pofCodec)
	}
	return JSONSerializer[T]{format: defaultFormat, numbers: s.sessOpts.JSONNumbers}
}

func processorDecoder[R any](s *Session) func([]byte) (*R, error) {
	if s.sessOpts.Format == "pof" {
		return pof.NewSerializer[R](s.pofCodec).DeserializeResult
	}
	return sessionSerializer[R](s).Deserialize
}

func (s *Session) queryOnlyError() error {
	const message = "key restrictions require a top-level query"
	if s.sessOpts.Format == "pof" {
		return fmt.Errorf("%w: %s", pof.ErrUnsupported, message)
	}
	return errors.New(message)
}

func (s *Session) serializeControl(value any) ([]byte, error) {
	if f, ok := value.(filters.Filter); ok && (filters.IsQueryOnly(f) || filters.IsEventSelector(f)) {
		return nil, s.queryOnlyError()
	}
	return s.encodeControl(value)
}

func (s *Session) serializeIndexExtractor(extractor any) ([]byte, error) {
	// The POF codec already rejects unsupported and missing nested controls.
	if s.sessOpts.Format == "pof" {
		return s.serializeControl(extractor)
	}
	if controls.Missing(extractor) {
		return nil, errors.New("index requires an extractor")
	}
	raw, err := s.serializeControl(extractor)
	if err != nil {
		return nil, err
	}
	if len(raw) <= 1 || string(raw[1:]) == "null" {
		return nil, errors.New("index extractor encoded as null")
	}
	return raw, nil
}

func jsonControlRole(value any) string {
	switch v := value.(type) {
	case *filters.MapEventFilter, filters.MapEventFilter, *projectionFilter:
		return "event"
	case filters.Filter:
		if filters.IsEventSelector(v) {
			return "event"
		}
		return "filter"
	case *pageComparator:
		return "comparator"
	case processors.Processor:
		return "processor"
	default:
		return ""
	}
}

func (s *Session) encodeControl(value any) ([]byte, error) {
	if s.sessOpts.Format == "pof" {
		return s.pofCodec.MarshalControl(value)
	}
	frame, err := s.genericSerializer.Serialize(value)
	// A deliberately absent index comparator is optional. A supplied control
	// that marshals to null must not become an absent predicate or processor.
	if err == nil && value != nil {
		if len(frame) < 2 || frame[0] != jsonSerializationPrefix {
			return nil, errors.New("invalid JSON control frame")
		}
		if err = controls.ValidateJSON(frame[1:], jsonControlRole(value)); err != nil {
			return nil, err
		}
	}
	return frame, err
}

func sessionKeySerializer[K comparable](s *Session) Serializer[K] {
	if s.sessOpts.Format == "pof" {
		return pof.NewKeySerializer[K](s.pofCodec)
	}
	return jsonKeySerializer[K]{JSONSerializer[K]{format: defaultFormat}}
}

// JSONSerializer serializes data using JSON.
type JSONSerializer[T any] struct {
	format  string
	numbers bool
}

// Serialize serializes an object of type T and returns the []byte representation.
func (s JSONSerializer[T]) Serialize(object T) ([]byte, error) {
	data, err := json.Marshal(object)
	if err != nil {
		return nil, err
	}

	finalData := make([]byte, 1)
	finalData[0] = jsonSerializationPrefix
	finalData = append(finalData, data...)
	return finalData, nil
}

// Deserialize deserialized an object and returns the correct type of T.
func (s JSONSerializer[T]) Deserialize(data []byte) (*T, error) {
	return decodeJSONFrame[T](data, false, s.numbers)
}

// Aggregate lists contain typed math envelopes at arbitrary nesting levels.
// Keep ordinary JSON values on the caller's original decoding path.
func decodeJSON[T any](data []byte, aggregate bool) (*T, error) {
	return decodeJSONFrame[T](data, aggregate, false)
}

func decodeJSONFrame[T any](data []byte, aggregate, numbers bool) (*T, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var v T
	if data[0] != jsonSerializationPrefix {
		return &v, fmt.Errorf("invalid serialization prefix %v", data[0])
	}
	raw := data[1:]
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil
	}
	decode := jsonresult.Decode
	if !aggregate {
		decode = json.Unmarshal
		if numbers {
			decode = jsonresult.DecodeNumbers
		}
		scalar, err := jsonresult.Scalar(raw)
		if err != nil {
			return nil, err
		}
		raw = scalar
	}
	if err := decode(raw, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// Format returns the format used for the serializer.
func (s JSONSerializer[T]) Format() string {
	return s.format
}
