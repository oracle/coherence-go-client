/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

const (
	jsonSerializationPrefix = 21
)

var (
	_           Serializer[string] = JSONSerializer[string]{"json"}
	conversions                    = [2]string{"\"@class\":\"math.BigDec\",", "\"@class\":\"math.BigInt\","}
)

// mathValue is used to extract the value of math.BigDec or math.BigInt.
type mathValue[T any] struct {
	Value T `json:"value"`
}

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
	return NewSerializer[T](s.sessOpts.Format)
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

func (s *Session) encodeControl(value any) ([]byte, error) {
	if s.sessOpts.Format == "pof" {
		return s.pofCodec.MarshalControl(value)
	}
	return s.genericSerializer.Serialize(value)
}

func sessionKeySerializer[K comparable](s *Session) Serializer[K] {
	if s.sessOpts.Format == "pof" {
		return pof.NewKeySerializer[K](s.pofCodec)
	}
	switch reflect.TypeFor[K]().Kind() {
	case reflect.Interface, reflect.Float32, reflect.Float64:
		return jsonKeySerializer[K]{JSONSerializer[K]{format: defaultFormat}}
	default:
		return sessionSerializer[K](s)
	}
}

// JSONSerializer serializes data using JSON.
type JSONSerializer[T any] struct {
	format string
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
	var (
		finalData   []byte
		finalResult T
		err         error
		zeroValue   T
	)
	if len(data) == 0 {
		return nil, nil
	}

	if data[0] == jsonSerializationPrefix {
		// ensure we return the correct type of instance based upon the generic type
		finalResult = *new(T)
		finalData = append(finalData, data[1:]...)
		if string(finalData) == "null" {
			return nil, nil
		}

		// check for deserialization of math.BigDec or math.BigInt
		finalDataString := string(finalData)
		converted := false
		for _, v := range conversions {
			// if the serialized data contains the conversions then just remove them as the
			// serializer will sort them out
			if strings.Contains(finalDataString, v) {
				finalData = []byte(strings.Replace(finalDataString, v, "", 1))
				converted = true
			}
		}

		if converted {
			// JSON is in format of "value":"19.50000000" rather than just the "19.50000000"
			// so retrieve the string value
			var result mathValue[T]
			if err = json.Unmarshal(finalData, &result); err != nil {
				return nil, err
			}
			finalResult = result.Value
			return &finalResult, nil
		}

		err = json.Unmarshal(finalData, &finalResult)
		return &finalResult, err
	}

	return &zeroValue, fmt.Errorf("invalid serialization prefix %v", data[0])
}

// Format returns the format used for the serializer.
func (s JSONSerializer[T]) Format() string {
	return s.format
}
