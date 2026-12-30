/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"

	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
)

// Key identity must survive a query, event or repair. Keep the ordinary
// encoding/json behavior for values, aggregate results and control objects.
type jsonKeySerializer[K comparable] struct{ JSONSerializer[K] }

// ErrInvalidJSONKey indicates a JSON key that cannot be represented
// faithfully by the map's key type. Check wrapped errors with errors.Is.
var ErrInvalidJSONKey = jsonkey.ErrInvalid

func (s jsonKeySerializer[K]) Serialize(key K) ([]byte, error) {
	token, err := jsonkey.Marshal(key)
	if err != nil {
		return nil, err
	}
	data := append([]byte{jsonSerializationPrefix}, token...)
	if reflect.TypeFor[K]().Kind() == reflect.Interface {
		// Check that dynamic keys have a representable result type.
		if _, err = s.Deserialize(data); err != nil {
			return nil, err
		}
	}
	return data, nil
}

func (s jsonKeySerializer[K]) Deserialize(data []byte) (*K, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if data[0] != jsonSerializationPrefix {
		return nil, ErrInvalidJSONKey
	}
	token := bytes.TrimSpace(data[1:])
	// Key decoding must never use the ordinary JSON value conversions.
	// In particular a math.BigInt with value "1" is not the string key "1".
	if len(token) == 0 {
		return nil, ErrInvalidJSONKey
	}
	dynamic := reflect.TypeFor[K]().Kind() == reflect.Interface
	if dynamic && (token[0] == '{' || token[0] == '[') {
		return nil, ErrInvalidJSONKey
	}
	var key *K
	if err := json.Unmarshal(token, &key); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidJSONKey, err)
	}
	if key == nil || !reflect.ValueOf(*key).Comparable() {
		return nil, ErrInvalidJSONKey
	}
	// Built-in scalar types have no custom JSON methods. Unmarshal
	// already enforces integer width and scalar type.
	switch any(*key).(type) {
	case string:
		if _, err := jsonkey.Normalize(token); err != nil {
			return nil, err
		}
		return key, nil
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		if string(token) == "-0" {
			return nil, ErrInvalidJSONKey
		}
		return key, nil
	}
	encoded, err := json.Marshal(*key)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidJSONKey, err)
	}
	v := reflect.ValueOf(*key)
	switch v.Kind() {
	case reflect.Float32, reflect.Float64:
		if bytes.Equal(token, encoded) && jsonkey.ExactFloat(v.Float(), token) {
			return key, nil
		}
		// Only a dynamic key can switch to an exact integer. Parse the
		// original (already validated) token, never the rounded float.
		if dynamic && string(token) != "-0" {
			var n any
			if i, err := strconv.ParseInt(string(token), 10, 64); err == nil {
				n = i
			} else if u, err := strconv.ParseUint(string(token), 10, 64); err == nil {
				n = u
			}
			if k, ok := n.(K); ok {
				return &k, nil
			}
		}
		return nil, ErrInvalidJSONKey
	}
	if !jsonkey.ExactNumbers(v) {
		return nil, ErrInvalidJSONKey
	}
	raw, err := jsonkey.Normalize(token)
	if err != nil {
		return nil, err
	}
	again, err := jsonkey.Normalize(encoded)
	if err != nil || !bytes.Equal(raw, again) {
		return nil, ErrInvalidJSONKey
	}
	return key, nil
}

// A keyed call can omit rows. Each returned JSON key must identify one
// distinct requested entry. For a filtered processor there is no request
// list, so remember the identities already delivered instead.
type bulkRows[K comparable] struct {
	keys     Serializer[K]
	ids      encodedKeySet
	explicit bool
}

func newBulkRows[K comparable](keys Serializer[K], frames [][]byte) bulkRows[K] {
	r := bulkRows[K]{keys: keys, explicit: len(frames) > 0}
	if keys.Format() == "json" {
		r.ids = make(encodedKeySet, len(frames))
		for _, frame := range frames {
			r.ids[string(frame[1:])] = struct{}{}
		}
	}
	return r
}

func (r bulkRows[K]) decode(frame []byte) (*K, error) {
	key, err := r.keys.Deserialize(frame)
	if err != nil {
		return nil, err
	}
	if r.ids == nil {
		if key == nil {
			return nil, fmt.Errorf("missing bulk result key")
		}
		return key, nil
	}
	if key == nil {
		return nil, ErrInvalidJSONKey
	}
	token, err := jsonkey.Normalize(bytes.TrimSpace(frame[1:]))
	if err != nil {
		return nil, err
	}
	_, exists := r.ids[string(token)]
	if exists != r.explicit {
		return nil, fmt.Errorf("%w: duplicate or unexpected bulk result key", ErrInvalidJSONKey)
	}
	if r.explicit {
		delete(r.ids, string(token))
	} else {
		r.ids[string(token)] = struct{}{}
	}
	return key, nil
}
