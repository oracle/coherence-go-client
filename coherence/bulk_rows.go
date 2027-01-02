/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
)

// A keyed call can omit rows. Each returned key must identify one
// distinct requested entry. For a filtered processor there is no request
// list, so remember the identities already delivered instead.
type bulkRows[K comparable] struct {
	keys     Serializer[K]
	ids      encodedKeySet
	explicit bool
}

func newBulkRows[K comparable](keys Serializer[K], frames [][]byte) bulkRows[K] {
	r := bulkRows[K]{keys: keys, explicit: len(frames) > 0}
	r.ids = make(encodedKeySet, len(frames))
	for _, frame := range frames {
		if keys.Format() == "json" {
			frame = frame[1:]
		}
		r.ids[string(frame)] = struct{}{}
	}
	return r
}

func (r bulkRows[K]) decode(frame []byte) (*K, error) {
	key, err := r.keys.Deserialize(frame)
	if err != nil {
		return nil, err
	}
	if key == nil {
		if r.keys.Format() == "json" {
			return nil, ErrInvalidJSONKey
		}
		return nil, pof.ErrUnsupported
	}
	if err = r.checkFrame(frame); err != nil {
		return nil, err
	}
	return key, nil
}

// checkFrame accounts for a wire identity without constructing an application
// key. Decoding still has to verify the POF key is canonical.
func (r bulkRows[K]) checkFrame(frame []byte) error {
	identity := frame
	invalid := pof.ErrUnsupported
	if r.keys.Format() == "json" {
		invalid = ErrInvalidJSONKey
		if len(frame) < 2 || frame[0] != jsonSerializationPrefix {
			return invalid
		}
		var err error
		identity, err = jsonkey.Normalize(bytes.TrimSpace(frame[1:]))
		if err != nil {
			return err
		}
	}
	_, exists := r.ids[string(identity)]
	if exists != r.explicit {
		return fmt.Errorf("%w: duplicate or unexpected bulk result key", invalid)
	}
	if r.explicit {
		delete(r.ids, string(identity))
	} else {
		r.ids[string(identity)] = struct{}{}
	}
	return nil
}
