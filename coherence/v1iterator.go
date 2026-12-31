/*
 * Copyright (c) 2024, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"

	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// A page has a dedicated request ID and route on the shared cache stream.
// Only Complete authorizes a continuation. Retiring the route on cancellation
// lets the reader ignore late rows without waiting for the rest of the page.
func (m *streamManagerV1) readPage(ctx context.Context, name string, keysOnly bool, cookie []byte, emit func(BinaryKeyAndValue)) error {
	kind := pb1.NamedCacheRequestType_PageOfEntries
	build := m.newPageOfEntriesRequest
	if keysOnly {
		kind = pb1.NamedCacheRequestType_PageOfKeys
		build = m.newPageOfKeysRequest
	}
	req, err := build(name, cookie)
	if err != nil {
		return err
	}
	first := true
	return m.streamResponses(ctx, req, kind, func(resp *pb1.NamedCacheResponse) error {
		if resp.GetMessage() == nil {
			return errors.New("missing page response")
		}
		if first || keysOnly {
			data, err := unwrapBytes(resp.Message)
			if err != nil {
				return err
			}
			if first {
				first = false
				emit(BinaryKeyAndValue{Cookie: *data})
			} else {
				emit(BinaryKeyAndValue{Key: *data})
			}
			return nil
		}
		key, value, err := unwrapBinaryKeyAndValue(resp.Message)
		if err != nil {
			return err
		}
		if len(*value) == 0 {
			return errors.New("missing value in entry page")
		}
		emit(BinaryKeyAndValue{Key: *key, Value: *value})
		return nil
	})
}
