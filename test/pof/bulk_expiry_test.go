/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

// The scripted server only accepts cache creation and listener traffic.
// Sending a write would break the stream or return a transport error.
func TestBulkExpiryGuard(t *testing.T) {
	for _, protocol := range []int32{0, 1} {
		for _, format := range []string{"json", "pof"} {
			t.Run(fmt.Sprintf("v%d/%s", protocol, format), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				address, _, _ := startProxy(t, "127.0.0.1:0", protocol, 0)
				s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(),
					coherence.WithScope(format), coherence.WithFormat(format))
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				if s.GetProtocolVersion() != protocol {
					t.Fatal("unexpected protocol")
				}
				cache, err := coherence.GetNamedCache[string, int64](s, "ttl-cache")
				if err != nil {
					t.Fatal(err)
				}
				m, err := coherence.GetNamedMap[string, int64](s, "ttl-map")
				if err != nil {
					t.Fatal(err)
				}
				for _, handle := range []coherence.NamedMap[string, int64]{cache, m} {
					ttls := []time.Duration{time.Nanosecond, -2 * time.Millisecond, 2147483648 * time.Millisecond}
					if protocol > 0 {
						ttls = append(ttls, time.Second, coherence.ExpiryNever)
					}
					for _, ttl := range ttls {
						bulkErr := handle.PutAllWithExpiry(ctx, map[string]int64{"a": 42}, ttl)
						_, conditionalErr := handle.PutIfAbsentWithExpiry(ctx, "a", 42, ttl)
						if protocol > 0 {
							if !errors.Is(bulkErr, coherence.ErrBulkExpiryUnsupported) || !errors.Is(conditionalErr, coherence.ErrConditionalExpiryUnsupported) {
								t.Fatalf("%s ttl %s: expected v1 rejection, got %v, %v", handle.Name(), ttl, bulkErr, conditionalErr)
							}
						} else if bulkErr == nil || conditionalErr == nil || !strings.Contains(bulkErr.Error(), "whole milliseconds") || !strings.Contains(conditionalErr.Error(), "whole milliseconds") {
							t.Fatalf("%s ttl %s: expected invalid duration, got %v, %v", handle.Name(), ttl, bulkErr, conditionalErr)
						}
					}
					watchKey(t, ctx, handle)
				}
			})
		}
	}
}
