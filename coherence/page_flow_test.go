/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
)

// Pause after the first row. Even when the page producer has had ample
// opportunity to run, the rest of the page must still cost inbox capacity.
func TestPausedPageLimits(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	for _, byBytes := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			s, w := pageTestMap(ready)
			close(w.resume)
			m := s.session.v1StreamManagerCache
			rows := s.KeySet(t.Context())
			id := <-w.sent
			sendPageBytes(t, m, id, "next")
			count := maxCacheRows + 2048
			suffix := ""
			if byBytes {
				suffix = strings.Repeat(" ", 1<<20)
				count = 24
			}
			for i := 0; i < count; i++ {
				sendPageBytes(t, m, id, "\x15"+strconv.Itoa(i)+suffix)
				if i%256 == 0 || byBytes {
					synctest.Wait()
				}
			}
			m.processResponse(id, &responseMessage{complete: true})
			sibling := s.KeySet(t.Context())
			other := <-w.sent
			sendPageBytes(t, m, other, "", "\x157")
			m.processResponse(other, &responseMessage{complete: true})
			if row := <-sibling; row == nil || row.Key != 7 || row.Err != nil {
				t.Fatalf("sibling: %+v", row)
			}
			if _, open := <-sibling; open {
				t.Fatal("extra sibling result")
			}
			n := 0
			failed := false
			for row := range rows {
				if failed {
					t.Fatal("extra result after overflow")
				}
				if row.Err != nil {
					if !errors.Is(row.Err, ErrCacheStreamOverflow) {
						t.Fatal(row.Err)
					}
					failed = true
					continue
				}
				if row.Key != n {
					t.Fatalf("wanted %d got %d", n, row.Key)
				}
				n++
			}
			// One legacy slot, one decoded value blocked on delivery, one
			// transport handoff. The cookie has already left the inbox.
			limit := maxCacheRows
			if byBytes {
				limit = maxCacheBytes / len(suffix)
			}
			if !failed || n < 1 || n > limit+3 || len(w.sent) != 0 {
				t.Fatalf("prefix=%d overflow=%v", n, failed)
			}
			synctest.Wait()
			checkNoPendingRequests(t, s.session)
		})
	}
}
