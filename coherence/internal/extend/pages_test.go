/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

// Stock 26.10, two keys per page. The boxed skip counts are not a Binary
// cookie. Page size and zero-based page number may use distinct int tags.
const (
	firstLimit   = "8e0100003d004001410203640464056440"
	secondLimit  = "8e0100003d0040014102026a03640464056440"
	memberCookie = "57035701410141024102"
	endCookie    = "57036441404140"
	keyRows      = "026a0455024c06154e036f6e654c04154e0163"
)

func TestNumberedPageWire(t *testing.T) {
	for _, v := range []int32{10, 11, 12, 13} {
		h, s, peer := operationPeer(t)
		s.profile.NamedCache = v
		ctx, err := WithTrace(t.Context(), traceParent, "")
		check(t, err)
		var state *PageState
		for i, tc := range []struct {
			n                                       int
			sent, reply, requestCookie, replyCookie string
		}{
			{0, firstLimit, firstLimit, "64", memberCookie},
			{1, "8e0100003d004001410202410103640464056440", secondLimit, memberCookie, endCookie},
			{0, firstLimit, firstLimit, "64", memberCookie},
		} {
			q := PageRequest{Size: 2, Number: tc.n, Predicate: object(61)[1:], KeysOnly: true}
			type outcome struct {
				rows []Pair
				next *PageState
				err  error
			}
			done := make(chan outcome, 1)
			go func(prev *PageState) { r, next, e := h.Page(ctx, q, prev); done <- outcome{r, next, e} }(state)
			got, e := peer.readFrame()
			check(t, e)
			id := int64(i + 1)
			want := request(7, query, int64(v), id)
			want = append(want, wireBytes(t, "01"+tc.sent+"026104"+tc.requestCookie)...)
			if v >= 12 {
				want = append(want, expectedTrace(t, 5, "")...)
			}
			want.ints(-1)
			if !bytes.Equal(got, want) {
				t.Fatalf("v%d request %x, want %x", v, got, want)
			}
			m := request(7, partial, int64(v), id)
			m = append(m, wireBytes(t, keyRows+"07"+tc.reply+"08"+tc.replyCookie)...)
			if v >= 12 {
				m = append(m, expectedTrace(t, 9, "")...)
			}
			respond(t, peer, m)
			result := <-done
			check(t, result.err)
			checkKeyPage(t, result.rows, result.next, tc.replyCookie)
			state = result.next
		}
	}
}

func TestNumberedPageRejectsMalformedState(t *testing.T) {
	head := "07a80f0a004201"
	valid := head + keyRows + "07" + firstLimit + "08" + memberCookie + "40"
	decodePage := func(raw []byte) error {
		q := PageRequest{Size: 2, Predicate: object(61)[1:], KeysOnly: true}
		op := operation{code: query, keysOnly: true, limit: &q, seen: make(map[string]struct{})}
		_, err := op.decode(raw, 7, partial, 10, 1)
		return err
	}
	check(t, decodePage(wireBytes(t, valid)))
	for name, tc := range map[string][2]string{
		"ordinary transfer":  {keyRows, keyRows + "064c0101"},
		"anchor":             {firstLimit, strings.Replace(firstLimit, "0464", "044101", 1)},
		"bottom anchor":      {firstLimit, strings.Replace(firstLimit, "0564", "054101", 1)},
		"missing limit":      {firstLimit, "64"},
		"predicate":          {firstLimit, strings.Replace(firstLimit, "3d", "3e", 1)},
		"wrong page":         {firstLimit, secondLimit},
		"wrong size":         {firstLimit, strings.Replace(firstLimit, "4102", "4103", 1)},
		"comparator":         {firstLimit, strings.Replace(firstLimit, "0364", "032b000064016140", 1)},
		"wrong wire kind":    {keyRows, "026b055b00"},
		"duplicate":          {keyRows, "026a0455024c04154e01634c04154e0163"},
		"oversized page":     {keyRows, "026a0455034c04154e01634c04154e01614c04154e0162"},
		"binary":             {memberCookie, "4c0101"},
		"collection":         {memberCookie, "5500"},
		"empty member array": {memberCookie, "5703570041004100"},
		"repeated member":    {memberCookie, "570357024101410141024102"},
		"zero member":        {memberCookie, "57035701410041024102"},
		"invalid skip":       {memberCookie, "57035701410141034102"},
		"invalid terminal":   {memberCookie, "57036441404100"},
		"wrong id":           {head, "07a80f0a004202"},
		"trailing":           {memberCookie, memberCookie + "40"},
	} {
		raw := wireBytes(t, strings.Replace(valid, tc[0], tc[1], 1))
		if err := decodePage(raw); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	raw := wireBytes(t, valid)
	for i := range raw {
		if decodePage(raw[:i]) == nil {
			t.Fatalf("truncated at %d", i)
		}
	}
}

func TestNumberedPageLifetime(t *testing.T) {
	for _, fault := range []string{"cancel", "lost", "truncate", "no-storage", "destroy", "release", "replaced"} {
		t.Run(fault, func(t *testing.T) {
			h, s, peer := operationPeer(t)
			q := PageRequest{Size: 2, Number: 1, Predicate: object(61)[1:], KeysOnly: true}
			prev := &PageState{handle: h, cache: s.caches[h.name], cookie: wireBytes(t, memberCookie)}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if fault == "replaced" {
				other, _ := newGeneration(t)
				other.caches[h.name] = &Cache{session: other, id: 7, name: h.name}
				h.client.current.Store(other)
			}
			done := make(chan error, 1)
			go func() {
				r, next, e := h.Page(ctx, q, prev)
				if next != nil || r != nil {
					t.Error("published failed page")
				}
				done <- e
			}()
			if fault != "replaced" {
				expectRequest(t, peer, "07290a004201")
				interruptPage(t, fault, h, peer, cancel)
			}
			e := <-done
			if e == nil || errors.Is(e, ErrUncertain) || fault == "cancel" && !errors.Is(e, context.Canceled) || !bytes.Equal(prev.cookie, wireBytes(t, memberCookie)) {
				t.Fatalf("bad failure %v", e)
			}
		})
	}
}

func TestOrderedPageResponse(t *testing.T) {
	// 26.10 ascending first page, with a mapped null followed by one and two.
	const rows = "026b055b034c07154e046e756c6c4c0215644c06154e036f6e654c031541014c04154e01634c03154102"
	const order = "2b000064016140"
	const limit = "8e0100003d004001410303" + order + "0464056440"
	raw := "07a80f0a004201" + rows + "07" + limit + "086440"
	decode := func(frame string) (reply, error) {
		q := PageRequest{Size: 3, Predicate: object(61)[1:], Order: wireBytes(t, order)}
		op := operation{code: query, limit: &q, seen: make(map[string]struct{})}
		return op.decode(wireBytes(t, frame), 7, partial, 10, 1)
	}
	got, err := decode(raw)
	check(t, err)
	if len(got.rows) != 3 || !bytes.Equal(got.rows[0].Value, wireBytes(t, "1564")) || got.filterCookie != nil {
		t.Fatalf("ordered page: %+v", got)
	}
	for name, frame := range map[string]string{
		"wrong comparator":   strings.Replace(raw, order, "2b000064016040", 1),
		"missing comparator": strings.Replace(raw, order, "64", 1),
		"ordered cookie":     strings.Replace(raw, "086440", "08"+endCookie+"40", 1),
		"keys only":          strings.Replace(raw, rows, keyRows, 1),
	} {
		if _, err = decode(frame); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestNumberedPageCookieSize(t *testing.T) {
	var cookie message
	cookie.ints(pofArray, 3, pofArray, 30000)
	for i := 1; i <= 30000; i++ {
		cookie.ints(pofInt32, int64(i))
	}
	cookie.ints(pofInt32, 1, pofInt32, 1)
	d := decoder{Reader: bytes.NewReader(cookie)}
	if len(cookie) <= maxCookie || d.limitCookie(cookie) != nil || d.err == nil {
		t.Fatal("large member list accepted")
	}
}

func checkKeyPage(t *testing.T, rows []Pair, next *PageState, cookie string) {
	t.Helper()
	if len(rows) != 2 || !bytes.Equal(rows[0].Key, stringKey(t, "one")) || rows[0].Value != nil {
		t.Fatalf("bad key page %+v", rows)
	}
	if next == nil || !bytes.Equal(next.cookie, wireBytes(t, cookie)) {
		t.Fatalf("bad cookie %+v", next)
	}
}

func interruptPage(t *testing.T, fault string, h *Handle, peer *Session, cancel context.CancelFunc) {
	t.Helper()
	switch fault {
	case "cancel":
		cancel()
		return
	case "lost":
		peer.Close()
		return
	case "release":
		h.Deactivate()
	case "truncate":
		respond(t, peer, wireBytes(t, "070d0a0041000264036404640761"))
	case "no-storage":
		respond(t, peer, wireBytes(t, "07380a"))
	case "destroy":
		respond(t, peer, wireBytes(t, "0014040041070164"))
	}
	respond(t, peer, wireBytes(t, "07a80f0a004201"+keyRows+"07"+secondLimit+"08"+endCookie))
}
