/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	"github.com/oracle/coherence-go-client/v2/coherence/subscribergroup"
)

func TestPortableMessageBoundary(t *testing.T) {
	ctx := t.Context()
	if _, err := configuredSession(ctx, WithPOFMessaging()); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("implicit format: %v", err)
	}
	s, err := configuredSession(ctx, WithPOFMessaging(), WithFormat("pof"))
	if err != nil {
		t.Fatal(err)
	}
	assertUnsupported := func(err error) {
		t.Helper()
		if !errors.Is(err, pof.ErrUnsupported) {
			t.Fatal(err)
		}
	}
	_, err = GetNamedTopic[pof.RawValue](ctx, s, "raw")
	assertUnsupported(err)
	_, err = GetNamedDeQueue[pof.RawValue](ctx, s, "raw")
	assertUnsupported(err)
	_, err = CreatePublisher[pof.RawValue](ctx, s, "raw")
	assertUnsupported(err)
	_, err = CreateSubscriber[pof.RawValue](ctx, s, "raw")
	assertUnsupported(err)
	_, err = CreateSubscriber[string](ctx, s, "orders", subscriber.WithTransformer([]byte{0x15, 0x64}))
	assertUnsupported(err)
	_, err = CreateSubscriber[string](ctx, s, "orders", subscriber.WithFilter(filters.Always()))
	assertUnsupported(err)
	assertUnsupported(CreateSubscriberGroup(ctx, s, "orders", "group", subscribergroup.WithFilter(filters.Always())))
	codec := messageSerializer[any](s)
	raw, err := pof.NewRawValue([]byte{0x15, 0x93, 0x9c, 1, 0, 0x40})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []any{nil, (*string)(nil), raw, &raw} {
		if _, err := codec.Serialize(v); err == nil {
			t.Fatalf("accepted %T", v)
		}
	}
	for _, data := range [][]byte{nil, {0x15}, {0x15, 0x64}, {0x15, 0x15, 0x64}, raw.Bytes(), {0x15, 0x41, 1, 0}} {
		if actual, err := codec.Deserialize(data); err == nil || actual != nil {
			t.Fatalf("decoded %x: %v %v", data, actual, err)
		}
	}
	for _, v := range []any{int32(1), int64(1), false, ""} {
		b, e := codec.Serialize(v)
		if e != nil {
			t.Fatal(e)
		}
		r, e := codec.Deserialize(b)
		if e != nil || r == nil || *r != v {
			t.Fatalf("round trip %T: %v %v", v, r, e)
		}
	}
	jsonSession, e := configuredSession(ctx)
	if e != nil {
		t.Fatal(e)
	}
	plain, e := messageSerializer[int32](jsonSession).Serialize(1)
	if e != nil || !bytes.Equal(plain, []byte{0x15, '1'}) {
		t.Fatalf("default JSON changed: %x, %v", plain, e)
	}
}
