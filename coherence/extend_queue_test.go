/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"testing"
)

func TestExtendQueueProfiles(t *testing.T) {
	ctx := t.Context()
	base := []func(*SessionOptions){WithTransport(TransportExtend), WithFormat("pof"), WithPlainText(), WithAddress("127.0.0.1:7777")}
	cfg := VerifiedExtendQueue{Name: "work", Type: Queue}
	input := []VerifiedExtendQueue{cfg}
	opt := WithVerifiedExtendQueues(input...)
	input[0] = VerifiedExtendQueue{Name: "raw", Type: Dequeue, Expiry: true}
	if _, err := configuredSession(ctx, WithFormat("pof"), WithPOFMessaging(), opt); err == nil {
		t.Fatal("accepted on default gRPC")
	}
	if _, err := configuredSession(ctx, append(base, opt)...); err == nil {
		t.Fatal("accepted without POF messaging")
	}
	base = append(base, WithPOFMessaging())
	for _, bad := range [][]VerifiedExtendQueue{
		nil, {cfg, cfg}, {cfg, {Name: "work", Type: Dequeue}}, {{Name: " ", Type: Queue}}, {{Name: "work ", Type: Queue}}, {{Name: "work\x00", Type: Queue}}, {{Name: "\xff", Type: Queue}}, {{Name: "paged", Type: PagedQueue}},
	} {
		if _, err := configuredSession(ctx, append(base, WithVerifiedExtendQueues(bad...))...); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
	if _, err := configuredSession(ctx, append(base, opt, opt)...); err == nil {
		t.Fatal("repeated opt-in")
	}
	s, err := configuredSession(ctx, append(base, opt)...)
	if err != nil {
		t.Fatal(err)
	}
	if q, ok := s.sessOpts.extendQueue("work"); !ok || q != cfg {
		t.Fatal("changed queue profile")
	}
	if _, ok := s.sessOpts.extendQueue("raw"); ok {
		t.Fatal("live caller slice")
	}
	if _, err = GetNamedMap[int, int](s, "work"); !errors.Is(err, ErrUnsupportedOperation) {
		t.Fatalf("reserved map: %v", err)
	}
	if _, err = GetNamedCache[int, int](s, "work"); !errors.Is(err, ErrUnsupportedOperation) {
		t.Fatalf("reserved cache: %v", err)
	}
}
