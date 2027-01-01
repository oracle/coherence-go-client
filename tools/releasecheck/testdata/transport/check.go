/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"context"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func must[T any](v T, err error) T {
	check(err)
	return v
}

func require(ok bool, what string) {
	if !ok {
		panic(what)
	}
}

func equal[T comparable](v *T, expected T) {
	if v == nil {
		panic(fmt.Sprintf("missing %v", expected))
	}
	if *v != expected {
		panic(fmt.Sprintf("got %v, expected %v", *v, expected))
	}
}

func exchange(ctx context.Context, s *coherence.Session, before, after string) {
	c := must(coherence.GetNamedCache[string, string](s, "shared"))
	equal(must(c.Get(ctx, "hello")), before)
	equal(must(c.Put(ctx, "hello", after)), before)
	equal(must(c.Get(ctx, "hello")), after)
	c.Release()
}

func closeSession(s *coherence.Session) {
	s.Close()
	require(s.IsClosed() && s.Capabilities() == (coherence.SessionCapabilities{Transport: s.GetTransport()}), "session still active after close")
}
