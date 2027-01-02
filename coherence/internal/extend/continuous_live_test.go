/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
)

func testContinuousProfile(t *testing.T, ctx context.Context, c coherence.NamedMap[string, int32], version int32) {
	t.Helper()
	id := extractors.Identity[int32]()
	filter := filters.Greater(id, int32(40))
	count, err := coherence.NewContinuousAggregation(c, filter, aggregators.Count())
	check(t, err)
	sum, err := coherence.NewContinuousAggregation(c, filter, aggregators.LongSum(id))
	check(t, err)
	if _, err = coherence.NewContinuousAggregation(c, filter, aggregators.Max(id)); !errors.Is(err, coherence.ErrUnsupportedOperation) {
		t.Fatalf("unsupported native maximum: %v", err)
	}
	if version < 13 {
		for _, def := range []*coherence.ContinuousAggregation[string, int32, int64]{count, sum} {
			_, queryErr := def.Query(ctx)
			for _, e := range []error{def.Register(ctx), queryErr, def.Remove(ctx)} {
				if !errors.Is(e, coherence.ErrContinuousAggregationUnsupported) || !errors.Is(e, coherence.ErrUnsupportedOperation) || errors.Is(e, coherence.ErrUncertainMutation) {
					t.Fatalf("v%d refusal: %v", version, e)
				}
			}
		}
		return
	}
	check(t, count.Register(ctx))
	check(t, sum.Register(ctx))
	verify := func(n, total int64) {
		t.Helper()
		v, e := count.Query(ctx)
		check(t, e)
		if v == nil || *v != n {
			t.Fatal("unexpected count")
		}
		v, e = sum.Query(ctx)
		check(t, e)
		if n == 0 && v != nil || n != 0 && (v == nil || *v != total) {
			t.Fatalf("unexpected sum %v", v)
		}
	}
	verify(1, 42)
	_, err = c.Put(ctx, "key", 39)
	check(t, err)
	verify(0, 0)
	_, err = c.Put(ctx, "key", 42)
	check(t, err)
	verify(1, 42)
	check(t, count.Remove(ctx))
	check(t, sum.Remove(ctx))
	t.Log("NamedCache 13 maintained count and long sum verified")
}

func TestJavaContinuousOwners(t *testing.T) {
	jar, legacy := os.Getenv("EXTEND_COHERENCE_JAR"), os.Getenv("EXTEND_COHERENCE_V12_JAR")
	if jar == "" || legacy == "" {
		t.Skip("set EXTEND_COHERENCE_JAR and EXTEND_COHERENCE_V12_JAR")
	}
	classes := t.TempDir()
	if b, e := exec.CommandContext(t.Context(), "javac", "-proc:none", "-cp", jar, "-d", classes, "testdata/continuous/OwnerPeer.java").CombinedOutput(); e != nil {
		t.Fatalf("compile: %v %s", e, b)
	}
	for _, tc := range []struct {
		name, storage string
		supported     bool
	}{{"legacy", legacy, false}, {"current", jar, true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			t.Cleanup(cancel)
			ns := port(t, 0)
			proxy := port(t, ns)
			start := func(cp string, storage bool) func(string) {
				sep := string(os.PathListSeparator)
				cmd := exec.CommandContext(ctx, "java", "-Xmx256m", "-Djava.net.preferIPv4Stack=true",
					"-Dcoherence.localhost=127.0.0.1", "-Dcoherence.wka=127.0.0.1",
					fmt.Sprintf("-Dcoherence.cluster=go-owners-%d-%d", os.Getpid(), ns), "-Dcoherence.clusterport="+strconv.Itoa(ns),
					"-Dcoherence.cacheconfig=readiness.xml", "-Dcoherence.serializer=pof",
					"-Dcoherence.distributed.localstorage="+strconv.FormatBool(storage),
					"-Dproof.port="+strconv.Itoa(proxy), "-cp", classes+sep+"testdata"+sep+cp, "sample.OwnerPeer", strconv.FormatBool(tc.supported))
				return startTestMember(t, cmd, proxy, 0, storage)
			}
			owner := start(tc.storage, true)
			serving := start(jar, false)
			s, e := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithAddress("127.0.0.1:"+strconv.Itoa(proxy)), coherence.WithPlainText(), coherence.WithFormat("pof"))
			check(t, e)
			defer s.Close()
			c, e := coherence.GetNamedCache[string, int32](s, "available")
			check(t, e)
			if ready, err := c.IsReady(ctx); err != nil || !ready || s.Capabilities().NamedCacheVersion != 13 {
				t.Fatalf("v13 ready: %v %v", ready, err)
			}
			count, e := coherence.NewContinuousAggregation(c, filters.Always(), aggregators.Count())
			check(t, e)
			e = count.Register(ctx)
			if tc.supported {
				check(t, e)
				v, err := count.Query(ctx)
				check(t, err)
				if v == nil || *v != 1 {
					t.Fatal("owner count")
				}
				check(t, count.Remove(ctx))
				for _, remove := range []bool{false, true} {
					testLostDefinition(t, ctx, "127.0.0.1:"+strconv.Itoa(proxy), count, remove)
				}
			} else if !errors.Is(e, extend.Rejected) || errors.Is(e, coherence.ErrUncertainMutation) || errors.Is(e, coherence.ErrContinuousAggregationUnsupported) {
				t.Fatalf("expected owner refusal: %v", e)
			}
			prev, e := c.Put(ctx, "owner", 43)
			check(t, e)
			if prev == nil || *prev != 42 {
				t.Fatal("ordinary operation failed")
			}
			serving("verify")
			owner("verify")
			t.Logf("v13 storage-disabled proxy, sole primary owner compatible=%t", tc.supported)
		})
	}
}

// Withhold only the mutation response. A second session checks its effect
// on the real service before we cancel the caller.
func testLostDefinition(t *testing.T, ctx context.Context, target string, peer *coherence.ContinuousAggregation[string, int32, int64], remove bool) {
	t.Helper()
	l, e := net.Listen("tcp4", "127.0.0.1:0")
	check(t, e)
	defer func() { _ = l.Close() }()
	hold, held, done, release := holdReply(ctx, l, target)
	defer release()
	s, e := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithAddress(l.Addr().String()), coherence.WithPlainText(), coherence.WithFormat("pof"))
	check(t, e)
	defer s.Close()
	m, e := coherence.GetNamedMap[string, int32](s, "available")
	check(t, e)
	d, e := coherence.NewContinuousAggregation(m, filters.Always(), aggregators.Count())
	check(t, e)
	mutate := d.Register
	if remove {
		check(t, d.Register(ctx))
		mutate = d.Remove
	}
	pending, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	outcome := make(chan error, 1)
	hold.Store(true)
	go func() { outcome <- mutate(pending) }()
	select {
	case <-held:
	case e = <-outcome:
		t.Fatalf("unexpected completion %v", e)
	case e = <-done:
		t.Fatalf("relay: %v", e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	v, e := peer.Query(ctx)
	if remove {
		if !errors.Is(e, extend.Rejected) || v != nil {
			t.Fatalf("missing removal witness: %v", e)
		}
	} else if e != nil || v == nil || *v != 1 {
		t.Fatalf("missing registration witness: %v", e)
	}
	cause := errors.New("abandon definition change")
	cancel(cause)
	if e = <-outcome; !errors.Is(e, coherence.ErrUncertainMutation) || !errors.Is(e, cause) || !errors.Is(e, context.Canceled) {
		t.Fatalf("lost confirmation: %v", e)
	}
	check(t, <-done)
	if !remove {
		check(t, peer.Remove(ctx))
	}
	t.Logf("confirmed server effect before cancellation, remove=%t", remove)
}
