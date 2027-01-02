/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func TestJavaReadiness(t *testing.T) {
	for _, tc := range []struct {
		name, env        string
		version, service int32
	}{
		{"legacy", "EXTEND_COHERENCE_V10_JAR", 10, 1},
		{"minimum", "EXTEND_COHERENCE_V11_JAR", 11, 1},
		{"tracing", "EXTEND_COHERENCE_V12_JAR", 12, 2},
		{"current", "EXTEND_COHERENCE_JAR", 13, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jar := os.Getenv(tc.env)
			if jar == "" {
				t.Skipf("set %s to the stock CE core JAR", tc.env)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			classes := t.TempDir()
			if output, err := exec.CommandContext(ctx, "javac", "-proc:none", "-cp", jar, "-d", classes, "testdata/ReadyPeer.java", "testdata/paging/PageClient.java").CombinedOutput(); err != nil {
				t.Fatalf("compile readiness peer: %v %s", err, output)
			}
			addr, step := runPeer(t, ctx, jar, "ReadyPeer", classes, "readiness.xml", "coherence-pof-config.xml")
			s, err := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithAddress(addr.String()), coherence.WithPlainText(), coherence.WithFormat("pof"))
			check(t, err)
			defer s.Close()
			p := s.Capabilities()
			if p.NamedCacheVersion != tc.version || p.MessagingVersion != 3 || p.CacheServiceVersion != tc.service {
				t.Fatalf("unexpected protocol selection %+v", p)
			}
			ctx, err = coherence.WithExtendTrace(ctx, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "go=readiness")
			check(t, err)
			cache, err := coherence.GetNamedCache[string, int32](s, "available")
			check(t, err)
			noStorage, err := coherence.GetNamedMap[string, int32](s, "no-storage")
			check(t, err)
			for _, c := range []coherence.NamedMap[string, int32]{cache, noStorage} {
				report, e := coherence.ProbeCacheCapabilities(ctx, c, coherence.OperationContinuousAggregation, coherence.OperationOrderedPages)
				check(t, e)
				if report[0].Effective != coherence.CapabilityUnknown || report[0].ProtocolSupported != (tc.version >= 13) || report[0].NamedCacheVersion != tc.version || report[1].ClientSupported || report[1].Effective != coherence.CapabilityUnknown {
					t.Fatal("inferred deployment from native handshake", report)
				}
				got, e := c.IsReady(ctx)
				if tc.version == 10 {
					if got || !errors.Is(e, coherence.ErrUnsupportedOperation) {
						t.Fatalf("expected v10 refusal, got %v, %v", got, e)
					}
				} else if e != nil || got != (c.Name() == "available") {
					t.Fatalf("%s readiness %v, %v", c.Name(), got, e)
				}
			}
			testContinuousProfile(t, ctx, cache, tc.version)
			v, err := cache.Get(ctx, "key")
			check(t, err)
			if v == nil || *v != 42 {
				t.Fatalf("unexpected value %v", v)
			}
			_, err = cache.Put(ctx, "key", 43)
			check(t, err)
			testBundleProfile(t, ctx, cache, tc.version)
			if s.Capabilities() != p {
				t.Fatal("readiness changed connection")
			}
			cache.Release()
			if _, err = cache.IsReady(ctx); !errors.Is(err, coherence.ErrReleased) {
				t.Fatalf("readiness after release: %v", err)
			}
			testRestrictedMembership(t, ctx, addr.String(), s)
			testNumberedPages(t, ctx, s, classes, jar, addr.Port())
			step("verify-membership", true)
		})
	}
}
