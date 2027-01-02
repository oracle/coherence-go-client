/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func TestJavaTracing(t *testing.T) {
	jar, otel := os.Getenv("EXTEND_COHERENCE_JAR"), os.Getenv("EXTEND_OTEL_DIR")
	if jar == "" || otel == "" {
		t.Skip("set EXTEND_COHERENCE_JAR and EXTEND_OTEL_DIR")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	classes := t.TempDir()
	spi := filepath.Join(classes, "META-INF", "services")
	check(t, os.MkdirAll(spi, 0755))
	check(t, os.WriteFile(filepath.Join(spi, "io.opentelemetry.sdk.autoconfigure.spi.traces.ConfigurableSpanExporterProvider"), []byte("sample.TracePeer\n"), 0600))
	cp := jar + string(os.PathListSeparator) + filepath.Join(otel, "*")
	if out, err := exec.CommandContext(ctx, "javac", "-proc:none", "-cp", cp, "-d", classes, "testdata/tracing/TracePeer.java").CombinedOutput(); err != nil {
		t.Fatalf("compile trace peer: %v %s", err, out)
	}
	addr, step := runPeer(t, ctx, cp, "TracePeer", classes, "server.xml", "coherence-pof-config.xml")
	s, err := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithAddress(addr.String()), coherence.WithPlainText(), coherence.WithFormat("pof"))
	check(t, err)
	defer s.Close()
	c, err := coherence.GetNamedCache[string, int32](s, "trace-proof")
	check(t, err)
	parent := func(id int) context.Context {
		traced, e := coherence.WithExtendTrace(ctx, fmt.Sprintf("00-4bf92f3577b34da6a3ce929d0e0e4736-%016x-01", id), "go=proof")
		check(t, e)
		return traced
	}
	type event = coherence.MapEvent[string, int32]
	events := make(chan event, 4)
	listener := coherence.NewMapListener[string, int32]().OnAny(func(e event) { events <- e })
	check(t, c.AddKeyListener(parent(1), listener, "key"))
	_, err = c.Put(parent(2), "key", 42)
	check(t, err)
	e := receive(t, events)
	remote, state, ok := coherence.ExtendEventTrace(e)
	if !ok || !strings.HasPrefix(remote, "00-4bf92f3577b34da6a3ce929d0e0e4736-") || state != "go=proof" {
		t.Fatal("missing event context")
	}
	v, err := c.Get(parent(3), "key")
	check(t, err)
	if v == nil || *v != 42 {
		t.Fatal("wrong value")
	}
	_, err = c.Put(ctx, "key", 43)
	check(t, err)
	// An instrumented server can start a new trace for an untraced write.
	if other, state, _ := coherence.ExtendEventTrace(receive(t, events)); strings.HasPrefix(other, remote[:36]) || state != "" {
		t.Fatal("event reused the previous caller's context")
	}
	check(t, c.RemoveKeyListener(parent(4), listener, "key"))
	check(t, c.AddListener(parent(6), listener))
	check(t, c.RemoveListener(parent(7), listener))
	w, err := coherence.NewWriteBundler(c, 2, time.Hour)
	check(t, err)
	defer w.Close()
	r, err := coherence.NewReadBundler(c, 2, time.Hour)
	check(t, err)
	defer r.Close()
	check(t, w.Put(parent(8), "other", 44))
	if v, found, err := r.Get(parent(9), "other"); err != nil || !found || v == nil || *v != 44 {
		t.Fatalf("isolated bundled read failed: %v", err)
	}
	check(t, c.Destroy(parent(5)))
	step(remote[36:52], true)
	t.Log("Java verified cache service, listeners, storage, event and isolated bundle parents")
}
