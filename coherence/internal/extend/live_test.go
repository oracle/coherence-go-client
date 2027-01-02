/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Use the same field indexes as the .NET older reader. It knows neither
// the intermediate Tracked class nor the new Destination or department.
type Asset struct {
	pof.PortableState
	Number int64
	Name   string
}

type parcel struct {
	Asset
	Insured bool
	Weight  int32
}

type composite struct {
	Tenant string
	ID     int64
}

func proofRegistry(t *testing.T) *pof.Registry {
	t.Helper()
	var r pof.Registry
	check(t, pof.Register(&r, 10004, 0,
		func(w *pof.Writer, k associated) { w.Write(0, k.Tenant); w.Write(1, k.ID) },
		func(r *pof.Reader) associated { return associated{pof.Read[string](r, 0), pof.Read[int64](r, 1)} }))
	check(t, pof.Register(&r, 10001, 0,
		func(w *pof.Writer, k composite) { w.Write(0, k.Tenant); w.Write(1, k.ID) },
		func(r *pof.Reader) composite { return composite{pof.Read[string](r, 0), pof.Read[int64](r, 1)} }))
	check(t, pof.RegisterPortable[Asset](&r, 8101, 1, pof.PortableField{Index: 0, Name: "Number"}, pof.PortableField{Index: 1, Name: "Name"}))
	check(t, pof.RegisterPortable[parcel](&r, 8103, 2, pof.PortableField{Index: 0, Name: "Insured"}, pof.PortableField{Index: 1, Name: "Weight"}))
	return &r
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func encoded(t *testing.T, v any) pof.RawValue {
	t.Helper()
	raw, err := pof.Encode(v)
	check(t, err)
	return raw
}

func port(t *testing.T, exclude int) int {
	t.Helper()
	for range 10 {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		check(t, err)
		p := l.Addr().(*net.TCPAddr).Port
		udp, err := net.ListenPacket("udp4", l.Addr().String())
		_ = l.Close()
		if err == nil {
			_ = udp.Close()
			if p != exclude {
				return p
			}
		}
	}
	t.Fatal("no free loopback port for TCP and UDP")
	return 0
}

// The Java member writes a new model and checks the final stored data.
// An explicit classpath keeps the unit suite independent of Java.
func startPeer(t *testing.T, ctx context.Context, jar, peer string) (netip.AddrPort, func(string)) {
	t.Helper()
	addr, step := startInteractivePeer(t, ctx, jar, peer)
	return addr, func(name string) { t.Helper(); step(name, true) }
}

func startInteractivePeer(t *testing.T, ctx context.Context, jar, peer string) (netip.AddrPort, func(string, bool)) {
	t.Helper()
	classes := t.TempDir()
	files, err := filepath.Glob("testdata/*.java")
	check(t, err)
	run := func(program string, args ...string) {
		t.Helper()
		if out, err := exec.CommandContext(ctx, program, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", program, err, out)
		}
	}
	run("javac", append([]string{"-proc:none", "-cp", jar, "-d", classes}, files...)...)
	run("java", "-cp", jar, "com.tangosol.io.pof.generator.PortableTypeGenerator", classes)
	return runPeer(t, ctx, jar, peer, classes, "server.xml", "pof.xml")
}

func runPeer(t *testing.T, ctx context.Context, jar, peer, classes, config, pofConfig string) (netip.AddrPort, func(string, bool)) {
	t.Helper()
	proxy := port(t, 0)
	cluster := port(t, proxy)
	sep := string(os.PathListSeparator)
	cmd := exec.CommandContext(ctx, "java", "-Xmx384m", "-Djava.net.preferIPv4Stack=true",
		"-Dcoherence.localhost=127.0.0.1", "-Dcoherence.wka=127.0.0.1",
		fmt.Sprintf("-Dcoherence.cluster=go-extend-%d-%d", os.Getpid(), proxy), "-Dcoherence.clusterport="+strconv.Itoa(cluster),
		"-Dcoherence.cacheconfig="+config, "-Dcoherence.pof.config="+pofConfig, "-Dcoherence.serializer=pof",
		"-Dproof.port="+strconv.Itoa(proxy), "-cp", classes+sep+"testdata"+sep+jar, "sample."+peer)
	var log bytes.Buffer
	cmd.Stderr = &log
	in, err := cmd.StdinPipe()
	check(t, err)
	out, err := cmd.StdoutPipe()
	check(t, err)
	check(t, cmd.Start())
	deferOnFailure := true
	t.Cleanup(func() {
		if deferOnFailure {
			_ = in.Close()
			_ = cmd.Wait()
			t.Log(log.String())
		}
	})
	scanner := bufio.NewScanner(out)
	expect := func(want string) {
		t.Helper()
		if !scanner.Scan() || scanner.Text() != want {
			t.Fatalf("Java peer: expected %s, got %q (%v)", want, scanner.Text(), scanner.Err())
		}
	}
	expect("READY")
	return netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(proxy)), func(name string, final bool) {
		t.Helper()
		_, err := io.WriteString(in, name+"\n")
		check(t, err)
		if !final {
			expect("OK")
			return
		}
		check(t, in.Close())
		expect("VERIFIED")
		deferOnFailure = false
		if err := cmd.Wait(); err != nil {
			t.Fatalf("Java peer: %v\n%s", err, log.String())
		}
	}
}

func TestJavaCache(t *testing.T) {
	jar := os.Getenv("EXTEND_COHERENCE_JAR")
	if jar == "" {
		t.Skip("set EXTEND_COHERENCE_JAR to the stock CE core JAR")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	addr, verify := startPeer(t, ctx, jar, "Peer")
	registry := proofRegistry(t)
	open := func() *coherence.Session {
		t.Helper()
		session, err := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend),
			coherence.WithAddress(addr.String()), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithPOFRegistry(registry))
		check(t, err)
		t.Cleanup(session.Close)
		return session
	}
	s, other := open(), open()
	if s.ID() == other.ID() || s.GetTransport() != coherence.TransportExtend || s.GetProtocolVersion() != -1 {
		t.Fatal("unexpected session identity or transport")
	}
	wantCaps := coherence.SessionCapabilities{Transport: coherence.TransportExtend, ExtendGeneration: 1, ExtendEndpoint: addr.String(), MessagingVersion: 3, CacheServiceVersion: 2, NamedCacheVersion: 13, SingleEntry: true,
		Bulk: true, SinglePutExpiry: true, EntryProcessors: true, Aggregations: true, Queries: true, MapListeners: true, NearCache: true, Destroy: true}
	if got := s.Capabilities(); got != wantCaps {
		t.Fatalf("negotiation: %+v", got)
	}
	c, err := coherence.GetNamedCache[string, pof.RawValue](s, "parcels")
	check(t, err)
	alias, err := coherence.GetNamedMap[string, pof.RawValue](s, "parcels")
	check(t, err)
	if alias != c {
		t.Fatal("acquisition did not share the handle")
	}
	if _, err = coherence.GetNamedMap[string, string](s, "parcels"); err == nil {
		t.Fatal("conflicting value type")
	}
	if _, err = coherence.GetNamedCache[composite, pof.RawValue](s, "parcels"); err == nil {
		t.Fatal("conflicting key type")
	}
	lookup := func(k string, want bool) *pof.RawValue {
		t.Helper()
		v, found, e := c.Lookup(ctx, k)
		check(t, e)
		if found != want {
			t.Fatalf("found %v, expected %v", found, want)
		}
		return v
	}
	null := encoded(t, nil)
	if lookup("missing", false) != nil || !bytes.Equal(lookup("nullable", true).Bytes(), null.Bytes()) || !bytes.Equal(lookup("zero", true).Bytes(), encoded(t, int32(0)).Bytes()) {
		t.Fatal("absent, mapped null or zero changed")
	}
	present, err := alias.ContainsKey(ctx, "nullable")
	check(t, err)
	if !present {
		t.Fatal("mapped null treated as absent")
	}
	old, err := c.Put(ctx, "go-null", null)
	check(t, err)
	if old != nil {
		t.Fatal("absent previous value")
	}
	old, err = c.Remove(ctx, "nullable")
	check(t, err)
	if old == nil || !bytes.Equal(old.Bytes(), null.Bytes()) {
		t.Fatal("lost previous mapped null")
	}

	// Use another name on the same session without disturbing the first.
	aux, err := coherence.GetNamedMap[string, int32](s, "counts")
	check(t, err)
	testOperations(t, ctx, s, aux)
	t.Run("Events", func(t *testing.T) { testEvents(t, ctx, s, other) })
	t.Run("Membership", func(t *testing.T) { testMembership(t, ctx, addr.String(), other) })
	t.Run("NativeOperations", func(t *testing.T) { testNativeOperations(t, ctx, s, other) })
	t.Run("BundledReads", func(t *testing.T) { testBundledReads(t, ctx, s, other) })
	t.Run("BundledWrites", func(t *testing.T) { testBundledWrites(t, ctx, s, other) })
	b, err := coherence.GetNamedCache[string, int32](other, "parcels")
	check(t, err)
	if _, found, e := b.Lookup(ctx, "nullable"); e != nil || found {
		t.Fatalf("second session after removal: %v, %v", found, e)
	}
	if value, e := b.GetOrDefault(ctx, "go-null", 42); e != nil || value != nil {
		t.Fatalf("default over mapped null: %v, %v", value, e)
	}
	if value, e := b.GetOrDefault(ctx, "missing", 42); e != nil || value == nil || *value != 42 {
		t.Fatalf("missing default: %v, %v", value, e)
	}
	b.Release()
	releases := 0
	c.AddLifecycleListener(coherence.NewMapLifecycleListener[string, pof.RawValue]().OnReleased(func(coherence.MapLifecycleEvent[string, pof.RawValue]) {
		releases++
	}))
	alias.Release()
	c.Release()
	if releases != 1 {
		t.Fatalf("local release callbacks: %d", releases)
	}
	if _, _, err = c.Lookup(ctx, "zero"); !errors.Is(err, coherence.ErrReleased) {
		t.Fatalf("released handle: %v", err)
	}

	key := composite{"shipment", 9000000001}
	raw, err := coherence.GetNamedMap[composite, pof.RawValue](other, "parcels")
	check(t, err)
	original, err := raw.Get(ctx, key)
	check(t, err)
	if original == nil {
		t.Fatal("missing Java model")
	}
	raw.Release()
	model := pof.NewSerializer[parcel](pof.NewCodec(registry))
	typed, err := coherence.GetNamedCache[composite, parcel](s, "parcels")
	check(t, err)
	v, err := typed.Get(ctx, key)
	check(t, err)
	if v == nil || v.Name != "original" || v.Number != 9000000001 || !v.Insured || v.Weight != 12 ||
		v.DataVersionFor(8101) != 5 || v.DataVersionFor(8102) != 5 || v.DataVersion() != 5 {
		t.Fatalf("wrong Java model: %+v", v)
	}
	// CE 26.10's generated getEvolvable uses the leaf version (5) for all
	// three levels of this freshly created parcel. Preserve the actual bytes.
	unchanged, err := model.Serialize(*v)
	check(t, err)
	if !bytes.Equal(unchanged, original.Bytes()) {
		t.Fatal("older reader changed untouched portable levels")
	}
	v.Name = "updated"
	v.Weight = 29
	data, err := model.Serialize(*v)
	check(t, err)
	previous, err := typed.Put(ctx, key, *v)
	check(t, err)
	if previous == nil || previous.Name != "original" || previous.Weight != 12 {
		t.Fatalf("previous parcel: %+v", previous)
	}
	typed.Release()
	replacement, err := coherence.GetNamedCache[composite, parcel](s, "parcels")
	check(t, err)
	if replacement == typed {
		t.Fatal("released handle reused")
	}
	typed.Release()
	assertParcel := func(handle coherence.NamedMap[composite, parcel]) {
		t.Helper()
		current, e := handle.Get(ctx, key)
		check(t, e)
		if current == nil {
			t.Fatal("lost parcel")
		}
		got, e := model.Serialize(*current)
		check(t, e)
		if !bytes.Equal(got, data) {
			t.Fatal("release changed parcel")
		}
	}
	assertParcel(replacement)
	s.Close()
	if _, _, err = replacement.Lookup(ctx, key); !errors.Is(err, coherence.ErrClosed) || s.Capabilities().SingleEntry {
		t.Fatalf("closed session: %v", err)
	}
	writer, err := coherence.GetNamedMap[string, string](other, "parcels")
	check(t, err)
	_, err = writer.Put(ctx, "written", "survived")
	check(t, err)
	writer.Release()
	reader, err := coherence.GetNamedMap[composite, parcel](other, "parcels")
	check(t, err)
	assertParcel(reader)
	want := "updated"
	if peer := os.Getenv("EXTEND_DOTNET_PEER"); peer != "" {
		shared, e := coherence.GetNamedMap[string, any](other, "shared-ops")
		check(t, e)
		check(t, shared.PutAll(ctx, map[string]any{"wide": int64(9007199254740993), "null": nil}))
		cmd := exec.CommandContext(ctx, "dotnet", peer, strconv.Itoa(int(addr.Port())))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("classic .NET exchange: %v\n%s", err, out)
		}
		want = "classic"
		if ok, e := shared.ReplaceMapping(ctx, "wide", int64(9007199254740995), int64(9007199254740997)); e != nil || !ok {
			t.Fatalf("classic .NET conditional exchange: %v, %v", ok, e)
		}
		t.Log("classic .NET verified bulk membership and updated the wide integer before Go conditional replacement")
		after, err := reader.Get(ctx, key)
		check(t, err)
		if after == nil || after.Name != want || after.Weight != 29 || !after.Insured {
			t.Fatalf("classic edit not visible to Go: %+v", after)
		}
		t.Log("classic .NET read the Go edit, updated the same parcel and reacquired it")
	}
	other.Close()
	verify(want)
	t.Log("CE 26.10 Java peer verified final storage and unread portable fields")
}

func testOperations(t *testing.T, ctx context.Context, s *coherence.Session, c coherence.NamedMap[string, int32]) {
	t.Helper()
	if c.GetSession() != s || c.Name() != "counts" {
		t.Fatal("wrong handle")
	}
	if row, ok := <-c.InvokeAll(ctx, []string{"k"}, nil); !ok || !errors.Is(row.Err, coherence.ErrUnsupportedOperation) {
		t.Fatal("unsupported processor invocation")
	}
	alias, err := coherence.GetNamedCache[string, int32](s, c.Name())
	check(t, err)
	if alias != c {
		t.Fatal("cache did not share map")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = c.Put(cancelled, "k", 1); !errors.Is(err, context.Canceled) || errors.Is(err, coherence.ErrUncertainMutation) {
		t.Fatalf("cancellation: %v", err)
	}
	old, err := c.Put(ctx, "k", 0)
	check(t, err)
	if old != nil {
		t.Fatal("unsupported or canceled operation wrote a value")
	}
	old, err = c.Put(ctx, "k", 73)
	check(t, err)
	if old == nil || *old != 0 {
		t.Fatal("missing previous zero")
	}
	old, err = c.Remove(ctx, "k")
	check(t, err)
	if old == nil || *old != 73 {
		t.Fatal("missing removed value")
	}
	old, err = c.Remove(ctx, "k")
	check(t, err)
	if old != nil {
		t.Fatal("expected missing old value")
	}
	t.Log("public Extend session verified previous values, cancellation and unsupported operations")
}
