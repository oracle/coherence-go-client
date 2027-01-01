/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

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

func proofCodec(t *testing.T) *pof.Codec {
	t.Helper()
	var r pof.Registry
	check(t, pof.Register(&r, 10001, 0,
		func(w *pof.Writer, k composite) { w.Write(0, k.Tenant); w.Write(1, k.ID) },
		func(r *pof.Reader) composite { return composite{pof.Read[string](r, 0), pof.Read[int64](r, 1)} }))
	check(t, pof.RegisterPortable[Asset](&r, 8101, 1, pof.PortableField{Index: 0, Name: "Number"}, pof.PortableField{Index: 1, Name: "Name"}))
	check(t, pof.RegisterPortable[parcel](&r, 8103, 2, pof.PortableField{Index: 0, Name: "Insured"}, pof.PortableField{Index: 1, Name: "Weight"}))
	return pof.NewCodec(&r)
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

func stringKey(t *testing.T, s string) Key {
	t.Helper()
	key, err := NewKey(nil, s)
	check(t, err)
	return key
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
func startPeer(t *testing.T, ctx context.Context, jar string) (netip.AddrPort, func(string)) {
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
	proxy := port(t, 0)
	cluster := port(t, proxy)
	sep := string(os.PathListSeparator)
	cmd := exec.CommandContext(ctx, "java", "-Xmx384m", "-Djava.net.preferIPv4Stack=true",
		"-Dcoherence.localhost=127.0.0.1", "-Dcoherence.wka=127.0.0.1",
		fmt.Sprintf("-Dcoherence.cluster=go-extend-%d-%d", os.Getpid(), proxy), "-Dcoherence.clusterport="+strconv.Itoa(cluster),
		"-Dcoherence.cacheconfig=server.xml", "-Dcoherence.pof.config=pof.xml", "-Dcoherence.serializer=pof",
		"-Dproof.port="+strconv.Itoa(proxy), "-cp", classes+sep+"testdata"+sep+jar, "sample.Peer")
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
	return netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(proxy)), func(name string) {
		_, err := io.WriteString(in, name+"\n")
		check(t, err)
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
	addr, verify := startPeer(t, ctx, jar)
	open := func() (*Session, *Cache) {
		t.Helper()
		session, err := Dial(ctx, addr)
		check(t, err)
		t.Cleanup(session.Close)
		cache, err := session.Ensure(ctx, "parcels")
		check(t, err)
		return session, cache
	}
	s, c := open()
	other, b := open()
	alias, err := s.Ensure(ctx, "parcels")
	check(t, err)
	if alias != c {
		t.Fatal("acquisition did not share the handle")
	}
	lookup := func(c *Cache, k Key, want bool) pof.RawValue {
		t.Helper()
		v, found, err := c.Lookup(ctx, k)
		check(t, err)
		if found != want {
			t.Fatalf("found %v, expected %v", found, want)
		}
		return v
	}
	missing, nullable, zero := stringKey(t, "missing"), stringKey(t, "nullable"), stringKey(t, "zero")
	lookup(c, missing, false)
	null := encoded(t, nil)
	if !bytes.Equal(lookup(c, nullable, true).Bytes(), null.Bytes()) || !bytes.Equal(lookup(c, zero, true).Bytes(), encoded(t, int32(0)).Bytes()) {
		t.Fatal("mapped null or zero changed")
	}
	codec := proofCodec(t)
	key, err := NewKey(codec, composite{"shipment", 9000000001})
	check(t, err)
	model := pof.NewSerializer[parcel](codec)
	original := lookup(c, key, true).Bytes()
	v, err := model.Deserialize(original)
	check(t, err)
	if v == nil || v.Name != "original" || v.Number != 9000000001 || !v.Insured || v.Weight != 12 ||
		v.DataVersionFor(8101) != 5 || v.DataVersionFor(8102) != 5 || v.DataVersion() != 5 {
		t.Fatalf("wrong Java model: %+v", v)
	}
	// CE 26.10's generated getEvolvable uses the leaf version (5) for all
	// three levels of this freshly created parcel. Preserve the actual bytes.
	unchanged, err := model.Serialize(*v)
	check(t, err)
	if !bytes.Equal(unchanged, original) {
		t.Fatal("older reader changed untouched portable levels")
	}
	v.Name = "updated"
	v.Weight = 29
	data, err := model.Serialize(*v)
	check(t, err)
	updated, err := pof.NewRawValue(data)
	check(t, err)
	check(t, c.Put(ctx, key, updated))
	check(t, c.Put(ctx, stringKey(t, "go-null"), null))
	check(t, c.Remove(ctx, nullable))
	lookup(b, nullable, false)
	check(t, alias.Release(ctx))
	if _, _, err = c.Lookup(ctx, key); !errors.Is(err, ErrReleased) {
		t.Fatalf("released handle: %v", err)
	}
	replacement, err := s.Ensure(ctx, "parcels")
	check(t, err)
	if replacement == c {
		t.Fatal("released handle reused")
	}
	check(t, c.Release(ctx))
	if !bytes.Equal(lookup(replacement, key, true).Bytes(), data) {
		t.Fatal("release changed parcel")
	}
	s.Close()
	if _, _, err = replacement.Lookup(ctx, key); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("closed session: %v", err)
	}
	check(t, b.Put(ctx, stringKey(t, "written"), encoded(t, "survived")))
	if !bytes.Equal(lookup(b, key, true).Bytes(), data) {
		t.Fatal("second session lost parcel")
	}
	want := "updated"
	if peer := os.Getenv("EXTEND_DOTNET_PEER"); peer != "" {
		cmd := exec.CommandContext(ctx, "dotnet", peer, strconv.Itoa(int(addr.Port())))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("classic .NET exchange: %v\n%s", err, out)
		}
		want = "classic"
		after, err := model.Deserialize(lookup(b, key, true).Bytes())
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
