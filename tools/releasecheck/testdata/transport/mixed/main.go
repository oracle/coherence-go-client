/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

type key struct {
	Tenant string
	ID     int64
}

type associated key

func (k associated) GetAssociatedKey() any { return k.Tenant }

// The older Go model does not know the Tracked level or Destination.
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

func registry() *pof.Registry {
	var r pof.Registry
	check(pof.Register(&r, 10001, 0,
		func(w *pof.Writer, k key) { w.Write(0, k.Tenant); w.Write(1, k.ID) },
		func(r *pof.Reader) key { return key{pof.Read[string](r, 0), pof.Read[int64](r, 1)} }))
	check(pof.Register(&r, 10004, 0,
		func(w *pof.Writer, k associated) { w.Write(0, k.Tenant); w.Write(1, k.ID) },
		func(r *pof.Reader) associated { return associated{pof.Read[string](r, 0), pof.Read[int64](r, 1)} }))
	check(pof.RegisterPortable[Asset](&r, 8101, 1, pof.PortableField{Index: 0, Name: "Number"}, pof.PortableField{Index: 1, Name: "Name"}))
	check(pof.RegisterPortable[parcel](&r, 8103, 2, pof.PortableField{Index: 0, Name: "Insured"}, pof.PortableField{Index: 1, Name: "Weight"}))
	return &r
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	grpcAddr, extendAddr := os.Args[1], os.Args[2]
	expected := int32(must(strconv.Atoi(os.Args[3])))
	r := registry()
	open := func(transport coherence.Transport, address string) *coherence.Session {
		return must(coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(),
			coherence.WithFormat("pof"), coherence.WithPOFRegistry(r), coherence.WithTransport(transport),
			coherence.WithSharedCacheHandles()))
	}
	g := open(coherence.TransportGRPC, grpcAddr)
	defer closeSession(g)
	x := open(coherence.TransportExtend, extendAddr)
	defer closeSession(x)
	j := must(coherence.NewSession(ctx, coherence.WithAddress(grpcAddr), coherence.WithPlainText()))
	defer closeSession(j)
	require(g.ID() != x.ID() && j.ID() != g.ID() && j.ID() != x.ID(), "sessions share identity")
	require(j.GetTransport() == coherence.TransportGRPC && j.GetOptions().Format == "json" && j.GetProtocolVersion() == expected, "mixed defaults")
	require(g.GetTransport() == coherence.TransportGRPC && g.GetOptions().Format == "pof" && g.GetProtocolVersion() == expected, "gRPC negotiation")
	profile := x.Capabilities()
	require(profile.Transport == coherence.TransportExtend && x.GetProtocolVersion() == -1 && x.GetOptions().Format == "pof" && profile.ExtendEndpoint == extendAddr && profile.MessagingVersion == 3 && profile.CacheServiceVersion == 2 && profile.NamedCacheVersion == 13, "Extend negotiation")
	info := must(g.GetCacheServiceInfo())
	require(info.ProtocolVersion == expected && (expected == 0 && info.ServerVersion == "" || expected == 1 && info.ServerVersion == "26.10"), "unexpected server metadata: "+info.ServerVersion)
	fmt.Printf("coexistence gRPC JSON/POF cache=%d Extend POF protocols=3/2/13\n", expected)

	// Stock CE 26.10 can negotiate only CacheService 2. Refusal must
	// leave the ordinary session usable on every provider and format.
	for _, session := range []*coherence.Session{j, g, x} {
		m := must(coherence.GetNamedCache[string, string](session, "shared"))
		before := session.Capabilities()
		report := must(coherence.ProbeCacheCapabilities(ctx, m, coherence.OperationOrderedPages, coherence.OperationContinuousAggregation, coherence.OperationManagedTrigger))
		require(report[0].Effective == coherence.CapabilityUnknown && !report[0].ProtocolSupported && report[1].Effective == coherence.CapabilityUnknown && report[1].ProtocolSupported == (session == x || expected == 1) && !report[2].ClientSupported && before == session.Capabilities(), "incorrect legacy or native capability evidence")
		q, err := coherence.NewOrderedPages(m, nil, coherence.OrderedPageOptions{Target: coherence.OrderByKey, PageSize: 1})
		if session.GetProtocolVersion() == 1 {
			check(err)
			_, err = q.Next(ctx)
			check(q.Close(ctx))
		}
		require(errors.Is(err, coherence.ErrUnsupportedOperation), "expected ordered page refusal")
		equal(must(m.Get(ctx, "hello")), "native")
		m.Release()
	}
	fmt.Println("ordered page refusal and ordinary cache reuse verified")
	exchange(ctx, j, "native", "json")
	closeSession(j)
	exchange(ctx, g, "json", "grpc")
	exchange(ctx, x, "grpc", "mixed")
	presence(ctx, x)
	presence(ctx, g)
	ownership(ctx, x, g, r)
	ownership(ctx, g, x, r)
	hierarchy(ctx, x, g, r)
	keys(ctx, x, g)
	observe(ctx, "from-extend", x, g)
	observe(ctx, "from-grpc", g, x)
	checkProfile(ctx, x, extendAddr)
	guarded(ctx, grpcAddr, expected)
	transfer(ctx, x, g)
	transfer(ctx, g, x)
	maintained(ctx, x, g, expected)
	for _, bundled := range []bool{false, true} {
		lostReply(ctx, open, coherence.TransportGRPC, grpcAddr, x, bundled)
		lostReply(ctx, open, coherence.TransportExtend, extendAddr, g, bundled)
	}

	// Retiring one provider cannot revoke handles on the other.
	survivor := must(coherence.GetNamedCache[string, string](g, "shared"))
	closeSession(x)
	equal(must(survivor.Get(ctx, "hello")), "mixed")
	replacement := open(coherence.TransportExtend, extendAddr)
	defer closeSession(replacement)
	peer := must(coherence.GetNamedCache[string, string](replacement, "shared"))
	closeSession(g)
	equal(must(peer.Get(ctx, "hello")), "mixed")
	fmt.Println("independent close in both directions verified")
}

// Both providers use the same POF definitions. The ordinary gRPC cache
// keeps its negotiated version even when an operation uses a v2 subchannel.
func maintained(ctx context.Context, x, g *coherence.Session, version int32) {
	const wide int64 = 9007199254740993
	a := must(coherence.GetNamedMap[string, int64](x, "maintained"))
	b := must(coherence.GetNamedCache[string, int64](g, "maintained"))
	defer b.Release()
	id := extractors.Identity[int64]()
	positive := filters.Greater(id, int64(0))
	count := must(coherence.NewContinuousAggregation(a, positive, aggregators.Count()))
	sum := must(coherence.NewContinuousAggregation(a, positive, aggregators.LongSum(id)))
	must(b.Put(ctx, "wide", wide))
	check(count.Register(ctx))
	peerCount, err := coherence.NewContinuousAggregation(b, positive, aggregators.Count())
	if version == 0 {
		require(errors.Is(err, coherence.ErrContinuousAggregationUnsupported), "v0 continuous negotiation")
		equal(must(count.Query(ctx)), int64(1))
		check(count.Remove(ctx))
		equal(must(b.Get(ctx, "wide")), wide)
		a.Release()
		fmt.Println("v0 refused maintained aggregation and native definition remained usable")
		return
	}
	check(err)
	peerSum := must(coherence.NewContinuousAggregation(b, positive, aggregators.LongSum(id)))
	equal(must(peerCount.Query(ctx)), int64(1))
	check(peerSum.Register(ctx))
	equal(must(sum.Query(ctx)), wide)
	check(peerCount.Register(ctx)) // identical registration is shared
	must(a.Put(ctx, "second", int64(17)))
	equal(must(peerSum.Query(ctx)), wide+17)
	must(b.Put(ctx, "wide", int64(-1)))
	equal(must(sum.Query(ctx)), int64(17))
	equal(must(count.Query(ctx)), int64(1))
	all := must(coherence.NewContinuousAggregation(b, filters.Always(), aggregators.Count()))
	_, err = all.Query(ctx)
	require(err != nil, "mismatched filter selected positive count")
	check(all.Register(ctx))
	equal(must(all.Query(ctx)), int64(2))
	check(peerCount.Remove(ctx))
	_, err = count.Query(ctx)
	require(err != nil, "native query after gRPC removal")
	equal(must(all.Query(ctx)), int64(2))
	equal(must(sum.Query(ctx)), int64(17))
	check(sum.Remove(ctx))
	_, err = peerSum.Query(ctx)
	require(err != nil, "gRPC query after native removal")
	check(sum.Register(ctx))
	a.Release()
	_, err = sum.Query(ctx)
	require(errors.Is(err, coherence.ErrReleased), "released definition")
	equal(must(peerSum.Query(ctx)), int64(17))
	check(peerSum.Remove(ctx))
	check(all.Remove(ctx))
	require(g.GetProtocolVersion() == version, "changed ordinary gRPC protocol")
	fmt.Println("shared v13 and gRPC v2 count and long sum verified in both directions")
}

func ownership(ctx context.Context, s, peer *coherence.Session, registry *pof.Registry) {
	name := "ownership-" + string(s.GetTransport())
	witness := must(coherence.GetNamedCache[string, int32](peer, name))
	defer witness.Release()
	m := must(coherence.GetNamedMap[string, int32](s, name))
	c := must(coherence.GetNamedCache[string, int32](s, name))
	require(m == c && c != witness, "map-first ownership")
	must(m.Put(ctx, "value", 42))
	equal(must(witness.Get(ctx, "value")), int32(42))
	bad, err := coherence.GetNamedMap[string, pof.RawValue](s, name)
	require(bad == nil && err != nil, "simultaneous raw and typed owners")
	expiring, err := coherence.GetNamedCache[string, int32](s, name, coherence.WithExpiry(time.Minute))
	require(expiring == nil && err != nil, "changed default expiry under a map")
	c.Release()
	_, err = m.Get(ctx, "value")
	require(errors.Is(err, coherence.ErrReleased), "released cache left map active")

	raw := must(coherence.GetNamedCache[string, pof.RawValue](s, name))
	alias := must(coherence.GetNamedMap[string, pof.RawValue](s, name))
	require(raw == alias, "cache-first raw ownership")
	m.Release()
	require(errors.Is(c.Destroy(ctx), coherence.ErrReleased), "retired alias attempted destroy")
	v := must(alias.Get(ctx, "value"))
	want := must(pof.NewSerializer[int32](pof.NewCodec(registry)).Serialize(42))
	require(v != nil && bytes.Equal(v.Bytes(), want), "raw POF after local release")
	alias.Release()
	_, err = raw.Get(ctx, "value")
	require(errors.Is(err, coherence.ErrReleased), "released map left cache active")

	fresh := must(coherence.GetNamedCache[string, int32](s, name, coherence.WithExpiry(time.Minute)))
	defer fresh.Release()
	require(fresh != c && fresh == must(coherence.GetNamedCache[string, int32](s, name)), "cache expiry lost")
	conflict, err := coherence.GetNamedMap[string, int32](s, name)
	require(conflict == nil && err != nil, "map inherited cache-only expiry")
	raw.Release()
	equal(must(witness.Put(ctx, "value", 43)), int32(42))
	equal(must(fresh.Get(ctx, "value")), int32(43))
	fmt.Println(s.GetTransport(), "shared map, cache, raw, expiry and stale release verified")
}

func presence(ctx context.Context, s *coherence.Session) {
	q := must(coherence.GetNamedCache[string, int32](s, "shared"))
	test := func(c coherence.NamedCache[string, int32]) {
		for _, k := range []string{"missing", "nullable", "zero"} {
			v, found, err := c.Lookup(ctx, k)
			check(err)
			require(found == (k != "missing") && (v == nil) == (k != "zero"), "incorrect membership: "+k)
			if k == "zero" {
				equal(v, int32(0))
			}
		}
	}
	test(q)
	q.Release()
	fresh := must(coherence.GetNamedCache[string, int32](s, "shared"))
	defer fresh.Release()
	require(fresh != q, "reused released handle")
	q.Release()
	test(fresh)
	fmt.Printf("%s missing, mapped null and zero across reacquisition\n", s.GetTransport())
}

func hierarchy(ctx context.Context, x, g *coherence.Session, r *pof.Registry) {
	k := key{"shipment", 9000000001}
	raw := must(coherence.GetNamedCache[key, pof.RawValue](g, "parcels"))
	original := must(raw.Get(ctx, k))
	raw.Release()
	m := pof.NewSerializer[parcel](pof.NewCodec(r))
	a := must(coherence.GetNamedCache[key, parcel](x, "parcels"))
	b := must(coherence.GetNamedCache[key, parcel](g, "parcels"))
	v := must(a.Get(ctx, k))
	require(v != nil && v.Insured && v.Number == k.ID && v.Name == "original" && v.Weight == 12 && v.DataVersionFor(8101) == 5 && v.DataVersionFor(8102) == 5 && v.DataVersion() == 5, "Java hierarchy")
	require(original != nil && bytes.Equal(original.Bytes(), must(m.Serialize(*v))), "initial parcel bytes")
	v.Name = "updated"
	old := must(a.Put(ctx, k, *v))
	require(old != nil && old.Name == "original", "previous Extend value")
	read := must(b.Get(ctx, k))
	require(read != nil && bytes.Equal(must(m.Serialize(*read)), must(m.Serialize(*v))), "gRPC readback")
	read.Weight = 29
	old = must(b.Put(ctx, k, *read))
	require(old != nil && old.Name == "updated" && old.Weight == 12, "previous gRPC value")
	result := must(a.Get(ctx, k))
	require(result != nil && bytes.Equal(must(m.Serialize(*result)), must(m.Serialize(*read))), "Extend readback")
	fmt.Println("Java composite key and both edits preserved unread POF hierarchy")
}

func keys(ctx context.Context, x, g *coherence.Session) {
	a := must(coherence.GetNamedCache[associated, int64](x, "related"))
	b := must(coherence.GetNamedCache[associated, int64](g, "related"))
	first, second := associated{"north", 100}, associated{"north", 200}
	equal(must(a.Put(ctx, first, 73)), int64(71))
	equal(must(b.Get(ctx, first)), int64(73))
	require(must(b.Put(ctx, second, 79)) == nil, "same association merged keys")
	equal(must(a.Get(ctx, second)), int64(79))
	p := must(coherence.GetNamedCache[any, string](x, "widths"))
	q := must(coherence.GetNamedCache[any, string](g, "widths"))
	require(must(p.Put(ctx, int32(42), "int")) == nil && must(q.Put(ctx, int64(42), "long")) == nil, "key widths merged")
	equal(must(p.Get(ctx, int64(42))), "long")
	equal(must(q.Get(ctx, int32(42))), "int")
	fmt.Println("associated keys and Integer/Long identities verified")

	// The classic .NET peer also checks these exact bulk values when enabled.
	bulk := must(coherence.GetNamedMap[string, any](g, "shared-ops"))
	check(bulk.PutAll(ctx, map[string]any{"wide": int64(9007199254740993), "null": nil}))
	peer := must(coherence.GetNamedMap[string, int64](x, "shared-ops"))
	equal(must(peer.Get(ctx, "wide")), int64(9007199254740993))
	v, found, err := peer.Lookup(ctx, "null")
	check(err)
	require(v == nil && found, "lost mapped null on bulk write")
	checkRankedPages(ctx, peer)
}

// Page the values written by gRPC without mutating the classic peer's fixture.
func checkRankedPages(ctx context.Context, peer coherence.NamedMap[string, int64]) {
	pages := must(coherence.NewEntryPager(peer, nil, 1, coherence.OrderBy(extractors.Safe[int64](true))))
	first := must(pages.Next(ctx))
	require(len(first) == 1 && first[0].Key == "null" && first[0].Value == nil, "lost ranked null")
	second := must(pages.Next(ctx))
	require(len(second) == 1 && second[0].Key == "wide", "lost ranked Long")
	equal(second[0].Value, int64(9007199254740993))
	require(len(must(pages.Next(ctx))) == 0, "unexpected third rank")
	back := must(pages.Previous(ctx))
	require(len(back) == 1 && back[0].Key == "wide", "wrong previous page")
	equal(back[0].Value, int64(9007199254740993))
	fmt.Println("Extend numbered pages verified against gRPC null and wide Long")
}

func observe(ctx context.Context, name string, writer, reader *coherence.Session) {
	const wide int64 = 9007199254740993
	w := must(coherence.GetNamedCache[string, int64](writer, name))
	r := must(coherence.GetNamedCache[string, int64](reader, name))
	check(w.PutAll(ctx, map[string]int64{"two": 2, "wide": 41}))
	equal(must(r.Get(ctx, "wide")), int64(41))
	updates := make(chan coherence.MapEvent[string, int64], 2)
	listener := coherence.NewMapListener[string, int64]().OnUpdated(func(e coherence.MapEvent[string, int64]) { updates <- e })
	check(r.AddKeyListener(ctx, listener, "wide"))
	primes := make(chan coherence.MapEvent[string, int64], 4)
	priming := coherence.NewMapListener[string, int64]().OnAny(func(e coherence.MapEvent[string, int64]) { primes <- e })
	priming.SetPriming()
	check(r.AddKeyListener(ctx, priming, "wide"))
	expect := func(events <-chan coherence.MapEvent[string, int64], prime bool, value int64) {
		select {
		case e := <-events:
			equal(must(e.Key()), "wide")
			require(must(e.IsPriming()) == prime, "unexpected prime")
			old := must(e.OldValue())
			require(e.Type() == coherence.EntryUpdated, "expected an update")
			if !prime {
				equal(old, int64(41))
			}
			equal(must(e.NewValue()), value)
		case <-time.After(10 * time.Second):
			panic("missing peer update: " + name)
		}
	}
	expect(primes, true, 41)
	equal(must(w.Put(ctx, "wide", wide)), int64(41))
	expect(updates, false, wide)
	expect(primes, false, wide)
	check(r.RemoveKeyListener(ctx, priming, "wide"))
	fmt.Println(name, "isolated prime and full old/new for both owners verified")
	check(r.RemoveKeyListener(ctx, listener, "wide"))
	equal(must(r.Get(ctx, "wide")), wide)
	id := extractors.Identity[int64]()
	count := 0
	for row := range r.EntrySetFilter(ctx, filters.Greater(id, int64(2))) {
		check(row.Err)
		require(row.Key == "wide" && row.Value == wide, "wrong query result")
		count++
	}
	require(count == 1, "query cardinality")
	equal(must(coherence.Aggregate(ctx, r, aggregators.LongSum(id))), wide+2)
	fmt.Println(name, "listener, previous value, query and exact sum verified")
	destroy(ctx, name+"-temporary", writer, reader)
}

func destroy(ctx context.Context, name string, writer, reader *coherence.Session) {
	wm := must(coherence.GetNamedMap[string, int32](writer, name))
	w := must(coherence.GetNamedCache[string, int32](writer, name))
	r := must(coherence.GetNamedCache[string, int32](reader, name))
	rm := must(coherence.GetNamedMap[string, int32](reader, name))
	require(wm == w && rm == r, "destroy handles not shared")
	must(w.Put(ctx, "key", 42))
	equal(must(r.Get(ctx, "key")), int32(42))
	gone := make(chan struct{}, 1)
	r.AddLifecycleListener(coherence.NewMapLifecycleListener[string, int32]().OnDestroyed(
		func(coherence.MapLifecycleEvent[string, int32]) { gone <- struct{}{} }))
	check(wm.Destroy(ctx))
	select {
	case <-gone:
	case <-time.After(10 * time.Second):
		panic("missing peer destruction: " + name)
	}
	for _, alias := range []coherence.NamedMap[string, int32]{wm, w, rm, r} {
		_, err := alias.Get(ctx, "key")
		require(errors.Is(err, coherence.ErrDestroyed), "destroyed alias remained active")
	}
	reopened := must(coherence.GetNamedCache[string, int32](reader, name))
	defer reopened.Release()
	rm.Release()
	require(must(reopened.Get(ctx, "key")) == nil, "data survived destroy")
	fmt.Println(name, "peer destruction verified")
}

func checkProfile(ctx context.Context, x *coherence.Session, addr string) {
	if bad, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithTransport(coherence.TransportExtend), coherence.WithFormat("json")); err == nil {
		bad.Close()
		panic("accepted JSON on Extend")
	} else {
		require(errors.Is(err, coherence.ErrInvalidFormat), "unexpected format error")
	}
	_, err := x.GetCacheServiceInfo()
	require(errors.Is(err, coherence.ErrUnsupportedOperation), "gRPC diagnostics on Extend")
	c := must(coherence.GetNamedCache[string, string](x, "shared"))
	require(must(c.IsReady(ctx)), "shared cache is not ready on Extend")
	_, err = coherence.GetNamedQueue[int64](ctx, x, "absent", coherence.Queue)
	require(errors.Is(err, coherence.ErrUnsupportedOperation), "implicit queue")
	_, err = coherence.GetNamedTopic[string](ctx, x, "absent")
	require(errors.Is(err, coherence.ErrUnsupportedOperation), "implicit topic")
	equal(must(c.Get(ctx, "hello")), "mixed")
	require(x.Capabilities().TopicServiceVersion == 0 && x.Capabilities().ExtendGeneration == 1, "changed provider after refusal")
	fmt.Println("unsupported operations rejected and messaging remained opt-in")
}

// Delay only the response direction. The other transport must observe
// the write before we cancel, then overwrite it before releasing replies.
func lostReply(ctx context.Context, open func(coherence.Transport, string) *coherence.Session, provider coherence.Transport, addr string, observer *coherence.Session, bundled bool) {
	l := must(net.Listen("tcp4", "127.0.0.1:0"))
	life, stop := context.WithCancel(ctx)
	var tasks sync.WaitGroup
	var hold atomic.Bool
	held := make(chan struct{}, 1)
	resume := make(chan struct{})
	defer func() { stop(); _ = l.Close(); tasks.Wait() }()
	tasks.Go(func() {
		for {
			down, err := l.Accept()
			if err != nil {
				return
			}
			tasks.Go(func() {
				defer down.Close()
				up, err := (&net.Dialer{}).DialContext(life, "tcp", addr)
				if err != nil {
					return
				}
				defer up.Close()
				detach := context.AfterFunc(life, func() { _ = up.Close(); _ = down.Close() })
				defer detach()
				tasks.Go(func() { _, _ = io.Copy(up, down); _ = up.Close() })
				buf := make([]byte, 32768)
				for {
					n, err := up.Read(buf)
					if n > 0 {
						if hold.Load() {
							select {
							case held <- struct{}{}:
							default:
							}
							select {
							case <-life.Done():
								return
							case <-resume:
							}
						}
						if _, werr := down.Write(buf[:n]); werr != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			})
		}
	})
	writer := open(provider, l.Addr().String())
	defer closeSession(writer)
	name := "unconfirmed-" + string(provider)
	if bundled {
		name = "bundled-" + string(provider)
	}
	cache := must(coherence.GetNamedCache[string, int32](writer, name))
	witness := must(coherence.GetNamedCache[string, int32](observer, name))
	require(must(cache.Get(ctx, "key")) == nil, "unexpected initial data")
	put := func(ctx context.Context, key string, v int32) error { _, e := cache.Put(ctx, key, v); return e }
	var bundle *coherence.WriteBundler[string, int32]
	if bundled {
		bundle = must(coherence.NewWriteBundler(cache, 2, time.Hour))
		defer bundle.Close()
		put = bundle.Put
	}
	cause := errors.New("abandon write")
	before, cancel := context.WithCancelCause(ctx)
	cancel(cause)
	err := put(before, "absent", 76)
	require(errors.Is(err, cause) && !errors.Is(err, coherence.ErrUncertainMutation), "pre-canceled write")
	pending, abandon := context.WithCancelCause(ctx)
	defer abandon(nil)
	done := make(chan error, 1)
	hold.Store(true)
	go func() { done <- put(pending, "key", 77) }()
	sibling := make(chan error, 1)
	if bundled {
		go func() { sibling <- put(ctx, "second", 79) }()
	}
	wait, finish := context.WithTimeout(ctx, 10*time.Second)
	defer finish()
	select {
	case <-held:
	case <-wait.Done():
		panic("no withheld reply")
	case err := <-done:
		panic(fmt.Sprintf("write finished early: %v", err))
	}
	for {
		if value := must(witness.Get(wait, "key")); value != nil {
			equal(value, int32(77))
			break
		}
		select {
		case <-wait.Done():
			panic("applied write not observed")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if bundled {
		equal(must(witness.Get(wait, "second")), int32(79))
	}
	abandon(cause)
	select {
	case err := <-done:
		require(errors.Is(err, cause) && errors.Is(err, coherence.ErrUncertainMutation), fmt.Sprintf("lost confirmation: %v", err))
	case <-wait.Done():
		panic("cancellation did not interrupt write")
	}
	equal(must(witness.Put(ctx, "key", 78)), int32(77))
	hold.Store(false)
	if bundled {
		select {
		case err := <-sibling:
			panic(fmt.Sprintf("sibling returned before acknowledgment: %v", err))
		default:
		}
	}
	close(resume)
	if bundled {
		check(<-sibling)
		reader := must(coherence.NewReadBundler(cache, 2, time.Hour))
		defer reader.Close()
		both := func(f func(string), a, b string) {
			var wg sync.WaitGroup
			wg.Go(func() { f(a) })
			f(b)
			wg.Wait()
		}
		both(func(k string) {
			v, found, e := reader.Get(ctx, k)
			check(e)
			require(found, "missing bundled row")
			equal(v, map[string]int32{"key": 78, "second": 79}[k])
		}, "key", "second")
		both(func(k string) { check(bundle.Remove(ctx, k)) }, "second", "absent")
		require(must(witness.Get(ctx, "second")) == nil, "bundled removal failed")
		fmt.Printf("%s shared write survived sibling cancellation, bundled reads and removals verified\n", provider)
	}
	equal(must(cache.Get(ctx, "key")), int32(78))
	require(must(witness.Get(ctx, "absent")) == nil, "pre-canceled write applied")
	require(writer.GetTransport() == provider, "transport changed after cancellation")
	if !bundled {
		fmt.Printf("withheld %s reply: peer verified 77, cancellation and 78 without replay\n", provider)
	}
}
