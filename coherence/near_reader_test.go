/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto"
)

func TestNearReaderSubscription(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			ctx := t.Context()
			m, err := GetNamedMap[int, string](s, "readers")
			if err != nil {
				t.Fatal(err)
			}
			bc := m.getBaseClient()
			if r, err := NewEncodedNearReader(ctx, m); err == nil || r != nil {
				t.Fatal("accepted JSON encoded reader")
			}
			for _, opt := range []NearCacheOptions{{HighUnits: 1}, {TTL: time.Second, InvalidationStrategy: ListenAllInvalidate}} {
				if r, err := NewNearReader(ctx, m, opt); err == nil || r != nil {
					t.Fatal("accepted refresh or unbounded reader")
				}
			}
			var first *NearReader[int, string]
			open := func() error {
				var err error
				first, err = NewNearReader(ctx, m)
				return err
			}
			done := runListenerOp(open)
			receiveListener(t, calls).send(t, "reject")
			if receiveListener(t, done) == nil || first != nil || bc.readers.active() {
				t.Fatal("failed subscription published a reader")
			}
			done = runListenerOp(open)
			sub := receiveListener(t, calls)
			if !sub.lite || !sub.subscribe || bc.readers.active() {
				t.Fatal("first reader needs a lite ACK")
			}
			sub.send(t, "ack")
			requireListenerSuccess(t, done)
			second, err := NewNearReader(ctx, m, NearCacheOptions{HighUnits: 1, InvalidationStrategy: ListenAllInvalidate})
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range []*NearReader[int, string]{first, second} {
				r.client.nearCache.Put(1, "other")
				r.client.nearCache.Put(0, "old")
			}
			if first.Stats().Size() != 2 || second.Stats().Size() != 1 || bc.nearCache != nil {
				t.Fatal("limits or handle cache shared")
			}
			seen := make(chan bool, 1)
			public := NewMapListener[int, string]().OnAny(func(e MapEvent[int, string]) {
				v, err := e.NewValue()
				seen <- err == nil && v != nil && *v == "new" && first.Stats().Size() == 1 && second.Stats().Size() == 0
			})
			done = runListenerOp(func() error { return m.AddListener(ctx, public) })
			upgrade := receiveListener(t, calls)
			if upgrade.lite || !upgrade.subscribe {
				t.Fatal("expected full upgrade")
			}
			upgrade.send(t, "ack", "new")
			requireListenerSuccess(t, done)
			if !receiveListener(t, seen) {
				t.Fatal("callback preceded invalidation")
			}
			// Retain the full route through final removal. No unsubscribe gap.
			if err = m.RemoveListener(ctx, public); err != nil {
				t.Fatal(err)
			}
			second.client.nearCache.Put(0, "again")
			recovery := bc.listeners.set.recovery
			loseListeners(t, recovery)
			restore := receiveListener(t, calls)
			if !restore.subscribe || restore.lite || first.Stats().Size()+second.Stats().Size() != 0 {
				t.Fatal("lost full subscription or retained entries through gap")
			}
			requireListenerSuccess(t, runListenerOp(func() error { first.Close(); first.Close(); return nil }))
			if !first.Closed() || second.Closed() {
				t.Fatal("incorrect reader lifetimes")
			}
			restore.send(t, "ack")
			settled(t, recovery)
			done = runListenerOp(func() error { second.Close(); return nil })
			remove := receiveListener(t, calls)
			if remove.subscribe || remove.filterID != restore.filterID {
				t.Fatal("incorrect last unsubscribe")
			}
			remove.send(t, "ack")
			requireListenerSuccess(t, done)
			if bc.readers.active() || !bc.listenerActive() || len(bc.listeners.set.routes) != 0 {
				t.Fatal("last close leaked a route or closed the handle")
			}
		})
	}
}

func testReader(t *testing.T, m NamedMap[int, string]) *NearReader[int, string] {
	t.Helper()
	r, err := NewNearReader(t.Context(), m)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func readerGet(ctx context.Context, r *NearReader[int, string], key int, def, want string) <-chan error {
	return runListenerOp(func() error {
		v, err := r.GetOrDefault(ctx, key, def)
		if err == nil && (v == nil || *v != want) {
			return errors.New("unexpected reader result")
		}
		return err
	})
}

func joinedReader(t *testing.T, r *NearReader[int, string]) {
	t.Helper()
	l := r.client.nearCache
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		l.Lock()
		f := l.fills[0]
		joined := f != nil && f.load.waiters == 2
		l.Unlock()
		if joined {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("second caller did not join the load")
}

func TestNearReaderCancellation(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	r, sibling := testReader(t, m), testReader(t, m)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	one := readerGet(ctx, r, 0, "one", "one")
	reply := receiveListener(t, rpc.gets)
	two := readerGet(t.Context(), r, 0, "two", "two")
	joinedReader(t, r)
	cancel()
	if !errors.Is(receiveListener(t, one), context.Canceled) {
		t.Fatal("owner was not canceled")
	}
	reply <- &pb.OptionalValue{}
	requireListenerSuccess(t, two)
	if r.Stats().Size() != 0 {
		t.Fatal("caller default admitted")
	}
	one = readerGet(t.Context(), r, 0, "", "")
	late := receiveListener(t, rpc.gets)
	two = readerGet(t.Context(), r, 0, "", "")
	joinedReader(t, r)
	other := readerGet(t.Context(), sibling, 0, "", "other")
	peer := receiveListener(t, rpc.gets)
	r.Close()
	for _, done := range []<-chan error{one, two, readerGet(t.Context(), r, 0, "", "")} {
		if !errors.Is(receiveListener(t, done), ErrNearReaderClosed) {
			t.Fatal("closed reader returned success")
		}
	}
	late <- &pb.OptionalValue{Present: true, Value: nearRow(0, "late").Value}
	peer <- &pb.OptionalValue{Present: true, Value: nearRow(0, "other").Value}
	requireListenerSuccess(t, other)
	requireListenerSuccess(t, readerGet(t.Context(), sibling, 0, "", "other"))
	if sibling.Stats().GetCacheHits() != 1 || r.Stats().Size() != 0 || m.GetNearCacheStats().Size() != 0 {
		t.Fatal("lifetime or cache leaked across readers")
	}
	m.getBaseClient().session.Close()
	if !sibling.Closed() || sibling.Stats().Size() != 0 {
		t.Fatal("session close retained a reader")
	}
}

func TestNearReaderWriteOverlap(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	start := func(k int) func() { return m.getBaseClient().session.fenceNear(m.Name(), nearRow(k, "").Key) }
	end0, end1 := start(0), start(1)
	r := testReader(t, m)
	end2 := start(2)
	read := func(k int) {
		t.Helper()
		done := readerGet(t.Context(), r, k, "", "value")
		receiveListener(t, rpc.gets) <- &pb.OptionalValue{Present: true, Value: nearRow(k, "value").Value}
		requireListenerSuccess(t, done)
	}
	end1()
	read(3)
	if r.Stats().Size() != 0 || r.Stats().GetCacheMisses() != 0 {
		t.Fatal("late reader warmed too soon")
	}
	end0()
	read(3)
	read(2)
	if r.Stats().Size() != 1 || r.Stats().GetCacheBypasses() != 2 || r.Stats().GetCacheMisses() != 1 {
		t.Fatal("later write must fence only its own key")
	}
	end2()
	read(2)
	end3 := start(3)
	repeat := start(3)
	end3()
	read(3)
	requireListenerSuccess(t, readerGet(t.Context(), r, 2, "", "value"))
	repeat()
	if r.Stats().GetCacheBypasses() != 3 || r.Stats().GetCacheInvalidations() != 1 || r.Stats().GetCacheHits() != 1 {
		t.Fatal("overlapping writes lost their fences")
	}
	r.Stats().ResetStats()
	if r.Stats().Size() != 1 || r.Stats().GetCacheInvalidations()+r.Stats().GetCacheBypasses() != 0 {
		t.Fatal("reset lost size or retained counts")
	}
	endAll := m.getBaseClient().session.fenceNear(m.Name())
	read(2)
	endAll()
	if r.Stats().Size() != 0 || r.Stats().GetCacheInvalidations() != 1 {
		t.Fatal("unbounded mutation must block all keys")
	}
}

func TestNearReaderBatch(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	r := testReader(t, m)
	ctx := t.Context()
	var rows []Entry[int, *string]
	begin := func() (<-chan error, *nearTestRows) {
		t.Helper()
		done := runListenerOp(func() error {
			var err error
			rows, err = r.GetAll(ctx, []int{0, 1, 2})
			return err
		})
		return done, receiveListener(t, rpc.bulk)
	}
	done, call := begin()
	call.rows <- nearRow(0, "old")
	call.rows <- nil
	if !errors.Is(receiveListener(t, done), io.ErrUnexpectedEOF) || rows != nil || r.Stats().Size() != 0 {
		t.Fatal("failed batch returned or cached a partial row")
	}
	done, call = begin()
	call.rows <- nearRow(1, "duplicate")
	call.rows <- nearRow(1, "duplicate")
	close(call.rows)
	if receiveListener(t, done) == nil || rows != nil || r.Stats().Size() != 0 {
		t.Fatal("duplicate response accepted")
	}
	done, call = begin()
	call.rows <- nearRow(0, "old")
	bc := m.getBaseClient()
	id := bc.listeners.filters[defaultFilter].filterID
	change := func(key []byte) {
		bc.dispatchMapEvent(&mapEvent[int, string]{source: m, keyBytes: &key, eventType: EntryUpdated}, []int64{id})
	}
	change(nearRow(0, "").Key)
	call.rows <- nearRow(1, "clean")
	close(call.rows)
	requireListenerSuccess(t, done)
	if len(rows) != 2 || r.Stats().Size() != 1 || r.client.nearCache.Get(0) != nil {
		t.Fatal("changed row warmed or lost clean row")
	}
	*rows[1].Value = "changed"
	requireListenerSuccess(t, readerGet(ctx, r, 1, "", "clean"))
	change([]byte("\x15{"))
	if r.Stats().Size() != 0 || r.Stats().GetCacheInvalidations() != 1 {
		t.Fatal("unreadable key retained entries")
	}
	pending := readerGet(ctx, r, 1, "", "")
	receiveListener(t, rpc.gets)
	done, call = begin()
	r.Close()
	for _, result := range []<-chan error{pending, done} {
		if !errors.Is(receiveListener(t, result), ErrNearReaderClosed) {
			t.Fatal("pending bypass survived close")
		}
	}
	receiveListener(t, call.ctx.Done())
	if r.Stats().GetCacheBypasses() != 4 || rows != nil {
		t.Fatal("expected one single and three bulk bypasses")
	}
}

// The last reader may leave while its subscription is being replayed.
// Its late ACK must not leave a phantom listener on the source.
func TestNearReaderCloseDuringReplay(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "last")
			if err != nil {
				t.Fatal(err)
			}
			var reader *NearReader[int, string]
			open := func() error {
				var err error
				reader, err = NewNearReader(t.Context(), m)
				return err
			}
			done := runListenerOp(open)
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			recovery := m.getBaseClient().listeners.set.recovery
			loseListeners(t, recovery)
			restore := receiveListener(t, calls)
			requireListenerSuccess(t, runListenerOp(func() error { reader.Close(); return nil }))
			restore.send(t, "ack")
			remove := receiveListener(t, calls)
			if remove.subscribe || remove.filterID != restore.filterID {
				t.Fatal("replayed listener was not retired")
			}
			remove.send(t, "ack")
			done = runListenerOp(open)
			replacement := receiveListener(t, calls)
			if !replacement.subscribe || replacement.filterID == restore.filterID {
				t.Fatal("reused retired registration")
			}
			replacement.send(t, "ack")
			requireListenerSuccess(t, done)
			if reader.Closed() {
				t.Fatal("new reader closed")
			}
			done = runListenerOp(func() error { reader.Close(); return nil })
			receiveListener(t, calls).send(t, "reject")
			requireListenerSuccess(t, done)
			bc := m.getBaseClient()
			if !reader.Closed() || bc.readers.active() || len(bc.listeners.filters) != 0 {
				t.Fatal("unsubscribe failure revived reader")
			}
		})
	}
}

func TestNearReaderWriteBound(t *testing.T) {
	m, _, _ := nearTestMap(t)
	r := testReader(t, m)
	cache := r.client.nearCache
	cache.Put(-1, "hot")
	keys := make([][]byte, maxNearFills)
	for k := range keys {
		keys[k] = nearRow(k, "").Key
	}
	bc := m.getBaseClient()
	end := bc.session.fenceNear(m.Name(), keys...)
	if cache.Size() != 1 {
		t.Fatal("lost unrelated key at capacity")
	}
	overflow := bc.session.fenceNear(m.Name(), nearRow(maxNearFills, "").Key)
	if cache.Size() != 0 || len(bc.readers.blocked) != maxNearFills {
		t.Fatal("unbounded write keys or stale resident")
	}
	end()
	if _, f := r.client.lookupNear(r.client.nearGeneration(), -1); f != nil {
		t.Fatal("overflow write did not block refills")
	}
	overflow()
	if len(bc.readers.blocked) != 0 || bc.readers.all != 0 || bc.readers.writes != 0 {
		t.Fatal("pending writes were not retired")
	}
}
