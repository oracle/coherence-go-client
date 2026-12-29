/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Hold the shared writer, or accept a send and let the test drive the real
// v1 dispatcher. Only connection readiness uses the loopback session.
type pageWriter struct {
	pb.ProxyService_SubChannelClient
	sent   chan int64
	resume chan struct{}
}

func (w *pageWriter) Send(req *pb.ProxyRequest) error {
	w.sent <- req.Id
	<-w.resume
	return nil
}

func pageTestMap(ready *Session) (*NamedMapClient[int, string], *pageWriter) {
	w := &pageWriter{sent: make(chan int64, 4), resume: make(chan struct{})}
	s := &Session{conn: ready.conn, firstConnectAttempted: true, debugConnection: ready.debugConnection,
		sessOpts:          &SessionOptions{Format: defaultFormat, RequestTimeout: time.Second},
		genericSerializer: ready.genericSerializer, cacheIDMap: newSafeIDMap()}
	s.cacheIDMap.Add("pages", 1)
	s.v1StreamManagerCache = &streamManagerV1{session: s, requests: make(map[int64]proxyRequestChannel), serverProtocolVersion: 1,
		eventStream: &eventStreamV1{listenerStream: newListenerStream(), grpcStream: w}}
	return &NamedMapClient[int, string]{baseClient: newBaseClient[int, string](s, "pages", defaultFormat, s.sessOpts, &CacheOptions{})}, w
}

func sendPageBytes(t *testing.T, m *streamManagerV1, id int64, data ...string) {
	t.Helper()
	for _, v := range data {
		msg, err := anypb.New(wrapperspb.Bytes([]byte(v)))
		if err != nil {
			t.Fatal(err)
		}
		m.processResponse(id, &responseMessage{namedCacheResponse: &pb.NamedCacheResponse{Message: msg}})
	}
}

func TestQueryCancellationDuringSend(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	for _, paged := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			source, w := pageTestMap(ready)
			m := source.session.v1StreamManagerCache
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			seq := PagedKeys(ctx, source)
			if !paged {
				seq = StreamKeys(ctx, source, nil)
			}
			done := make(chan error, 1)
			go func() {
				for _, err := range seq {
					done <- err
				}
				close(done)
			}()
			old := <-w.sent
			if paged {
				// Allow the initial empty page. Block the continuation write.
				w.resume <- struct{}{}
				sendPageBytes(t, m, old, "next")
				m.processResponse(old, &responseMessage{complete: true})
				old = <-w.sent
			}
			cancel()
			synctest.Wait()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("unexpected result %v", err)
				}
			default:
				t.Fatal("canceled caller waited for the writer")
			}
			if _, ok := <-done; ok {
				t.Fatal("multiple results")
			}
			close(w.resume)
			synctest.Wait()
			checkNoPendingRequests(t, source.session)
			rows := source.KeySet(t.Context())
			id := <-w.sent
			sendPageBytes(t, m, old, "discard", "\x151")
			m.processResponse(old, &responseMessage{complete: true})
			sendPageBytes(t, m, id, "", "\x152")
			m.processResponse(id, &responseMessage{complete: true})
			if row := <-rows; row == nil || row.Err != nil || row.Key != 2 {
				t.Fatalf("unexpected next request result: %+v", row)
			}
			if _, ok := <-rows; ok {
				t.Fatal("stale result")
			}
			synctest.Wait()
			checkNoPendingRequests(t, source.session)
		})
	}
}

func TestPageChannelAbandoned(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	for _, terminal := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			source, w := pageTestMap(ready)
			close(w.resume)
			m := source.session.v1StreamManagerCache
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rows := source.KeySet(ctx)
			id := <-w.sent
			sendPageBytes(t, m, id, "discard", "\x151")
			if terminal {
				failure := "rejected after first row"
				m.processResponse(id, &responseMessage{err: &failure})
			} else {
				sendPageBytes(t, m, id, "\x152")
			}
			synctest.Wait()
			if len(rows) != 1 {
				t.Fatal("expected full channel")
			}
			cancel()
			synctest.Wait()
			checkNoPendingRequests(t, source.session)
			if row := <-rows; row == nil || !errors.Is(row.Err, context.Canceled) {
				t.Fatalf("expected cancellation, got %+v", row)
			}
			if _, ok := <-rows; ok || len(w.sent) != 0 {
				t.Fatal("extra row or continuation after cancellation")
			}
		})
	}
}

func TestPageDeadlineAcrossContinuations(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	synctest.Test(t, func(t *testing.T) {
		source, w := pageTestMap(ready)
		close(w.resume)
		m := source.session.v1StreamManagerCache
		rows := source.KeySet(t.Context())
		id := <-w.sent
		time.Sleep(750 * time.Millisecond)
		sendPageBytes(t, m, id, "next", "\x151")
		m.processResponse(id, &responseMessage{complete: true})
		if row := <-rows; row == nil || row.Err != nil || row.Key != 1 {
			t.Fatalf("first page: %+v", row)
		}
		<-w.sent // second page stalls before sending its header
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		checkNoPendingRequests(t, source.session)
		select {
		case row := <-rows:
			if row == nil || !errors.Is(row.Err, context.DeadlineExceeded) {
				t.Fatalf("expected deadline error, got %+v", row)
			}
		default:
			t.Fatal("second page reset the deadline")
		}
		if _, ok := <-rows; ok {
			t.Fatal("multiple deadline errors")
		}
	})
}

// A continuation can already have a request ID when another request
// occupies the shared writer. Check cancellation again after taking the lock.
func TestCanceledQueuedContinuation(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	source, w := pageTestMap(ready)
	close(w.resume)
	m := source.session.v1StreamManagerCache
	req, err := m.newPageOfKeysRequest(source.name, []byte("next"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	m.mutex.Lock()
	started := make(chan struct{})
	result := runListenerOp(func() error {
		close(started)
		return m.streamResponses(ctx, req, pb.NamedCacheRequestType_PageOfKeys, nil)
	})
	<-started
	cancel()
	m.mutex.Unlock()
	if err := receiveListener(t, result); !errors.Is(err, context.Canceled) || len(w.sent) != 0 {
		t.Fatalf("canceled continuation: error %v, sent %d", err, len(w.sent))
	}
	checkNoPendingRequests(t, source.session)
}
