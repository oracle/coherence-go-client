/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
)

type scriptedInvoke struct {
	projection []byte
	reject     bool
	rowSent    chan struct{}
	finish     chan struct{}
}

func (p *restartProxy) invokeV1(stream v1.ProxyService_SubChannelServer, id int64, format string, op *v1.NamedCacheRequest) error {
	var plan scriptedInvoke
	select {
	case plan = <-p.invokes:
	default:
		return errors.New("unexpected invocation")
	}
	event := updateFor(format)
	if plan.projection != nil {
		var execute v1.ExecuteRequest
		if err := op.Message.UnmarshalTo(&execute); err != nil {
			return err
		}
		if err := p.checkControl(execute.Agent); err != nil {
			return err
		}
		event.NewValue = plan.projection
	}
	message, err := anypb.New(&v1.BinaryKeyAndValue{Key: event.Key, Value: event.NewValue})
	if err != nil {
		return err
	}
	if err = sendCacheResponse(stream, id, &v1.NamedCacheResponse{CacheId: op.GetCacheId(), Message: message}); err != nil {
		return err
	}
	if plan.rowSent != nil {
		close(plan.rowSent)
		select {
		case <-plan.finish:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
	if plan.reject {
		return stream.Send(&v1.ProxyResponse{Id: id, Response: &v1.ProxyResponse_Error{Error: &v1.ErrorMessage{Message: "invoke rejected"}}})
	}
	return stream.Send(&v1.ProxyResponse{Id: id, Response: &v1.ProxyResponse_Complete{Complete: &v1.Complete{}}})
}

// A single-key invocation is still a streamed v1 operation. An early return
// on the first row cancels the waiter while Complete can still be in flight.
func TestInvokeCompletion(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {
			address, _, proxy := startProxy(t, "127.0.0.1:0", 1, 0)
			s, err := coherence.NewSession(t.Context(), coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithScope(format), coherence.WithFormat(format))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedMap[string, int64](s, "invoke")
			if err != nil {
				t.Fatal(err)
			}
			invoke := func(ctx context.Context) (*int64, error) {
				return coherence.Invoke[string, int64, int64](ctx, m, "a", processors.ExtractWith(extractors.Identity[int64]()))
			}
			proxy.invokes <- scriptedInvoke{reject: true}
			if v, err := invoke(t.Context()); v != nil || err == nil || !strings.Contains(err.Error(), "invoke rejected") {
				t.Fatalf("returned provisional result before terminal error: %v, %v", v, err)
			}

			plan := scriptedInvoke{rowSent: make(chan struct{}), finish: make(chan struct{})}
			proxy.invokes <- plan
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := invoke(ctx); done <- err }()
			select {
			case <-plan.rowSent:
			case <-time.After(3 * time.Second):
				t.Fatal("no row sent")
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("Invoke blocked on late completion")
			}
			close(plan.finish)
			// A late Complete must not strand the receiver or satisfy a new request.
			for range 10 {
				proxy.invokes <- scriptedInvoke{}
				if v, err := invoke(t.Context()); err != nil || v == nil || *v != 43 {
					t.Fatalf("subsequent Invoke: %v %v", v, err)
				}
			}
		})
	}
}
