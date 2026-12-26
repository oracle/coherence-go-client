/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Command driver runs one step of the Java conversion-counter scenario.
// Each invocation uses a new session and leaves the cache intact for the next step.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
	"google.golang.org/grpc/encoding"
)

type account struct {
	Owner    string
	Balance  int64
	Currency string
}

func writeAccount(w *pof.Writer, v account) {
	w.Write(0, v.Owner)
	w.Write(1, v.Balance)
	w.Write(2, v.Currency)
}

func readAccount(r *pof.Reader) account {
	return account{pof.Read[string](r, 0), pof.Read[int64](r, 1), pof.Read[string](r, 2)}
}

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: driver HOST PORT CACHE put|overwrite|get|putall|getall")
		os.Exit(2)
	}
	// Only this standalone diagnostic process observes gRPC frames.
	encoding.RegisterCodecV2(wireTrace{encoding.GetCodecV2("proto")})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	err := run(ctx, net.JoinHostPort(os.Args[1], os.Args[2]), os.Args[3], os.Args[4])
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("PASS", os.Args[3], os.Args[4])
}

func run(ctx context.Context, addr, name, op string) error {
	if !strings.HasPrefix(name, "pof-") && !strings.HasPrefix(name, "java-") {
		return fmt.Errorf("expected pof- or java- fixture cache, got %q", name)
	}
	var registry pof.Registry
	raw := os.Getenv("GO_POF_RAW") == "1"
	if !raw {
		if err := pof.Register(&registry, 10002, 2, writeAccount, readAccount); err != nil {
			return err
		}
	}
	session, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(),
		coherence.WithFormat("pof"), coherence.WithPOFRegistry(&registry), coherence.WithRequestTimeout(10*time.Second))
	if err != nil {
		return err
	}
	defer session.Close()
	want := os.Getenv("GO_POF_TEST_PROTOCOL")
	if want == "" {
		want = "1"
	}
	if version := session.GetProtocolVersion(); fmt.Sprint(version) != want {
		return fmt.Errorf("expected v%s, negotiated v%d", want, version)
	}
	fmt.Printf("negotiated=v%s format=pof raw=%t\n", want, raw)
	if raw {
		first, err := rawFixture("account-v2")
		if err != nil {
			return err
		}
		second, err := rawFixture("account-v2-after-v1-edit")
		if err != nil {
			return err
		}
		return exercise(ctx, session, name, op, first, second)
	}
	return exercise(ctx, session, name, op, account{"Ada", 42, "EUR"}, account{"Ada", 43, "EUR"})
}

func rawFixture(id string) (pof.RawValue, error) {
	frame, err := pofvectors.Frame(id)
	if err != nil {
		return pof.RawValue{}, err
	}
	return pof.NewRawValue(frame)
}

func exercise[V any](ctx context.Context, session *coherence.Session, name, op string, first, second V) error {
	cache, err := coherence.GetNamedCache[string, V](session, name)
	if err != nil {
		return err
	}
	pair := map[string]V{"a": first, "b": second}
	var got, want *V
	switch op {
	case "put":
		got, err = cache.Put(ctx, "a", first)
	case "overwrite":
		want = &first
		got, err = cache.Put(ctx, "a", second)
	case "get":
		want = &second
		got, err = cache.Get(ctx, "a")
	case "putall":
		return cache.PutAll(ctx, pair)
	case "getall":
		values := make(map[string]V)
		for e := range cache.GetAll(ctx, []string{"a", "b"}) {
			if e.Err != nil {
				return e.Err
			}
			if _, ok := values[e.Key]; ok {
				return fmt.Errorf("duplicate result for %q", e.Key)
			}
			values[e.Key] = e.Value
		}
		if !reflect.DeepEqual(pair, values) {
			return fmt.Errorf("got %+v, want %+v", values, pair)
		}
		fmt.Printf("returned=%+v\n", values)
		return nil
	default:
		return fmt.Errorf("unknown operation %q", op)
	}
	if err != nil {
		return err
	}
	// Unlike Get, Put has no presence bit. The v1 converting proxy can
	// serialize a missing previous value as an explicit POF null.
	if op == "put" && session.GetProtocolVersion() == 1 && strings.HasPrefix(name, "java-") {
		if raw, ok := any(got).(*pof.RawValue); ok && raw != nil {
			null, err := rawFixture("null")
			if err != nil {
				return err
			}
			if reflect.DeepEqual(*raw, null) {
				return nil
			}
		}
	}
	if !reflect.DeepEqual(want, got) {
		return fmt.Errorf("%s returned %+v, want %+v", op, got, want)
	}
	fmt.Printf("returned=%+v\n", got)
	return nil
}
