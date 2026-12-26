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
	"maps"
	"net"
	"os"
	"strings"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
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
	if err := pof.Register(&registry, 10002, 2, writeAccount, readAccount); err != nil {
		return err
	}
	session, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(),
		coherence.WithFormat("pof"), coherence.WithPOFRegistry(&registry), coherence.WithRequestTimeout(10*time.Second))
	if err != nil {
		return err
	}
	defer session.Close()
	if version := session.GetProtocolVersion(); version != 1 {
		return fmt.Errorf("expected v1, negotiated v%d", version)
	}
	cache, err := coherence.GetNamedCache[string, account](session, name)
	if err != nil {
		return err
	}
	first, second := account{"Ada", 42, "EUR"}, account{"Ada", 43, "EUR"}
	pair := map[string]account{"a": first, "b": second}
	var got, want *account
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
		values := make(map[string]account)
		for e := range cache.GetAll(ctx, []string{"a", "b"}) {
			if e.Err != nil {
				return e.Err
			}
			if _, ok := values[e.Key]; ok {
				return fmt.Errorf("duplicate result for %q", e.Key)
			}
			values[e.Key] = e.Value
		}
		if !maps.Equal(pair, values) {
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
	if (want == nil) != (got == nil) || (want != nil && *got != *want) {
		return fmt.Errorf("%s returned %+v, want %+v", op, got, want)
	}
	fmt.Printf("returned=%+v\n", got)
	return nil
}
