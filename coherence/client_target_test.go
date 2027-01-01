/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
)

func TestSessionTarget(t *testing.T) {
	fallback := resolver.GetDefaultScheme() + ":///"
	for _, tc := range []struct{ target, want string }{
		{"localhost:1408", fallback + "localhost:1408"},
		{"127.0.0.1:1408", fallback + "127.0.0.1:1408"},
		{"[::1]:1408", fallback + "[::1]:1408"},
		{"[fe80::1%25en0]:1408", fallback + "[fe80::1%25en0]:1408"},
		{"missing440:///host:1408", fallback + "missing440:///host:1408"},
		{"dns:///localhost:1408", "dns:///localhost:1408"},
		{"dns://127.0.0.1:53/example.invalid:1408", "dns://127.0.0.1:53/example.invalid:1408"},
		{"dns:///%5B::1%5D:1408", "dns:///%5B::1%5D:1408"},
		{"passthrough:///localhost:1408", "passthrough:///localhost:1408"},
		{"passthrough://authority/host:1408?query=value", "passthrough://authority/host:1408?query=value"},
		{"coherence:///localhost:7574/cluster2", "coherence:///localhost:7574/cluster2"},
		{"coherence:localhost:7574", "coherence:localhost:7574"},
		{"dns:///%zz", fallback + "dns:///%zz"},
	} {
		t.Run(tc.target, func(t *testing.T) {
			if got := sessionTarget(tc.target); got != tc.want {
				t.Fatalf("target %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSessionTargetCanonicalURI(t *testing.T) {
	// No connection or resolver Build is started by NewClient. These checks
	// exercise grpc-go's URI parser rather than decoding/escaping twice.
	for _, tc := range []struct{ target, canonical string }{
		{"localhost:1408", "passthrough:///localhost:1408"},
		{"[::1]:1408", "passthrough:///[::1]:1408"},
		{"dns:///%5B::1%5D:1408", "dns:///[::1]:1408"},
		{"passthrough://authority/host:1408?query=value", "passthrough://authority/host:1408"},
		{"coherence:///localhost:7574/cluster2", "coherence:///localhost:7574/cluster2"},
	} {
		t.Run(tc.target, func(t *testing.T) {
			conn, err := grpc.NewClient(sessionTarget(tc.target), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithResolvers(&nsLookupResolverBuilder{}))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			if got := conn.CanonicalTarget(); got != tc.canonical {
				t.Fatalf("canonical target %q, want %q", got, tc.canonical)
			}
		})
	}
	if conn, err := grpc.NewClient(sessionTarget("dns:///%zz"), grpc.WithTransportCredentials(insecure.NewCredentials())); err == nil {
		_ = conn.Close()
		t.Fatal("malformed escape accepted")
	}
}
