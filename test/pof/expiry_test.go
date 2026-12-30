/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLivePOFExpiry(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the isolated Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	s := accountSession(t, ctx, address, 2)
	checkUnsupportedMessaging(t, ctx, s)
	for _, store := range []string{"java", "pof"} {
		t.Run(store, func(t *testing.T) {
			t.Parallel()
			const ttl = 2 * time.Second
			cache, err := coherence.GetNamedCache[string, account](s, store+"-ttl-"+uuid.NewString(), coherence.WithExpiry(ttl))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := cache.Destroy(ctx); err != nil {
					t.Error(err)
				}
			}()
			currency := "EUR"
			a := account{Owner: "Ada", Balance: 42, Currency: &currency}
			if _, err = cache.Put(ctx, "default", a); err != nil {
				t.Fatal(err)
			}
			if _, err = cache.PutWithExpiry(ctx, "single", a, ttl); err != nil {
				t.Fatal(err)
			}
			if _, err = cache.PutWithExpiry(ctx, "keep", a, time.Minute); err != nil {
				t.Fatal(err)
			}

			batch := map[string]account{"b": a, "c": a}
			if s.GetProtocolVersion() > 0 {
				if err := cache.PutAllWithExpiry(ctx, batch, ttl); !errors.Is(err, coherence.ErrBulkExpiryUnsupported) {
					t.Fatalf("expected bulk expiry rejection, got %v", err)
				}
				if size, err := cache.Size(ctx); err != nil || size != 3 {
					t.Fatalf("rejected batch changed size: %d, %v", size, err)
				}
			}
			if err := cache.PutAllWithExpiry(ctx, batch, 0); err != nil {
				t.Fatal(err)
			}
			keys := []string{"default", "single"}
			for _, key := range keys {
				if v, err := cache.Get(ctx, key); err != nil || !validAccount(v, 42) {
					t.Fatalf("initial %s: %v, %v", key, v, err)
				}
			}
			// Wait for actual backing-store expiry, not a fixed sleep.
			watch, stop := context.WithTimeout(ctx, 12*time.Second)
			defer stop()
			for _, key := range keys {
				for {
					present, err := cache.ContainsKey(watch, key)
					if err != nil {
						t.Fatalf("expiry %s: %v", key, err)
					}
					if !present {
						break
					}
					select {
					case <-watch.Done():
						t.Fatalf("%s did not expire: %v", key, watch.Err())
					case <-time.After(100 * time.Millisecond):
					}
				}
			}
			for _, key := range []string{"keep", "b", "c"} {
				if v, err := cache.Get(ctx, key); err != nil || !validAccount(v, 42) {
					t.Fatalf("expected unexpired value for %s: %v, %v", key, v, err)
				}
			}
		})
	}
}

// Inspect the actual backing-store bytes independently of the gRPC return
// path. Use one clock window for all six configurations.
func TestLiveCacheExpiry(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" || os.Getenv("GO_POF_TEST_PEER") != "1" {
		t.Skip("needs Java storage observer")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	t.Cleanup(cancel)
	runExpiryCases(t, ctx, address, "")
	if member := os.Getenv("GO_POF_VERIFIED_EXPIRY"); member != "" {
		runExpiryCases(t, ctx, address, member)
	}
}

func runExpiryCases(t *testing.T, ctx context.Context, address, member string) {
	t.Helper()
	open := func(format string) *coherence.Session {
		opts := []func(*coherence.SessionOptions){coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format)}
		if format == "pof" {
			opts = append(opts, coherence.WithPOFRegistry(accountRegistry(t, 2)))
		}
		if member != "" {
			opts = append(opts, coherence.WithVerifiedV1Expiry(coherence.VerifiedV1Expiry{
				ProxyMemberUUID: member, Bulk: true, Conditional: true,
			}))
		}
		s, err := coherence.NewSession(ctx, opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		checkNegotiated(t, s, format)
		info, err := s.GetCacheServiceInfo()
		want := s.GetProtocolVersion() == 0 || member != ""
		if err != nil || info.ProtocolVersion != s.GetProtocolVersion() || info.BulkExpiry != want || info.ConditionalExpiry != want ||
			(member != "" && (info.ProtocolVersion != 1 || info.ProxyMemberUUID != member)) {
			t.Fatalf("unexpected cache service: %+v, %v", info, err)
		}
		return s
	}
	json, typed := open("json"), open("pof")
	enabled := member != "" || json.GetProtocolVersion() == 0
	currency := "EUR"
	var late []func()
	for _, store := range []string{"pof", "java"} {
		late = append(late, checkExpiry[any](t, ctx, json, enabled, store, "json", 42, 43, nil))
		late = append(late, checkExpiry[any](t, ctx, typed, enabled, store, "typed",
			account{Owner: "Ada", Balance: 42, Currency: &currency}, account{Owner: "Ada", Balance: 43, Currency: &currency}, nil))
		frame, err := pof.NewSerializer[account](pof.NewCodec(accountRegistry(t, 2))).Serialize(account{Owner: "Ada", Balance: 43, Currency: &currency})
		if err != nil {
			t.Fatal(err)
		}
		other, err := pof.NewRawValue(frame)
		if err != nil {
			t.Fatal(err)
		}
		late = append(late, checkExpiry(t, ctx, typed, enabled, store, "encoded", rawFixture(t, "account-v2"), other, rawFixture(t, "null")))
	}
	for _, verify := range late {
		verify()
	}
}

func checkExpiry[V any](t *testing.T, ctx context.Context, s *coherence.Session, enabled bool, store, mode string, a, b, null V) func() {
	t.Helper()
	name := store + "-ttl-" + uuid.NewString()
	cache, err := coherence.GetNamedCache[string, V](s, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := cache.Destroy(cleanup); err != nil {
			t.Error(err)
		}
	})
	label := fmt.Sprintf("v%d/%s/%s enabled=%t", s.GetProtocolVersion(), mode, store, enabled)
	fmt.Println("PEER expiry", name)
	var empty, scalar42, scalar43, account42, account43 string
	if _, err := fmt.Fscanln(os.Stdin, &empty, &scalar42, &scalar43, &account42, &account43); err != nil {
		t.Fatal(err)
	}
	one, two := account42, account43
	if mode == "json" {
		one, two = scalar42, scalar43
	}
	read := func(key, expected string) {
		t.Helper()
		fmt.Println("PEER observe", name, key)
		var actual string
		if _, err := fmt.Fscanln(os.Stdin, &actual); err != nil {
			t.Fatal(err)
		}
		if !strings.EqualFold(actual, expected) {
			t.Fatalf("%s %s stored %s, want %s", label, key, actual, expected)
		}
		exists, err := cache.ContainsKey(ctx, key)
		if err != nil || exists != (expected != "-") {
			t.Fatalf("%s %s present %v, %v", label, key, exists, err)
		}
	}
	lifetime := func(key string) int64 {
		t.Helper()
		fmt.Println("PEER lifetime", name, key)
		var expiry int64
		if _, err := fmt.Fscanln(os.Stdin, &expiry); err != nil {
			t.Fatal(err)
		}
		return expiry
	}
	const ttl = 3 * time.Second
	if _, err := cache.Put(ctx, "overwrite", b); err != nil {
		t.Fatal(err)
	}
	read("overwrite", two)
	if _, err := cache.PutWithExpiry(ctx, "existing", b, ttl); err != nil {
		t.Fatal(err)
	}
	if err := cache.PutAllWithExpiry(ctx, map[string]V{"default": a}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.PutIfAbsentWithExpiry(ctx, "conditional-default", b, 0); err != nil {
		t.Fatal(err)
	}
	keep := map[string]string{"default": one, "conditional-default": two}
	expire := map[string]string{"existing": two}
	batch := map[string]V{"overwrite": a, "new": b, "null": null}
	if enabled {
		before := lifetime("existing")
		if before <= 0 {
			t.Fatalf("%s missing original expiry %d", label, before)
		}
		if err := cache.PutAllWithExpiry(ctx, batch, ttl); err != nil {
			t.Fatal(err)
		}
		if _, err := cache.PutIfAbsentWithExpiry(ctx, "conditional", a, ttl); err != nil {
			t.Fatal(err)
		}
		// A failed insert with a different TTL must preserve both value and lifetime.
		previous, err := cache.PutIfAbsentWithExpiry(ctx, "existing", a, coherence.ExpiryNever)
		if err != nil || previous == nil {
			t.Fatalf("%s previous %v, %v", label, previous, err)
		}
		if after := lifetime("existing"); before != after {
			t.Fatalf("%s existing expiry changed from %d to %d", label, before, after)
		}
		switch v := any(*previous).(type) {
		case account:
			if !validAccount(&v, 43) {
				t.Fatal(v)
			}
		case pof.RawValue:
			if !bytes.Equal(v.Bytes(), any(b).(pof.RawValue).Bytes()) {
				t.Fatal(v)
			}
		default:
			if mode != "json" || fmt.Sprint(v) != "43" {
				t.Fatalf("%s unexpected previous %v", label, v)
			}
		}
		if err := cache.PutAllWithExpiry(ctx, map[string]V{"never": a}, coherence.ExpiryNever); err != nil {
			t.Fatal(err)
		}
		if _, err := cache.PutIfAbsentWithExpiry(ctx, "conditional-never", b, coherence.ExpiryNever); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"never", "conditional-never"} {
			if expiry := lifetime(key); expiry != 0 {
				t.Fatalf("%s %s expiry %d", label, key, expiry)
			}
		}
		if s.GetProtocolVersion() == 1 {
			if _, err := cache.Put(ctx, "mapped-null", null); err != nil {
				t.Fatal(err)
			}
			read("mapped-null", empty)
			if _, err := cache.PutIfAbsentWithExpiry(ctx, "mapped-null", a, ttl); err != nil {
				t.Fatal(err)
			}
			expire["mapped-null"] = one
		}
		keep["never"], keep["conditional-never"] = one, two
		expire["overwrite"], expire["new"], expire["null"], expire["conditional"] = one, two, empty, one
	} else {
		for _, duration := range []time.Duration{ttl, coherence.ExpiryNever} {
			if err := cache.PutAllWithExpiry(ctx, batch, duration); !errors.Is(err, coherence.ErrBulkExpiryUnsupported) {
				t.Fatal(err)
			}
			if _, err := cache.PutIfAbsentWithExpiry(ctx, "conditional", a, duration); !errors.Is(err, coherence.ErrConditionalExpiryUnsupported) {
				t.Fatal(err)
			}
		}
		keep["overwrite"], keep["new"], keep["null"], keep["conditional"] = two, "-", "-", "-"
	}
	for key, value := range keep {
		read(key, value)
	}
	for key, value := range expire {
		read(key, value)
	}
	return func() {
		for key := range expire {
			for {
				present, err := cache.ContainsKey(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				if !present {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("%s %s never expired", label, key)
				case <-time.After(100 * time.Millisecond):
				}
			}
			read(key, "-")
		}
		for key, value := range keep {
			read(key, value)
		}
		t.Logf("verified cache expiry %s", label)
	}
}
