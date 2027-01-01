/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	j "github.com/oracle/coherence-go-client/v2/coherence/jsonvalue"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// This old application knows only two fields, including an explicitly opted-in child.
type jsonEvolutionRecord struct {
	Name        string               `json:"name"`
	Child       *jsonEvolutionRecord `json:"child,omitempty"`
	State       j.State              `json:"-"`
	wrongSchema bool
}

func (v *jsonEvolutionRecord) UnmarshalJSON(raw []byte) error {
	state, err := j.CaptureObject(raw, []string{"name", "child"}, j.Limits{})
	if err != nil {
		return err
	}
	type plain jsonEvolutionRecord
	var next plain
	if err = json.Unmarshal(raw, &next); err != nil {
		return err
	}
	next.State = state
	*v = jsonEvolutionRecord(next)
	return nil
}

func (v jsonEvolutionRecord) MarshalJSON() ([]byte, error) {
	type plain jsonEvolutionRecord
	known, err := json.Marshal(plain(v))
	if err != nil {
		return nil, err
	}
	names := []string{"name", "child"}
	if v.wrongSchema {
		names[0] = "renamed"
	}
	return j.MergeForMarshal(known, names, v.State, j.Limits{})
}

func TestLiveJSONEvolution(t *testing.T) {
	if os.Getenv("GO_JSON_EVOLUTION_TEST") != "1" {
		t.Skip("requires json_evolution.py and its scoped Java model registration")
	}
	for _, store := range []string{"java", "pof"} {
		t.Run(store, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			session, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(),
				c.WithFormat("json"), c.WithReadyTimeout(5*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			checkNegotiated(t, session, "json")
			name := store + "-json-evolution-" + strings.ReplaceAll(uuid.NewString(), "-", "")
			cache, err := c.GetNamedMap[string, jsonEvolutionRecord](session, name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				if err := cache.Destroy(cleanup); err != nil {
					t.Error(err)
				}
			}()
			peer := func(op, key string) {
				t.Helper()
				fmt.Println("PEER json-evolution", name, op, key)
				var gotOp, gotKey, exact string
				if _, err := fmt.Fscanln(os.Stdin, &gotOp, &gotKey, &exact); err != nil || gotOp != op || gotKey != key || exact != "exact" {
					t.Fatalf("Java witness %q %q %q: %v", gotOp, gotKey, exact, err)
				}
			}
			conn, err := grpc.NewClient(os.Getenv("GO_POF_TEST_ADDRESS"), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := conn.Close(); err != nil {
					t.Error(err)
				}
			}()
			observer := v0.NewNamedCacheServiceClient(conn)
			read := func(key string, present bool) []byte {
				t.Helper()
				encoded, err := json.Marshal(key)
				if err != nil {
					t.Fatal(err)
				}
				reply, err := observer.Get(ctx, &v0.GetRequest{Cache: name, Format: "json", Key: append([]byte{21}, encoded...)})
				if err != nil || reply == nil || reply.Present != present {
					t.Fatalf("raw %s: %v, %v", key, reply, err)
				}
				fmt.Printf("JSON-EVOLUTION RAW %s %s present=%v hex=%x\n", store, key, reply.Present, reply.Value)
				if !present {
					return nil
				}
				if len(reply.Value) < 2 || reply.Value[0] != 21 {
					t.Fatalf("missing JSON frame: %x", reply.Value)
				}
				return reply.Value[1:]
			}
			peer("seed", "one")
			before := read("one", true)
			assertEvolutionProjection(t, before)
			original, err := cache.Get(ctx, "one")
			if err != nil || original == nil || original.Name != "before" || original.Child == nil || original.Child.Name != "child-before" {
				t.Fatalf("old typed read: %+v, %v", original, err)
			}
			edited := *original
			child := *original.Child // Copies the child's immutable State independently.
			edited.Name, child.Name, edited.Child = "after", "child-after", &child
			prior, err := cache.Put(ctx, "one", edited)
			if err != nil || prior == nil || prior.Name != "before" || prior.Child == nil || prior.Child.Name != "child-before" {
				t.Fatalf("prior typed value: %+v, %v", prior, err)
			}
			compareEvolutionProjection(t, before, read("one", true))
			peer("check", "one")
			if err = cache.PutAll(ctx, map[string]jsonEvolutionRecord{"two": edited, "three": edited}); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"two", "three"} {
				compareEvolutionProjection(t, before, read(key, true))
				peer("check", key)
			}
			rows := map[string]bool{}
			for row := range cache.GetAll(ctx, []string{"one", "two", "missing"}) {
				if row.Err != nil || rows[row.Key] || (row.Key != "one" && row.Key != "two") || row.Value.Name != "after" || row.Value.Child == nil || row.Value.Child.Name != "child-after" {
					t.Fatalf("bulk typed row: %+v", row)
				}
				rows[row.Key] = true
			}
			if len(rows) != 2 {
				t.Fatalf("bulk membership: %v", rows)
			}
			read("missing", false)
			bad := edited
			bad.wrongSchema = true
			if _, err = cache.Put(ctx, "one", bad); !errors.Is(err, j.ErrSchema) {
				t.Fatalf("schema mismatch: %v", err)
			}
			peer("check", "one")
			if size, err := cache.Size(ctx); err != nil || size != 3 {
				t.Fatalf("same-session reuse: %d %v", size, err)
			}
			if original.Name != "before" || original.Child.Name != "child-before" {
				t.Fatal("copied edit changed the original")
			}
			t.Logf("JSON EVOLUTION v%d %s PASS: 5 raw reads, 5 Java witnesses; single/bulk/nested/schema/reuse; object-null omission witnessed", session.GetProtocolVersion(), store)
		})
	}
}

func evolutionObject(t *testing.T, raw []byte) map[string]json.RawMessage {
	t.Helper()
	var result map[string]json.RawMessage
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func assertEvolutionProjection(t *testing.T, raw []byte) {
	t.Helper()
	root := evolutionObject(t, raw)
	for _, record := range []map[string]json.RawMessage{root, evolutionObject(t, root["child"])} {
		future := evolutionObject(t, record["future"])
		if _, ok := future["nullable"]; ok {
			t.Fatal("expected witnessed Java object-null omission")
		}
		var nested []json.RawMessage
		if err := json.Unmarshal(future["nested"], &nested); err != nil || len(nested) != 4 {
			t.Fatalf("nested projection: %s, %v", future["nested"], err)
		}
		if _, ok := evolutionObject(t, nested[0])["null"]; ok {
			t.Fatal("expected nested object-null omission")
		}
		if !bytes.Equal(nested[3], []byte("null")) {
			t.Fatal("array null was lost")
		}
	}
}

func compareEvolutionProjection(t *testing.T, before, after []byte) {
	t.Helper()
	a, b := evolutionObject(t, before), evolutionObject(t, after)
	childA, childB := evolutionObject(t, a["child"]), evolutionObject(t, b["child"])
	if string(b["name"]) != `"after"` || string(childB["name"]) != `"child-after"` {
		t.Fatalf("edited names: %s", after)
	}
	// Raw unknown fields preserve metadata, exact numeric tokens and Character escapes.
	delete(a, "name")
	delete(b, "name")
	delete(childA, "name")
	delete(childB, "name")
	delete(a, "child")
	delete(b, "child")
	if !reflect.DeepEqual(a, b) || !reflect.DeepEqual(childA, childB) {
		t.Fatalf("received future fields changed:\nbefore %s\nafter  %s", before, after)
	}
	assertEvolutionProjection(t, after)
}
