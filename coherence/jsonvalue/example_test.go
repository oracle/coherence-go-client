/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package jsonvalue_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	j "github.com/oracle/coherence-go-client/v2/coherence/jsonvalue"
)

type profile struct {
	Name      string    `json:"name"`
	Nickname  *string   `json:"nickname,omitempty"`
	Addresses []address `json:"addresses,omitempty"`
	Future    j.State   `json:"-"`
}

func profileFields() []string { return []string{"name", "nickname", "addresses"} }

func (p *profile) UnmarshalJSON(raw []byte) error {
	state, err := j.CaptureObject(raw, profileFields(), j.Limits{})
	if err != nil {
		return err
	}
	type plain profile // No profile methods: nested opted-in types keep theirs.
	var next plain
	if err = json.Unmarshal(raw, &next); err != nil {
		return err
	}
	next.Future = state
	*p = profile(next) // Commit only after both validation and decoding succeed.
	return nil
}

func (p profile) MarshalJSON() ([]byte, error) {
	type plain profile
	known, err := json.Marshal(plain(p))
	if err != nil {
		return nil, err
	}
	return j.MergeForMarshal(known, profileFields(), p.Future, j.Limits{})
}

type address struct {
	City   string  `json:"city"`
	Future j.State `json:"-"`
}

func (a *address) UnmarshalJSON(raw []byte) error {
	state, err := j.CaptureObject(raw, []string{"city"}, j.Limits{})
	if err != nil {
		return err
	}
	type plain address
	var next plain
	if err = json.Unmarshal(raw, &next); err != nil {
		return err
	}
	next.Future = state
	*a = address(next)
	return nil
}

func (a address) MarshalJSON() ([]byte, error) {
	type plain address
	known, err := json.Marshal(plain(a))
	if err != nil {
		return nil, err
	}
	return j.MergeForMarshal(known, []string{"city"}, a.Future, j.Limits{})
}

func ExampleCaptureObject() {
	var old profile
	if err := json.Unmarshal([]byte(`{"@class":"example.Profile","name":"Ada","future":9007199254740993,"nullable":null}`), &old); err != nil {
		panic(err)
	}
	old.Name = "Grace"
	updated, err := json.Marshal(old)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(updated))
	// Output: {"@class":"example.Profile","name":"Grace","future":9007199254740993,"nullable":null}
}

func TestTypedNestedEvolution(t *testing.T) {
	raw := []byte(`{"name":"Ada","addresses":[{"city":"Paris","postal":null},{"city":"Rome","postal":9007199254740993}],"extra":{"nested":null}}`)
	var old profile
	if err := json.Unmarshal(raw, &old); err != nil {
		t.Fatal(err)
	}
	old.Addresses[0], old.Addresses[1] = old.Addresses[1], old.Addresses[0]
	old.Addresses[0].City = "Milan"
	encoded, err := json.Marshal(old)
	want := `{"name":"Ada","addresses":[{"city":"Milan","postal":9007199254740993},{"city":"Paris","postal":null}],"extra":{"nested":null}}`
	if err != nil || string(encoded) != want {
		t.Fatalf("nested: %s %v", encoded, err)
	}
	before := old
	for _, bad := range []string{`{"name":42,"future":1}`, `{"name":"new","addresses":[{"city":7}]}`, `{"name":"new","extra":{"x":1,"x":2}}`} {
		if err := json.Unmarshal([]byte(bad), &old); err == nil || !reflect.DeepEqual(old, before) {
			t.Fatalf("failed decode installed partial state: %+v, %v", old, err)
		}
	}
	// Ordinary typed children still discard their unread fields.
	type plain struct {
		Name      string `json:"name"`
		Addresses []struct {
			City string `json:"city"`
		} `json:"addresses"`
	}
	var baseline plain
	if err = json.Unmarshal(raw, &baseline); err != nil {
		t.Fatal(err)
	}
	baselineBytes, err := json.Marshal(baseline)
	if err != nil || bytes.Contains(baselineBytes, []byte("postal")) || bytes.Contains(baselineBytes, []byte("extra")) {
		t.Fatalf("default behavior changed: %s %v", baselineBytes, err)
	}
}

func TestTypedHooksKeepRawMetadata(t *testing.T) {
	raw := []byte(`{"@class":"example.Profile","name":"Ada","nickname":null,"future":{"@version":7,"character":"\u0061","string":"a","hugeExponent":1e309},"nullable":null}`)
	var value profile
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(value)
	want := `{"@class":"example.Profile","name":"Ada","future":{"@version":7,"character":"\u0061","string":"a","hugeExponent":1e309},"nullable":null}`
	if err != nil || string(encoded) != want {
		t.Fatalf("hook changed raw metadata or resurrected omitempty: %s %v", encoded, err)
	}
}
