/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters_test

import (
	"bytes"
	"encoding/json"
	"testing"

	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestByteMembership(t *testing.T) {
	type small byte
	id := e.Identity[byte]()
	for _, tc := range []struct {
		control any
		want    string
	}{
		{f.In(id, nil), "[]"}, {f.In(id, []byte{}), "[]"},
		{f.ContainsAny(id), "[]"}, {f.ContainsAll(id), "[]"},
		{f.In(id, []byte{0, 255}), "[0,255]"},
		{f.ContainsAny(id, 0, 255), "[0,255]"}, {f.ContainsAll(id, 0, 255), "[0,255]"},
		{f.In(e.Identity[small](), []small{0, 255}), "[0,255]"},
		{f.In(e.Identity[[]byte](), [][]byte{{0, 1}, nil}), `["AAE=",null]`},
		{f.Equal(e.Identity[[]byte](), []byte{0, 1}), `"AAE="`},
	} {
		wire, err := json.Marshal(tc.control)
		if err != nil {
			t.Fatal(err)
		}
		var obj struct{ Value json.RawMessage }
		if err = json.Unmarshal(wire, &obj); err != nil || string(obj.Value) != tc.want {
			t.Errorf("%s, want %s", wire, tc.want)
		}
	}
	data := []byte{0, 255}
	pred := f.In(id, data)
	data[1] = 1
	wire, err := json.Marshal(processors.ConditionalPut(f.All(f.Always(), pred), false))
	if err != nil || !bytes.Contains(wire, []byte(`"value":[0,255]`)) {
		t.Fatalf("%s %v", wire, err)
	}
	if _, err = pof.NewCodec(nil).MarshalControl(pred); err == nil {
		t.Fatal("unexpected POF uint8 support")
	}
}
