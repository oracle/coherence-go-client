/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
	"github.com/oracle/coherence-go-client/v2/internal/jsonresult"
)

func checkReductionJSON[R any](t *testing.T, a Aggregator[R], payload string, want error) {
	t.Helper()
	var decoded R
	data := []byte(payload)
	if err := jsonresult.Decode(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := ValidateJSONResult(a, data, decoded); !errors.Is(err, want) {
		t.Fatalf("%s: got %v, want %v", payload, err, want)
	}
}

func TestReducerIdentities(t *testing.T) {
	type limited struct {
		ID int `json:"id"`
	}
	type accountKey struct {
		ID     int    `json:"id"`
		Tenant string `json:"tenant"`
	}
	invalid := jsonkey.ErrInvalid
	id := extractors.Identity[int32]()
	const tenant = `{"entries":[{"key":{"id":1,"tenant":"east"},"value":1}]}`
	const big = `{"entries":[{"key":{"@class":"math.BigInt","value":"1"},"value":1}]}`
	const duplicate = `{"entries":[{"key":"A","value":1},{"key":"\u0041","value":2}]}`
	const wide = `{"entries":[{"key":9007199254740992,"value":1},{"key":9007199254740993,"value":2}]}`
	checkReductionJSON(t, Reduce[limited](id), tenant, invalid)
	checkReductionJSON(t, Reduce[accountKey](id), tenant, nil)
	checkReductionJSON(t, Priority(0, 0, 0, Reduce[string](id)), big, invalid)
	checkReductionJSON(t, Reduce[string](id), duplicate, invalid)
	checkReductionJSON(t, Reduce[string](id), `{"entries":[{"key":"\u0041","value":1}]}`, nil)
	checkReductionJSON(t, Reduce[any](id), wide, nil)
	checkReductionJSON(t, Reduce[float64](id), wide, invalid)
	checkReductionJSON(t, Reduce[any](id), `{"entries":[{"value":1}]}`, invalid)
	checkReductionJSON(t, Reducer[string](extractors.MultiOf(id, id)), `{"entries":[{"key":{"@class":"math.BigInt","value":"1"},"value":[1,2]}]}`, invalid)
	// A group label, unlike a cache key, may be null.
	child := Reduce[string](id)
	checkReductionJSON(t, GroupBy(extractors.Identity[any](), child), `{"entries":[{"value":`+duplicate+`}]}`, invalid)
	checkReductionJSON(t, GroupBy(extractors.Identity[any](), child), `{"entries":[{"value":{"entries":[{"key":"a","value":1}]}}]}`, nil)
	checkReductionJSON(t, GroupByMulti(child, id, id), `{"entries":[{"key":[1,2],"value":`+duplicate+`}]}`, invalid)
	checkReductionJSON(t, Composite(Count(), child), `[2,`+duplicate+`]`, invalid)
	checkReductionJSON(t, Composite(Count(), Reduce[json.Number](id)), `[2,`+wide+`]`, nil)
	checkReductionJSON(t, Composite(Count(), child), `[1,{"entries":[{"key":"ok","value":1}]}]`, nil)
	checkReductionJSON(t, Composite(Count(), child), `[1]`, invalid)
}
