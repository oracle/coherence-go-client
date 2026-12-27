/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestFatalFraming(t *testing.T) {
	for _, line := range []string{"", "{", "null", "{}", `{"id":3}`, `{"id":""}`, "\xff"} {
		var out bytes.Buffer
		if err := run(&peer{}, strings.NewReader(line+"\n"), &out); err == nil || out.Len() != 0 {
			t.Fatalf("line %q err=%v output=%s", line, err, out.String())
		}
	}
}

func TestCommandErrorsStayCorrelated(t *testing.T) {
	input := `{"id":"1","op":"hello","args":{"contractVersion":1,"protocol":"v9"}}
{"id":"2","op":"get","args":{},"deadlineMs":0}
{"id":"3","op":"hello","args":[]}
{"id":"4","op":"close","args":{}}
`
	var out bytes.Buffer
	if err := run(&peer{}, strings.NewReader(input), &out); err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(&out)
	for i, code := range []string{"UNSUPPORTED", "INVALID_REQUEST", "INVALID_REQUEST", ""} {
		var response struct {
			ID    string
			OK    bool
			Error struct{ Code string }
		}
		if err := dec.Decode(&response); err != nil || response.ID != strconv.Itoa(i+1) || response.Error.Code != code || response.OK != (code == "") {
			t.Fatalf("response %d: %+v, %v", i, response, err)
		}
	}
}

func TestPOFWidthsAndRemainder(t *testing.T) {
	for _, bad := range []any{float64(42), "01", "-0", "+4", "9223372036854775808"} {
		if _, err := long(bad); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
	for _, v := range []any{int64(9007199254740993), int64(-9223372036854775808), false, "🥁", nil} {
		wire, err := encode("pof", v)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decode("pof", wire)
		if err != nil || got != v {
			t.Fatalf("round trip %v: %v (%v)", v, got, err)
		}
	}
	v1, err := registry(1)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := registry(2)
	if err != nil {
		t.Fatal(err)
	}
	a, b := pof.NewSerializer[any](pof.NewCodec(v1)), pof.NewSerializer[any](pof.NewCodec(v2))
	wire, err := b.Serialize(account{owner: "Ada", currency: "EUR", balance: 42})
	if err != nil {
		t.Fatal(err)
	}
	old, err := a.Deserialize(wire)
	if err != nil {
		t.Fatal(err)
	}
	edited := (*old).(account)
	if edited.state.DataVersion() != 2 || edited.currency != "" {
		t.Fatal("v1 interpreted the wrong schema")
	}
	edited.balance++
	wire, err = a.Serialize(edited)
	if err != nil {
		t.Fatal(err)
	}
	current, err := b.Deserialize(wire)
	if err != nil {
		t.Fatal(err)
	}
	got := (*current).(account)
	if got.currency != "EUR" || got.balance != 43 {
		t.Fatal("lost unknown property")
	}
}

func TestEventCursors(t *testing.T) {
	j := newJournal("s", "json")
	for range maxEvents + 1 {
		j.append(object{})
	}
	args := object{"generation": json.Number("1"), "afterSequence": json.Number("0")}
	_, err := j.poll(t.Context(), args)
	var f *fault
	if !errors.As(err, &f) || f.code != "CURSOR_EXPIRED" {
		t.Fatalf("silent eviction: %v", err)
	}
	j.advance()
	args["afterSequence"] = json.Number("1024")
	result, err := j.poll(t.Context(), args)
	if err != nil || result["nextSequence"] != 1025 || len(result["events"].([]object)) != 1 {
		t.Fatalf("old generation: %v, %v", result, err)
	}
	for range retainedGenerations {
		j.advance()
	}
	if _, err = j.poll(t.Context(), args); !errors.As(err, &f) || f.code != "CURSOR_EXPIRED" {
		t.Fatalf("lost generation: %v", err)
	}
}

func TestPollDeadline(t *testing.T) {
	p := &peer{direct: &client{}, sub: &subscription{id: "s", log: newJournal("s", "json")}}
	var out bytes.Buffer
	input := `{"id":"poll","op":"events","args":{"subscriptionId":"s","generation":1,"afterSequence":0,"waitMs":1000},"deadlineMs":20}
{"id":"next","op":"get","args":{}}
`
	err := run(p, strings.NewReader(input), &out)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(out.String(), `"code":"TIMEOUT"`) || strings.Contains(out.String(), "next") {
		t.Fatalf("expected terminal timeout: %v %s", err, out.String())
	}
	select {
	case <-p.inflight:
	case <-time.After(time.Second):
		t.Fatal("poll left running")
	}
}

func TestElapsedDeadlinePreventsDispatch(t *testing.T) {
	p := &peer{}
	result := command(p, "close", object{}, -time.Millisecond)
	if !errors.Is(result.err, context.DeadlineExceeded) || p.inflight != nil || p.closed {
		t.Fatalf("expired operation dispatched: %v", result.err)
	}
}
