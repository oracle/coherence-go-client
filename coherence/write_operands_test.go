/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"

	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

type wireWrite struct {
	p.Processor
	data  string
	calls *int
}

func (w wireWrite) MarshalJSON() ([]byte, error) { *w.calls++; return []byte(w.data), nil }
func TestEncodedWrites(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	const bulk = `{"@class":"processor.ConditionalPutAll","filter":{"@class":"filter.AlwaysFilter"},"entries":{"entries":`
	const versioned = `{"@class":"processor.VersionedPutAll","entries":{"entries":`
	for _, tc := range []struct {
		doc   string
		valid bool
	}{
		{`{"@class":"processor.VersionedPut"}`, false},
		{`{"@class":"util.processor.VersionedPut","value":null}`, false},
		{versioned + `[{"key":1,"value":null}]}}`, false},
		{versioned + `[{"key":1}]}}`, false},
		{versioned + `[{"key":"k","value":{}},{"key":"k","value":{}}]}}`, false},
		{bulk + `[{"key":1,"value":0},{"key":1,"value":1}]}}`, false},
		{bulk + `[{"key":"a","value":null},{"key":"\u0061","value":2}]}}`, false},
		{bulk + `[{"key":1,"key":2,"value":0}]}}`, false},
		{bulk + `[{"key":null,"value":7}]}}`, false},
		{bulk + `[{"key":1}]}}`, false},
		{bulk + `null}}`, false},
		{bulk + `[null]}}`, false},
		{bulk + `[{"key":9007199254740992,"value":null},{"key":9007199254740993,"value":false}]}}`, true},
		{bulk + `[{"key":{"a":1,"b":2},"value":0},{"key":{"b":2,"a":1},"value":""}]}}`, true},
		{versioned + `[]}}`, true},
		{`{"@class":"processor.VersionedPut","value":{"@version":1},"insert":true,"return":true}`, true},
		{`{"@class":"example.Custom","entries":null,"value":null}`, true},
	} {
		count := 0
		child := wireWrite{p.Nop(), tc.doc, &count}
		chain := p.Priority(0, 0, 0, p.Conditional(f.Always(), p.Nop().AndThen(child)))
		if _, err := s.serializeControl(chain); (err == nil) != tc.valid || count != 1 {
			t.Errorf("%s calls=%d err=%v", tc.doc, count, err)
		}
	}
}
