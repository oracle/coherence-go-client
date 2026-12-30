/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestInvokeKeyIdentity(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {
			s, calls := scriptedSession(t, "v1", false, nil, WithFormat(format))
			invalid := ErrInvalidJSONKey
			if format == "pof" {
				s.pofCodec = pof.NewCodec(nil)
				invalid = pof.ErrUnsupported
			}
			m, err := GetNamedMap[string, string](s, "invoke")
			if err != nil {
				t.Fatal(err)
			}
			bc := m.getBaseClient()
			key, err := bc.keySerializer.Serialize("a")
			if err != nil {
				t.Fatal(err)
			}
			other, err := bc.keySerializer.Serialize("b")
			if err != nil {
				t.Fatal(err)
			}
			val, err := bc.valueSerializer.Serialize("value")
			if err != nil {
				t.Fatal(err)
			}
			proc := processors.ExtractWith(extractors.Identity[string]())
			for _, mode := range []string{"wrong", "missing", "duplicate", "rejected", "omitted", "null", "matched"} {
				var got *string
				done := runListenerOp(func() error {
					var e error
					got, e = Invoke[string, string, string](t.Context(), m, "a", proc)
					return e
				})
				call := receiveListener(t, calls)
				k, v := key, val
				switch mode {
				case "wrong":
					k, v = other, []byte{0xff}
				case "missing":
					k = nil
				case "null":
					v = nil
				case "matched":
					if format == "json" {
						k = []byte("\x15\"\\u0061\"")
					}
				}
				if mode != "omitted" {
					if err := call.row(k, v); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "duplicate" {
					if err := call.row(k, v); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "rejected" {
					call.send(t, "reject")
				} else {
					call.send(t, "ack")
				}
				err := receiveListener(t, done)
				switch mode {
				case "matched":
					if err != nil || got == nil || *got != "value" {
						t.Fatal(got, err)
					}
					continue
				case "wrong", "missing":
					if !errors.Is(err, invalid) {
						t.Fatal(mode, err)
					}
				case "duplicate", "rejected":
					if err == nil || !strings.Contains(err.Error(), map[string]string{"duplicate": "multiple results", "rejected": "rejected"}[mode]) {
						t.Fatal(mode, err)
					}
				default:
					if err != nil {
						t.Fatal(mode, err)
					}
				}
				if got != nil {
					t.Fatalf("%s returned %q", mode, *got)
				}
			}
			checkNoPendingRequests(t, s)
		})
	}
}

func TestInvokeKeyWidths(t *testing.T) {
	codec := pof.NewKeySerializer[any](pof.NewCodec(nil))
	a, err := codec.Serialize(int32(1))
	if err != nil {
		t.Fatal(err)
	}
	b, err := codec.Serialize(int64(1))
	if err != nil {
		t.Fatal(err)
	}
	if err = validateInvokeKey("pof", a, b); !errors.Is(err, pof.ErrUnsupported) {
		t.Fatal(err)
	}
	for _, got := range []string{"9007199254740993", "9007199254740992.0", "9007199254740992 true"} {
		if err := validateInvokeKey("json", []byte("\x159007199254740992"), []byte("\x15"+got)); !errors.Is(err, ErrInvalidJSONKey) {
			t.Fatal(got, err)
		}
	}
}
