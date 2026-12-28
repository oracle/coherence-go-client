/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// An application extractor can wrap a supported type and override serialization.
type customPath struct {
	*extractors.PofExtractor[string]
}

func TestViewExtractorShapes(t *testing.T) {
	for _, invalid := range []extractors.ValueExtractor[any, string]{
		nil, extractors.Extract[string](" "), extractors.Extract[string]("name()"),
		extractors.Key(extractors.Extract[string]("address.getCity()")),
		extractors.Pof[string](), extractors.Pof[string](-1),
		customPath{extractors.Pof[string](0)}, extractors.Chain[string](extractors.Pof[string](0)),
	} {
		if filters.IsViewPredicate(filters.Not(filters.Any(filters.Never(), filters.Like(invalid, "%", false)))) {
			t.Errorf("accepted invalid nested extractor %T", invalid)
		}
	}
	if filters.IsViewPredicate(filters.IsNil(extractors.Pof[uint](0))) {
		t.Error("unsupported path type")
	}
}

func TestViewFrozenPredicate(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {
			s := &Session{sessOpts: &SessionOptions{Format: format}, genericSerializer: NewSerializer[any](format), pofCodec: pof.NewCodec(nil)}
			tags := []string{"blue", "green"}
			children := []filters.Filter{
				filters.ContainsAll(extractors.Extract[string]("owner.tags"), tags...),
				filters.Like(extractors.Key(extractors.Extract[string]("tenant.name")), "A%", true),
				filters.Not(filters.Regex(extractors.Identity[string](), "Z.*")),
			}
			if format == "pof" {
				children = append(children, filters.Equal(extractors.Key(extractors.Pof[int64](1)), int64(1<<53+1)))
			}
			predicate := filters.All(children...)
			if !filters.IsViewPredicate(predicate) {
				t.Fatal("rejected valid view")
			}
			encode := func(f filters.Filter) []byte {
				t.Helper()
				frame, err := s.serializeControl(f)
				if err != nil {
					t.Fatal(err)
				}
				return frame
			}
			scan := encode(predicate)
			remove := encode(filters.NewEventFilter(0x14, predicate))
			upsert := encode(filters.NewEventFilter(0x29, predicate))
			repair := encode(filters.InKeySet(predicate, "a", "b"))
			frozen, err := s.freezePredicate(predicate)
			if err != nil {
				t.Fatal(err)
			}
			tags[0] = "red"
			children[1] = filters.Never()
			if !bytes.Equal(scan, frozen.frame) || !bytes.Equal(remove, encode(filters.NewEventFilter(0x14, frozen))) ||
				!bytes.Equal(upsert, encode(filters.NewEventFilter(0x29, frozen))) ||
				!bytes.Equal(repair, encode(filters.InKeySet(frozen, "a", "b"))) {
				t.Fatal("caller mutation changed the predicate used in a scan, subscription or repair")
			}
		})
	}
}

func TestMixedJSONRepair(t *testing.T) {
	s := &Session{sessOpts: &SessionOptions{Format: "json"}, genericSerializer: NewSerializer[any]("json")}
	bc := &baseClient[any, any]{session: s, format: "json", keySerializer: s.genericSerializer}
	predicate, err := s.freezePredicate(filters.Present())
	if err != nil {
		t.Fatal(err)
	}
	// A float64 key can be reproduced in Go but cannot be safely embedded
	// in a JSON key-set filter. It changes the plan for the entire batch.
	plan, err := bc.reconciliationKeys(t.Context(), []any{true, "<a>", float64(1.5)})
	if err != nil {
		t.Fatal(err)
	}
	calls, matched := 0, 0
	terminal := errors.New("failed after row")
	err = bc.readRepairs(t.Context(), predicate, plan, func(_ context.Context, frame []byte, emit func([]byte, []byte) error) error {
		calls++
		if !bytes.Equal(frame, predicate.frame) {
			t.Fatalf("unexpected restriction %q", frame)
		}
		for _, key := range []string{`"other"`, `"<a>"`, `1.5`, `true`} {
			if err := emit([]byte("\x15"+key), []byte("\x15null")); err != nil {
				return err
			}
		}
		return terminal
	}, func(string, []byte) error { matched++; return nil })
	if !errors.Is(err, terminal) || calls != 1 || matched != 3 {
		t.Fatalf("queries %d, matches %d, err %v", calls, matched, err)
	}
}
