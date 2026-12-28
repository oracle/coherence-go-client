/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// QueryFixtures.java at coherence-py-client@42dd7883e53234c5b60bf84bddb325009a31e0de.
//
//go:embed testdata/query.hex
var queryFrames []byte

func (p *restartProxy) checkControl(got []byte) error {
	select {
	case want := <-p.controls:
		if !bytes.Equal(got, want) {
			return fmt.Errorf("control %x, want %x", got, want)
		}
		return nil
	default:
		return fmt.Errorf("unexpected control %x", got)
	}
}

func (p *restartProxy) KeySet(req *v0.KeySetRequest, stream v0.NamedCacheService_KeySetServer) error {
	if len(p.controls) != 0 {
		return p.checkControl(req.Filter)
	}
	return p.nextQuery(stream.Context(), req.Filter, func(k, _ []byte) error { return stream.Send(wrapperspb.Bytes(k)) })
}

func (p *restartProxy) RemoveIndex(_ context.Context, req *v0.RemoveIndexRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, p.checkControl(req.Extractor)
}

func (p *restartProxy) Invoke(_ context.Context, req *v0.InvokeRequest) (*wrapperspb.BytesValue, error) {
	if err := p.checkControl(req.Processor); err != nil {
		return nil, err
	}
	select {
	case plan := <-p.invokes:
		return wrapperspb.Bytes(plan.projection), nil
	default:
		return nil, errors.New("unexpected invocation")
	}
}

// Check the actual fields on the wire, including the collection returned by Java.
func TestJavaQueryControls(t *testing.T) {
	if digest := fmt.Sprintf("%x", sha256.Sum256(queryFrames)); digest != "ec1006fe5dc1425f7457ea040085799e07d99cdbef852485fd765926b442f746" {
		t.Fatalf("query fixture digest: %s", digest)
	}
	frames := map[string][]byte{}
	for _, line := range strings.Split(strings.TrimSpace(string(queryFrames)), "\n") {
		name, data, _ := strings.Cut(line, " ")
		frame, err := hex.DecodeString(data)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = pof.NewRawValue(frame); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		frames[name] = frame
	}
	id := extractors.Identity[any]()
	str := extractors.Identity[string]()
	multi := extractors.Multi("owner,balance")
	queries := map[string]filters.Filter{
		"contains":     filters.Contains[any](id, int64(1)),
		"containsNull": filters.Contains[any](id, nil),
		"containsAll":  filters.ContainsAll[any](id, int32(0), int64(1)),
		"containsAny":  filters.ContainsAny[any](id, int32(0), int64(1)),
		"emptyAll":     filters.ContainsAll(id),
		"emptyAny":     filters.ContainsAny(id),
		"likeDefault":  filters.Like(str, "A%", false),
		"likeZero":     filters.LikeWithEscape(str, "A%", '0', false),
		"likeCase":     filters.Like(str, "a%", true),
		"likeEscape":   filters.LikeWithEscape(str, "a!_%", '!', true),
		"likeUnicode":  filters.LikeWithEscape(str, "a£_%", '£', false),
		"likeMax":      filters.LikeWithEscape(str, "a%", 0xffff, false),
		"likeSmall":    filters.LikeWithEscape(str, "a%", 1, false),
		"regex":        filters.Regex(str, "A.*"),
		"nested":       filters.Contains[any](multi, int64(42)).And(filters.Regex(extractors.Extract[string]("owner"), "A.*")),
	}
	if len(queries)+3 != len(frames) {
		t.Fatal("incomplete query coverage")
	}
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprint("v", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			addr, _, p := startProxy(t, "127.0.0.1:0", protocol, 0)
			s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithScope("pof"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedMap[string, int64](s, "query")
			if err != nil {
				t.Fatal(err)
			}
			checkUnsupportedStreams(t, ctx, m)
			for name, predicate := range queries {
				p.controls <- frames[name]
				for row := range m.KeySetFilter(ctx, predicate) {
					t.Fatalf("%s: unexpected response: %+v", name, row)
				}
				if len(p.controls) != 0 {
					t.Fatalf("%s: missing key query", name)
				}
			}
			p.controls <- frames["multi"]
			if err = coherence.RemoveIndex(ctx, m, multi); err != nil {
				t.Fatal(err)
			}
			if len(p.controls) != 0 {
				t.Fatal("missing remove index request")
			}
			p.controls <- frames["extractMulti"]
			p.invokes <- scriptedInvoke{projection: frames["projection"]}
			got, err := coherence.Invoke[string, int64, []any](ctx, m, "a", processors.ExtractWith(multi))
			if err != nil || got == nil || !slices.Equal(*got, []any{"Ada", int32(3)}) {
				t.Fatalf("projection: %v %v", got, err)
			}
		})
	}
}

func TestLikeEscape(t *testing.T) {
	str := extractors.Identity[string]()
	codec := pof.NewCodec(nil)
	for _, r := range []rune{-1, 0xd800, 0xdfff, '🥁'} {
		f := filters.LikeWithEscape(str, "%", r, false)
		if _, err := codec.MarshalControl(f); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("escape %U: %v", r, err)
		}
		if _, err := json.Marshal(f); err == nil {
			t.Fatalf("invalid JSON escape %U", r)
		}
	}
	for _, r := range []rune{0, 1, 22, 23, '!', '£', '中', 0xfffd, 0xffff} {
		f := filters.LikeWithEscape(str, "%", r, false)
		data, err := codec.MarshalControl(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = pof.NewRawValue(data); err != nil {
			t.Fatalf("escape %U: %v", r, err)
		}
		encoded, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		var decoded struct{ EscapeChar string }
		if err = json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatal(err)
		}
		if r == 0 {
			if strings.Contains(string(encoded), "escapeChar") {
				t.Fatal(string(encoded))
			}
		} else if decoded.EscapeChar != string(r) {
			t.Fatal(string(encoded))
		}
	}
}
