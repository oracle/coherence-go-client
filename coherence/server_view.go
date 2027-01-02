/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// NewExtractedQueryCache maintains a read-only view using a server-side
// property extractor for the initial image, changes and repairs. The source
// predicate applies before extraction. An extracted null retains membership.
// Use a materialized property, a property chain or identity. Call Close when
// finished. No source values are sent to a local projection function.
func NewExtractedQueryCache[K comparable, V, E any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, property extractors.ValueExtractor[any, E], options ...ViewOption) (*ProjectedQueryCache[K, V, E], error) {
	if source == nil || !extractors.IsValueExtractor(property) || !extractors.IsViewExtractor(property) {
		return nil, errors.New("an extracted view requires a source and a materialized property extractor")
	}
	session := source.getBaseClient().session
	processor, err := session.serializeControl(processors.ExtractWith(property))
	if err != nil {
		return nil, err
	}
	codec := sessionSerializer[E](session)
	mode := viewMode{
		server: &serverProjection{property: property, processor: processor},
		project: func(_ context.Context, frame []byte) ([]byte, error) {
			result, err := codec.Deserialize(frame)
			if err != nil {
				return nil, err
			}
			return projectionBytes(codec, result)
		},
	}
	view, err := newContinuousQueryCache(ctx, source, predicate, mode, options...)
	if err != nil {
		return nil, err
	}
	return &ProjectedQueryCache[K, V, E]{view: view, codec: codec}, nil
}

type serverProjection struct {
	property          any
	processor, upsert []byte
	entries, bytes    int
}

func (p *serverProjection) freeze(s *Session, predicate *viewPredicate, opt viewOptions) error {
	f := newProjectionFilter(predicate, p.property)
	f.Event.Mask = filters.MaskInserted | filters.MaskUpdatedEntered | filters.MaskUpdatedWithin
	var err error
	p.upsert, err = s.serializeControl(f)
	if err != nil {
		return err
	}
	p.property = nil
	p.entries, p.bytes = opt.entries, opt.bytes
	return nil
}

// Older v0 services can end a failed invokeAll with a clean EOF and no
// rows. Check the matching wire keys independently before publishing any
// image or repair. A concurrent membership change can also cause a mismatch.
// In either case discard that generation rather than inferring deletions.
func (s *viewStream[K, V]) queryProjection(ctx context.Context, filter []byte, emit func([]byte, []byte) error) error {
	p := s.server
	var expected map[string]struct{}
	if s.manager == nil {
		expected = make(map[string]struct{})
		remaining := p.bytes
		err := s.queryKeys(ctx, filter, func(k, _ []byte) error {
			_, raw, err := s.bc.viewKey(string(k))
			if err != nil {
				return err
			}
			if _, duplicate := expected[raw]; duplicate {
				return errors.New("duplicate server projection key")
			}
			if len(expected) >= p.entries || len(raw) > remaining {
				return errImageCapacity
			}
			remaining -= len(raw)
			expected[raw] = struct{}{}
			return nil
		})
		if err != nil {
			return err
		}
	}
	row := func(k, v []byte) error {
		if expected != nil {
			_, raw, err := s.bc.viewKey(string(k))
			if err != nil {
				return err
			}
			if _, ok := expected[raw]; !ok {
				return errors.New("unexpected server projection key")
			}
			delete(expected, raw)
		}
		if len(v) == 0 {
			// A present Java-storage processor row can omit a null result.
			if s.bc.format == "pof" {
				v = []byte{0x15, 0x64}
			} else {
				v = []byte("\x15null")
			}
		}
		return emit(k, v)
	}
	if s.manager != nil {
		req, err := s.manager.newInvokeRequest(s.bc.name, p.processor, ensureKeysOrFilterGrpcV1(nil, filter))
		if err != nil {
			return err
		}
		return s.manager.streamEntries(ctx, req, pb.NamedCacheRequestType_Invoke, row)
	}
	var err error
	if s.watch != nil {
		err = s.watch.Scan(ctx, filter, p.processor, false, row)
	} else {
		err = s.bc.streamInvokeAll(ctx, p.processor, nil, filter, row)
	}
	if err != nil {
		return err
	}
	if len(expected) > 0 {
		return errors.New("incomplete server projection")
	}
	return nil
}
