/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"bytes"
	"fmt"
	"math"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// DistanceAlgorithm selects the Java distance calculation for a similarity search.
type DistanceAlgorithm int

const (
	CosineDistance DistanceAlgorithm = iota
	InnerProductDistance
	L2SquaredDistance
)

// SimilarityOptions configures SimilaritySearch. The zero value selects
// cosine distance and lets the service use an available index.
type SimilarityOptions struct {
	Algorithm  DistanceAlgorithm
	Filter     filters.Filter
	BruteForce bool
}

type similaritySearch struct {
	*abstractAggregator[[]pof.QueryResult]
	extractor any
	vector    pof.Vector
	limit     int
	options   SimilarityOptions
}

// SimilaritySearch ranks at most limit entries by distance from vector.
// The extractor selects the vector on each stored value. Supply at most
// one options value. This aggregator requires a POF session and CE AI support.
func SimilaritySearch[E any](extractor extractors.ValueExtractor[any, E], vector pof.Vector, limit int, options ...SimilarityOptions) Aggregator[[]pof.QueryResult] {
	a := &similaritySearch{extractor: extractor, vector: vector, limit: limit}
	a.abstractAggregator = newAbstractAggregator[[]pof.QueryResult]("", a)
	switch len(options) {
	case 0:
	case 1:
		a.options = options[0]
	default:
		a.limit = 0
	}
	return a
}

func (*similaritySearch) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: SimilaritySearch requires POF", pof.ErrUnsupported)
}

type distance DistanceAlgorithm

func (d distance) POFControl() ctl.Object {
	return ctl.New(927 + int32(d))
}

func (a *similaritySearch) POFControl() ctl.Object {
	opt := a.options
	if _, ok := pofcontrol.VectorExtractor(a.extractor); !ok || a.limit < 1 || a.limit > math.MaxInt32 {
		return ctl.Object{}
	}
	if opt.Algorithm < CosineDistance || opt.Algorithm > L2SquaredDistance {
		return ctl.Object{}
	}
	switch v := a.vector.(type) {
	case pof.FloatVector:
	case pof.ByteVector:
		// CE 15.1.1-0-6 applies XOR instead of squaring (oracle/coherence#239).
		// v0 does not negotiate a server version.
		if opt.Algorithm == L2SquaredDistance {
			return ctl.Object{}
		}
	case pof.BitVector:
		if len(bytes.TrimRight(v, "\x00")) == 0 {
			return ctl.Object{}
		}
	default:
		return ctl.Object{}
	}
	var predicate any
	var brute any = ctl.PrimitiveBool(opt.BruteForce)
	if opt.Filter != nil {
		switch opt.Filter.(type) {
		case filters.MapEventFilter, *filters.MapEventFilter:
			return ctl.Object{}
		}
		f, ok := opt.Filter.(ctl.Encoder)
		if !ok || (reflect.ValueOf(f).Kind() == reflect.Pointer && reflect.ValueOf(f).IsNil()) {
			return ctl.Object{}
		}
		predicate = ctl.Nested(f)
		// An empty portable filter leaves the next boolean explicit, even false.
		switch f.POFControl().ID {
		case 61, 80, 84:
			brute = opt.BruteForce
		}
	}
	return ctl.New(925, ctl.Nested(a.extractor), a.vector, ctl.Nested(distance(opt.Algorithm)), int32(a.limit), predicate, brute)
}

func (a *similaritySearch) fromPOF(v any) ([]pof.QueryResult, error) {
	rows, err := resultAs[[]any](v)
	if err != nil {
		return nil, err
	}
	if len(rows) > a.limit {
		return nil, fmt.Errorf("POF similarity search returned %d results for limit %d", len(rows), a.limit)
	}
	return listResult[pof.QueryResult](rows)
}
