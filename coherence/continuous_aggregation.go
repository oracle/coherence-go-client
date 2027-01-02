/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// ErrContinuousAggregationUnsupported means the proxy did not negotiate
// gRPC CacheService 2 or Extend NamedCache 13. Storage errors are separate.
var ErrContinuousAggregationUnsupported = errors.New("continuous aggregation requires gRPC CacheService 2 or Extend NamedCache 13")

// ContinuousAggregation describes a server-maintained aggregate. Registration
// is shared by equivalent definitions on the cache. It is independent of the
// lifetime of the client. Remove only a definition you manage.
type ContinuousAggregation[K comparable, V, R any] struct {
	bc            *baseClient[K, V]
	filter, agent []byte
	result        aggregators.Aggregator[R]
}

// NewContinuousAggregation freezes a definition locally without registering
// it. Use a supported view predicate and a continuous aggregator.
// Extend supports Count and LongSum on NamedCache 13. gRPC requires
// CacheService 2. LongSum requires POF. Both require capable storage.
func NewContinuousAggregation[K comparable, V, R any](source NamedMap[K, V], predicate filters.Filter, aggr aggregators.Aggregator[R]) (*ContinuousAggregation[K, V, R], error) {
	if source == nil || !filters.IsViewPredicate(predicate) {
		return nil, errors.New("continuous aggregation requires a source, supported predicate and continuous aggregator")
	}
	bc := source.getBaseClient()
	shared := bc.format == "pof" && aggregators.SupportsContinuousExtend(aggr)
	if bc.extend != nil && !shared {
		return nil, ErrUnsupportedOperation
	}
	if !shared && !aggregators.SupportsContinuous(aggr) {
		return nil, errors.New("unsupported continuous aggregator")
	}
	if bc.getProtocolVersion() == 0 {
		return nil, ErrContinuousAggregationUnsupported
	}
	filter, err := bc.session.serializeControl(predicate)
	if err != nil {
		return nil, err
	}
	agent, err := bc.session.serializeControl(aggr)
	if err != nil {
		return nil, err
	}
	return &ContinuousAggregation[K, V, R]{bc: bc, filter: filter, agent: agent, result: aggr}, nil
}

// Register installs the shared definition. An interrupted request can
// have taken effect. No operation is automatically retried.
func (c *ContinuousAggregation[K, V, R]) Register(ctx context.Context) error {
	_, err := c.request(ctx, pb.ContinuousAggregationRequest_Register)
	return err
}

// Remove removes the shared definition from the cache.
func (c *ContinuousAggregation[K, V, R]) Remove(ctx context.Context) error {
	_, err := c.request(ctx, pb.ContinuousAggregationRequest_Remove)
	return err
}

// Query returns the maintained result after the matching completion.
func (c *ContinuousAggregation[K, V, R]) Query(ctx context.Context) (*R, error) {
	data, err := c.request(ctx, pb.ContinuousAggregationRequest_Query)
	if err != nil {
		return nil, err
	}
	if c.bc.format == "pof" {
		return aggregators.DecodePOFResult(c.result, c.bc.session.pofCodec, data)
	}
	return decodeJSON[R](data, true)
}

func (c *ContinuousAggregation[K, V, R]) request(parent context.Context, op pb.ContinuousAggregationRequest_Operation) ([]byte, error) {
	bc := c.bc
	ctx, cancel := bc.session.ensureContext(parent)
	if cancel != nil {
		defer cancel()
	}
	if err := bc.ensureEntryConnection(ctx); err != nil {
		return nil, err
	}
	if bc.extend != nil {
		var action extend.ContinuousAction
		switch op {
		case pb.ContinuousAggregationRequest_Register:
			action = extend.ContinuousRegister
		case pb.ContinuousAggregationRequest_Remove:
			action = extend.ContinuousRemove
		case pb.ContinuousAggregationRequest_Query:
			action = extend.ContinuousQuery
		default:
			return nil, ErrUnsupportedOperation
		}
		data, err := bc.extend.Continuous(ctx, c.filter, c.agent, action)
		if errors.Is(err, extend.ErrContinuousUnsupported) {
			return nil, errors.Join(ErrContinuousAggregationUnsupported, ErrUnsupportedOperation)
		}
		return data, extendError(err)
	}
	if bc.session.sessOpts.guardedCache {
		query := op == pb.ContinuousAggregationRequest_Query
		return bc.executeGuarded(ctx, OperationContinuousAggregation, &pb.ContinuousAggregationRequest{Operation: op, Filter: c.filter, Aggregator: c.agent}, query, !query)
	}
	return c.requestGRPC(ctx, op)
}

// Negotiate version 2 on a dedicated gRPC subchannel. The ordinary cache
// stream keeps its negotiated protocol, listener registrations and cache IDs.
func (c *ContinuousAggregation[K, V, R]) requestGRPC(ctx context.Context, op pb.ContinuousAggregationRequest_Operation) ([]byte, error) {
	bc := c.bc
	m := &streamManagerV1{session: bc.session, proxyProtocol: cacheServiceProtocol, continuous: true, requests: make(map[int64]proxyRequestChannel)}
	if err := m.openStream(ctx); err != nil {
		return nil, err
	}
	defer m.eventStream.cancel()
	ensure, err := m.newEnsureCacheRequest(bc.name)
	if err != nil {
		return nil, err
	}
	cache, err := m.cacheResponse(ctx, ensure, pb.NamedCacheRequestType_EnsureCache)
	if err != nil {
		return nil, err
	}
	payload, err := anypb.New(&pb.ContinuousAggregationRequest{Operation: op, Filter: c.filter, Aggregator: c.agent})
	if err != nil {
		return nil, err
	}
	const kind = pb.NamedCacheRequestType_ContinuousAggregation
	req, err := m.newCacheRequest(&cache.CacheId, kind, payload)
	if err != nil {
		return nil, err
	}
	if err = bc.ensureClientConnectionContext(ctx); err != nil {
		return nil, err
	}
	if op != pb.ContinuousAggregationRequest_Query {
		req.mutation = &mutationDispatch{}
	}
	var result *wrapperspb.BytesValue
	err = m.streamResponses(ctx, req, kind, func(r *pb.NamedCacheResponse) error {
		if op != pb.ContinuousAggregationRequest_Query || result != nil || r.GetMessage() == nil {
			return fmt.Errorf("unexpected continuous aggregation %s response", op)
		}
		result = &wrapperspb.BytesValue{}
		return r.Message.UnmarshalTo(result)
	})
	if err != nil {
		return nil, err
	}
	if op == pb.ContinuousAggregationRequest_Query && result == nil {
		return nil, errors.New("missing continuous aggregation result")
	}
	return result.GetValue(), nil
}
