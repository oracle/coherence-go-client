/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
)

// CacheOperation identifies a deployment-sensitive operation. These IDs are
// stable across providers. They are distinct from cache request type numbers.
type CacheOperation uint32

const (
	OperationOrderedPages          CacheOperation = 1 // Forward cursor, excluding release
	OperationBulkExpiry            CacheOperation = 2 // PutAll with positive or never expiry
	OperationConditionalExpiry     CacheOperation = 3 // PutIfAbsent with positive or never expiry
	OperationContinuousAggregation CacheOperation = 4
	OperationManagedTrigger        CacheOperation = 5 // Reserved, no public implementation
)

// CapabilityState describes evidence from the serving proxy and storage owners.
type CapabilityState uint8

const (
	CapabilityUnknown     CapabilityState = iota // No trustworthy evidence
	CapabilitySupported                          // The route and required owners affirm the contract
	CapabilityUnsupported                        // An explicit refusal of the contract
	CapabilityUnavailable                        // Coverage is incomplete or changing
)

// String returns the protocol name of this state.
func (s CapabilityState) String() string { return pb.CacheCapability_State(s).String() }

// CacheCapability is a point-in-time diagnostic. ProtocolSupported describes
// the original operation on this binding. Effective describes the server's
// evidence, independent of client policy. Neither authorizes a later call.
type CacheCapability struct {
	Operation           CacheOperation
	Transport           Transport
	CacheServiceVersion int32 // Dedicated probe on gRPC v1, zero on v0
	NamedCacheVersion   int32 // Extend only
	ClientSupported     bool  // This provider implements the operation
	ProtocolSupported   bool  // The negotiated protocol can carry the operation
	DeploymentAllowed   bool  // Local deployment policy, including expiry UUID checks
	Effective           CapabilityState
}

// CapabilityError means the probe did not establish support. No guarded
// handler was invoked. Transport and malformed response errors are separate.
type CapabilityError struct {
	Operation CacheOperation
	State     CapabilityState
}

func (e *CapabilityError) Error() string {
	return fmt.Sprintf("cache operation %d: %s", e.Operation, e.State)
}

// WithGuardedCacheOperations requires fresh CacheService 4 owner evidence
// for ordered pages, nonzero bulk and conditional expiry, and maintained
// aggregation. It is gRPC-only. Older connections still support ordinary
// operations. Expiry also requires [WithVerifiedV1Expiry]. There is no
// unguarded fallback. The default keeps the existing operation protocols.
func WithGuardedCacheOperations() func(*SessionOptions) {
	return func(o *SessionOptions) { o.guardedCache = true }
}

// ProbeCacheCapabilities reports 1..32 distinct nonzero operations in input
// order. It never registers an aggregate, reads entries or calls IsReady.
// On gRPC v1 a short-lived subchannel negotiates up to CacheService 4.
// Older peers and Extend cannot supply effective owner evidence and report
// CapabilityUnknown. The returned report contains no guard.
func ProbeCacheCapabilities[K comparable, V any](parent context.Context, source NamedMap[K, V], operations ...CacheOperation) ([]CacheCapability, error) {
	if source == nil || len(operations) == 0 || len(operations) > 32 {
		return nil, errors.New("expected a cache and 1 to 32 operations")
	}
	ids := make([]uint32, len(operations))
	seen := make(map[CacheOperation]bool, len(ids))
	for i, op := range operations {
		if op == 0 || seen[op] {
			return nil, errors.New("expected distinct nonzero cache operations")
		}
		ids[i] = uint32(op)
		seen[op] = true
	}
	bc := source.getBaseClient()
	ctx, cancel := queryContext(parent, bc.session)
	defer cancel()
	if err := bc.ensureEntryConnection(ctx); err != nil {
		return nil, err
	}
	return bc.operationReport(ctx, ids)
}

func (bc *baseClient[K, V]) operationReport(ctx context.Context, ids []uint32) ([]CacheCapability, error) {
	caps := bc.session.Capabilities()
	var results []*pb.CacheCapability
	var info CacheServiceInfo
	var stream *controlStream
	if caps.Transport == TransportGRPC {
		var err error
		if info, err = bc.session.GetCacheServiceInfo(); err != nil {
			return nil, err
		}
	}
	if caps.Transport == TransportGRPC && caps.CacheServiceVersion > 0 {
		var closeStream func()
		stream, closeStream = bc.control(ctx)
		defer closeStream()
		if err := stream.open(bc.session, bc.name, 4); err != nil {
			return nil, stream.failure(err)
		}
		info.BulkExpiry = info.BulkExpiry && stream.info.BulkExpiry
		info.ConditionalExpiry = info.ConditionalExpiry && stream.info.ConditionalExpiry
		caps.CacheServiceVersion = stream.info.ProtocolVersion
		if caps.CacheServiceVersion == 4 {
			var err error
			if results, err = stream.probe(ids); err != nil {
				return nil, stream.failure(err)
			}
		}
	}
	reports := make([]CacheCapability, len(ids))
	for i, id := range ids {
		reports[i] = describeOperation(caps, info, CacheOperation(id))
		if results != nil {
			reports[i].Effective = CapabilityState(results[i].State)
		}
	}
	if stream != nil {
		if err := stream.active(); err != nil {
			return nil, err
		}
	}
	if err := bc.handleError(); err != nil {
		return nil, err
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return reports, nil
}

func describeOperation(c SessionCapabilities, info CacheServiceInfo, op CacheOperation) CacheCapability {
	r := CacheCapability{Operation: op, Transport: c.Transport, CacheServiceVersion: c.CacheServiceVersion, NamedCacheVersion: c.NamedCacheVersion}
	native := c.Transport == TransportExtend
	switch op {
	case OperationOrderedPages:
		r.ClientSupported = !native
		r.ProtocolSupported = !native && c.CacheServiceVersion >= 3
	case OperationContinuousAggregation:
		r.ClientSupported = true
		r.ProtocolSupported = c.NamedCacheVersion >= 13 || !native && c.CacheServiceVersion >= 2
	case OperationBulkExpiry, OperationConditionalExpiry:
		r.ClientSupported = true
		r.ProtocolSupported = !native || c.NamedCacheVersion >= 10
		if !native {
			r.DeploymentAllowed = info.BulkExpiry
			if op == OperationConditionalExpiry {
				r.DeploymentAllowed = info.ConditionalExpiry
			}
			return r
		}
	}
	r.DeploymentAllowed = r.ClientSupported
	return r
}

func (s *controlStream) probe(ids []uint32) ([]*pb.CacheCapability, error) {
	if s.info.ProtocolVersion != 4 {
		return nil, fmt.Errorf("%w: guarded operations require CacheService 4", ErrUnsupportedOperation)
	}
	payload, err := anypb.New(&pb.CacheCapabilitiesRequest{Operations: ids})
	if err != nil {
		return nil, err
	}
	req, err := s.builder.newCacheRequest(&s.cacheID, pb.NamedCacheRequestType_CacheCapabilities, payload)
	if err != nil {
		return nil, err
	}
	response, err := s.exchange(req, true, false)
	if err != nil {
		return nil, err
	}
	var report pb.CacheCapabilitiesResponse
	if response.Message == nil || response.Message.UnmarshalTo(&report) != nil || len(report.Results) != len(ids) {
		return nil, errors.New("invalid cache capability report")
	}
	for i, r := range report.Results {
		n := 0
		if r.GetState() == pb.CacheCapability_SUPPORTED {
			n = 16
		}
		if r.GetOperation() != ids[i] || r.State < pb.CacheCapability_UNKNOWN || r.State > pb.CacheCapability_UNAVAILABLE || len(r.Guard) != n {
			return nil, fmt.Errorf("invalid cache capability result at index %d", i)
		}
	}
	return report.Results, nil
}

// Probe after freezing the original request. Guard material never survives
// an operation, even on an unchanged connection or a cursor continuation.
func (s *controlStream) guarded(op CacheOperation, payload *anypb.Any) (*cacheRequest, error) {
	results, err := s.probe([]uint32{uint32(op)})
	if err != nil {
		return nil, err
	}
	r := results[0]
	if r.State != pb.CacheCapability_SUPPORTED {
		return nil, &CapabilityError{Operation: op, State: CapabilityState(r.State)}
	}
	envelope, err := anypb.New(&pb.GuardedCacheRequest{Operation: r.Operation, Guard: r.Guard, Message: payload})
	if err != nil {
		return nil, err
	}
	return s.builder.newCacheRequest(&s.cacheID, pb.NamedCacheRequestType_ExecuteGuarded, envelope)
}
