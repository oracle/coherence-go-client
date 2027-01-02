/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"encoding/hex"
	"errors"
	"fmt"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// VerifiedV1Expiry records the operations independently verified by the
// operator on one running Java proxy. The member UUID is the 32-byte
// Coherence UUID in hexadecimal, without a prefix or separators.
type VerifiedV1Expiry struct {
	ProxyMemberUUID string
	Bulk            bool // PutAllWithExpiry (oracle/coherence#234)
	Conditional     bool // PutIfAbsentWithExpiry (oracle/coherence#235)
}

type expiryPolicy struct {
	members map[string]VerifiedV1Expiry
	err     error
}

// WithVerifiedV1Expiry permits nonzero bulk or conditional TTLs only on the
// listed v1 proxies. Verify the deployed fixes and storage behavior first.
// An affected proxy can store nulls or ignore expiry even on a successful
// RPC. Neither a version string nor a UUID alone proves support.
//
// The option copies the list. A replacement stream must identify a listed
// member. A restarted proxy has a new UUID. By default both operations
// reject nonzero TTLs on v1. This option does not change v0.
func WithVerifiedV1Expiry(members ...VerifiedV1Expiry) func(*SessionOptions) {
	p := &expiryPolicy{members: make(map[string]VerifiedV1Expiry, len(members))}
	if len(members) == 0 {
		p.err = errors.New("WithVerifiedV1Expiry needs at least one verified proxy")
	}
	for i, member := range members {
		raw, err := hex.DecodeString(member.ProxyMemberUUID)
		id := memberUUID(raw)
		if err != nil || id == "" || (!member.Bulk && !member.Conditional) {
			p.err = fmt.Errorf("WithVerifiedV1Expiry member %d requires a nonzero 32-byte hex UUID and at least one operation", i)
			break
		}
		if _, exists := p.members[id]; exists {
			p.err = fmt.Errorf("WithVerifiedV1Expiry duplicate proxy UUID %s", id)
			break
		}
		p.members[id] = member
	}
	return func(o *SessionOptions) { o.verifiedExpiry = p }
}

func memberUUID(raw []byte) string {
	if len(raw) != 32 || [32]byte(raw) == [32]byte{} {
		return ""
	}
	return hex.EncodeToString(raw)
}

// CacheServiceInfo describes the current ordinary cache connection. The
// expiry flags report local permission to send nonzero TTLs, not advertised
// server capabilities. v0 permits both unless guarded operations are required.
type CacheServiceInfo struct {
	ProtocolVersion   int32
	ServerVersion     string
	ProxyMemberUUID   string // lowercase hex, empty when unavailable
	BulkExpiry        bool
	ConditionalExpiry bool
}

func (o *SessionOptions) cacheInfo(init *pb.InitResponse) CacheServiceInfo {
	info := CacheServiceInfo{
		ProtocolVersion: init.GetProtocolVersion(),
		ServerVersion:   init.GetVersion(),
		ProxyMemberUUID: memberUUID(init.GetProxyMemberUuid()),
	}
	if info.ProtocolVersion >= 1 && o.verifiedExpiry != nil {
		member := o.verifiedExpiry.members[info.ProxyMemberUUID]
		info.BulkExpiry, info.ConditionalExpiry = member.Bulk, member.Conditional
	}
	return info
}

// GetCacheServiceInfo returns a gRPC diagnostic snapshot. Reconnection may
// change the proxy before the next request. Writes check their own stream.
func (s *Session) GetCacheServiceInfo() (CacheServiceInfo, error) {
	if s.IsClosed() {
		return CacheServiceInfo{}, ErrClosed
	}
	if s.GetTransport() == TransportExtend {
		return CacheServiceInfo{}, ErrUnsupportedOperation
	}
	m := s.v1StreamManagerCache
	if m == nil {
		allowed := !s.sessOpts.guardedCache
		return CacheServiceInfo{BulkExpiry: allowed, ConditionalExpiry: allowed}, nil
	}
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	if m.eventStream == nil || !s.cacheRecovery.available() {
		return CacheServiceInfo{}, ErrListenerUnavailable
	}
	return m.eventStream.info, nil
}

func (info CacheServiceInfo) checkExpiry(kind pb.NamedCacheRequestType) error {
	switch kind {
	case pb.NamedCacheRequestType_PutAll:
		if !info.BulkExpiry {
			return ErrBulkExpiryUnsupported
		}
	case pb.NamedCacheRequestType_PutIfAbsent:
		if !info.ConditionalExpiry {
			return ErrConditionalExpiryUnsupported
		}
	}
	return nil
}
