/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package extend implements the native TCP Extend cache adapter.
package extend

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Channel zero is created before negotiation. Each cache connection
// negotiates its own NamedCache factory, including watches and queues.
const (
	messaging         = 3
	serviceMin        = 1
	serviceCurrent    = 2
	namedCacheMin     = 10
	namedCacheCurrent = 13

	openConnection        = 1
	openChannel           = 11
	openChannelResponse   = 12
	acceptChannel         = 13
	acceptChannelResponse = 14
	notifyClosed          = 20
	ensureCache           = 1
	put                   = 5
	remove                = 6
	getAll                = 21

	maxFrame = 16 << 20

	// Intrinsic type identifiers in protocol POF, outside the application registry.
	pofInt32             = -2
	pofInt64             = -3
	pofOctet             = -12
	pofBinary            = -13
	pofString            = -15
	pofCollection        = -22
	pofUniformCollection = -23
	pofArray             = -24
	pofUniformArray      = -25
	pofMap               = -28
	pofTrue              = -34
	pofNull              = -37
)

var errWire = errors.New("invalid Extend message")

// Extend uses the POF packed integer representation for both frame sizes
// and channel IDs. Negative numbers use one's complement, not zigzag.
func packed(dst []byte, n int64) []byte {
	var b byte
	if n < 0 {
		b = 0x40
		n = ^n
	}
	b |= byte(n & 63)
	for n >>= 6; n != 0; n >>= 7 {
		dst = append(dst, b|0x80)
		b = byte(n & 127)
	}
	return append(dst, b)
}

func readPacked(r io.ByteReader, width uint) (int64, error) {
	first, err := r.ReadByte()
	if err != nil {
		return 0, err
	}
	n := int64(first & 63)
	for b, shift := first, uint(6); b&128 != 0; shift += 7 {
		if shift >= width-1 {
			return 0, errWire
		}
		b, err = r.ReadByte()
		if err != nil {
			return 0, err
		}
		if b == 0 || uint64(b&127) >= uint64(1)<<(width-1-shift) {
			return 0, errWire
		}
		n |= int64(b&127) << shift
	}
	if first&64 != 0 {
		return ^n, nil
	}
	return n, nil
}

type message []byte

func (m *message) ints(values ...int64) {
	for _, v := range values {
		*m = packed(*m, v)
	}
}

// Message properties have no external serializer marker. Cache keys and
// values are Binary properties containing their own complete framed values.
func (m *message) field(index int64, value any) error {
	encoded, err := pof.Encode(value)
	if err != nil {
		return err
	}
	m.ints(index)
	*m = append(*m, encoded.Bytes()[1:]...)
	return nil
}

func request(channel, kind, version, id int64) message {
	var m message
	m.ints(channel, kind, version, 0, pofInt64, id) // Request property 0: Int64
	return m
}

func (m *message) token(index int64, b []byte) {
	if len(b) != 0 {
		m.ints(index, pofUniformArray, pofOctet, int64(len(b)))
		*m = append(*m, b...)
	}
}

func connectRequest(id int64, cfg Config, ns, redirected bool) (message, error) {
	m := request(0, openConnection, messaging, id)
	// com.tangosol.util.UUID (14), version 0. Timestamp and six random
	// words identify this peer independently of the cache serializer.
	m.ints(1, 14, 0, 0, pofInt64, time.Now().UnixMilli())
	var words [24]byte
	_, _ = rand.Read(words[:])
	for i := range 6 {
		m.ints(int64(i+1), pofInt32, int64(int32(binary.BigEndian.Uint32(words[4*i:]))))
	}
	m.ints(-1, 2, pofInt32, 5) // UUID terminator, edition
	versions := pof.Map{{Key: "MessagingProtocol", Value: []int32{messaging, messaging}}}
	if ns {
		versions = append(versions, pof.MapEntry{Key: "NameServiceProtocol", Value: []int32{1, 1}})
	} else if cfg.topics {
		versions = append(versions, pof.MapEntry{Key: "TopicServiceProtocol", Value: []int32{1, 1}},
			pof.MapEntry{Key: "NamedTopicProtocol", Value: []int32{1, 1}})
	} else {
		versions = append(versions, pof.MapEntry{Key: "CacheServiceProtocol", Value: []int32{serviceCurrent, serviceMin}},
			pof.MapEntry{Key: "NamedCacheProtocol", Value: []int32{namedCacheCurrent, namedCacheMin}})
	}
	if err := m.field(3, versions); err != nil {
		return nil, err
	}
	receiver := cfg.Proxy
	if ns {
		receiver = "NameService"
	} else {
		m.token(4, cfg.Identity)
	}
	if cfg.Cluster != "" {
		if err := m.field(6, cfg.Cluster); err != nil {
			return nil, err
		}
	}
	if receiver != "" {
		if err := m.field(7, receiver); err != nil {
			return nil, err
		}
	}
	if !ns {
		m.ints(10, pofTrue)
		if redirected {
			m.ints(11, pofTrue)
		}
	}
	return m, nil
}

func (m message) frame() ([]byte, error) {
	if len(m) >= maxFrame {
		return nil, fmt.Errorf("%w: frame too large", errWire)
	}
	buf := packed(nil, int64(len(m)+1))
	buf = append(buf, m...)
	return packed(buf, -1), nil
}

// Decode only the response forms used by this profile. Reject missing,
// out-of-order and trailing properties instead of inferring success.
type decoder struct {
	*bytes.Reader
	err         error
	implVersion int64
}

func (d *decoder) number(width uint) int64 {
	if d.err != nil {
		return 0
	}
	n, err := readPacked(d.Reader, width)
	if err != nil {
		d.err = fmt.Errorf("%w: packed integer: %v", errWire, err)
	}
	return n
}

func (d *decoder) boxedInt() int32 {
	tag := d.number(32)
	switch {
	case tag == pofInt32:
		return int32(d.number(32))
	case tag <= -41 && tag >= -64: // compact -1..22
		return int32(-42 - tag)
	default:
		d.err = errWire
		return 0
	}
}

func (d *decoder) expect(ns ...int64) {
	for _, want := range ns {
		if got := d.number(32); d.err == nil && got != want {
			d.err = fmt.Errorf("%w: got %d, expected %d", errWire, got, want)
		}
	}
}

func (d *decoder) blob(tag int64) []byte {
	d.expect(tag)
	return d.readBlob()
}

func (d *decoder) readBlob() []byte {
	n := d.number(32)
	if d.err != nil || n < 1 || n > int64(d.Len()) {
		d.err = errWire
		return nil
	}
	b := make([]byte, n)
	_, d.err = io.ReadFull(d.Reader, b)
	return b
}

func (d *decoder) connectionIDs() {
	d.expect(pofArray, 2) // Object[] {connection UUID, process UUID}
	for range 2 {
		d.uuid()
	}
}

func (d *decoder) uuid() {
	d.expect(14, 0, 0, pofInt64)
	d.number(64)
	// The POF writer can omit zero-valued primitive properties.
	last := int64(0)
	for d.err == nil {
		i := d.number(32)
		if i == -1 {
			break
		}
		if i <= last || i > 6 {
			d.err = errWire
			return
		}
		d.expect(pofInt32)
		d.number(32)
		last = i
	}
}

type reply struct {
	serviceVersion, cacheVersion int32 // OpenConnection downgrades, zero if omitted
	rows                         []Pair
	cookie, filterCookie         []byte
	count                        int
	flag                         bool
	route                        endpoint
	channel                      int64
	uri                          string
	value                        pof.RawValue
	found                        bool
}

func (d *decoder) singleton(key []byte) (pof.RawValue, bool) {
	d.expect(pofMap) // Map<Binary, Binary>
	switch d.number(32) {
	case 0:
		return pof.RawValue{}, false
	case 1:
		actual := d.blob(pofBinary)
		if (bytes.Equal(actual, key) || bytes.Equal(actual, undecorate(key))) && d.err == nil {
			b := d.blob(pofBinary)
			if d.err == nil {
				v, err := pof.NewRawValue(b)
				if err == nil {
					return v, true
				}
			}
		}
	}
	d.err = fmt.Errorf("%w: invalid singleton GetAll result", errWire)
	return pof.RawValue{}, false
}

var errRejected = errors.New("Extend peer rejected the request")

func decode(frame []byte, channel, kind, version, id int64, key []byte) (reply, error) {
	return decodeResponse(frame, channel, kind, version, id, key, false, false)
}
func decodeResponse(frame []byte, channel, kind, version, id int64, key []byte, ns, redirected bool) (reply, error) {
	d := decoder{Reader: bytes.NewReader(frame)}
	field, err := d.responseHeader(channel, kind, version, id, ns)
	if err != nil {
		return reply{}, err
	}
	if field != 3 || d.err != nil {
		return reply{}, errWire
	}
	var result reply
	switch {
	case channel == 0 && kind == 0:
		d.connectionIDs()
		// Java returns only protocols negotiated below our maximum.
		next := d.number(32)
		if next == 6 {
			d.expect(pofMap)
			n := d.number(32)
			if ns || n < 1 || n > 2 {
				return reply{}, errWire
			}
			for range n {
				name := string(d.blob(pofString))
				d.expect(pofInt32)
				v := int32(d.number(32))
				switch name {
				case "CacheServiceProtocol":
					if result.serviceVersion != 0 || v < serviceMin || v >= serviceCurrent {
						return reply{}, errWire
					}
					result.serviceVersion = v
				case "NamedCacheProtocol":
					if result.cacheVersion != 0 || v < namedCacheMin || v >= namedCacheCurrent {
						return reply{}, errWire
					}
					result.cacheVersion = v
				default:
					return reply{}, errWire
				}
			}
			next = d.number(32)
		}
		if next == 7 && d.implVersion == 4 {
			d.trace()
			next = d.number(32)
		}
		if redirected {
			if next != 10 {
				return reply{}, errWire
			}
			d.expect(pofTrue)
			next = d.number(32)
		}
		if next != -1 || d.err != nil || d.Len() != 0 {
			return reply{}, errWire
		}
		return result, nil
	case channel == 0:
		d.expect(pofInt32)
		result.channel = d.number(32)
		if result.channel <= 0 {
			return reply{}, errWire
		}
	case ns:
		switch d.number(32) {
		case pofNull:
			d.expect(-1)
			if d.err != nil || d.Len() != 0 {
				return reply{}, errWire
			}
			return reply{}, ErrNoService
		case pofArray:
			result.route = d.endpoint()
		default:
			return reply{}, errWire
		}
	case version == serviceMin || version == serviceCurrent:
		result.uri = string(d.blob(pofString))
	case key != nil:
		result.value, result.found = d.singleton(key)
	default:
		// A mutation returns the previous Binary, or null if absent.
		// A previous mapped null is itself a framed Binary.
		switch d.number(32) {
		case pofNull:
		case pofBinary:
			v, err := pof.NewRawValue(d.readBlob())
			if err != nil || d.err != nil {
				return reply{}, errWire
			}
			result.value, result.found = v, true
		default:
			return reply{}, errWire
		}
	}
	d.endResponse(d.implVersion, kind)
	if d.err != nil {
		return reply{}, d.err
	}
	if d.Len() != 0 {
		return reply{}, errWire
	}
	return result, nil
}

func (d *decoder) endpoint() endpoint {
	d.expect(2)
	host := string(d.blob(pofString))
	d.expect(pofInt32)
	port := d.number(32)
	if d.err != nil {
		return endpoint{}
	}
	var e endpoint
	e, d.err = proxyEndpoint(host, int32(port))
	return e
}

// A stock TCP redirect is an OpenConnection failure with two additional
// properties. Walk the bounded, cause-free portable exception structurally.
// Never instantiate remote exception classes or use their text for routing.
func (d *decoder) redirect() error {
	d.expect(3, 3, 0, 0)
	if string(d.blob(pofString)) != "com.tangosol.net.messaging.ConnectionException" {
		return errRejected
	}
	skip := func() {
		n := d.number(32)
		if d.err != nil || n < 0 || n > int64(d.Len()) {
			d.err = errWire
			return
		}
		_, d.err = d.Seek(n, io.SeekCurrent)
	}
	d.expect(1, pofString)
	skip()
	d.expect(2, pofUniformCollection, pofString)
	frames := d.number(32)
	if d.err != nil || frames < 0 || frames > 1024 {
		return errRejected
	}
	for range frames {
		skip()
	}
	d.expect(3, pofNull, -1)
	if d.err != nil || d.Len() <= 1 {
		return errRejected
	}
	next := d.number(32)
	if next == 7 && d.implVersion == 4 {
		d.trace()
		next = d.number(32)
	}
	if next != 10 {
		return errWire
	}
	d.expect(pofTrue, 11, pofCollection)
	n := d.number(32)
	if d.err != nil || n < 1 || n > 32 {
		return errWire
	}
	routes := make(redirect, n)
	for i := range routes {
		d.expect(pofArray)
		routes[i] = d.endpoint()
	}
	d.expect(-1)
	if d.err != nil || d.Len() != 0 {
		return errWire
	}
	return routes
}

// Validate the identity before interpreting any successful result or error.
func (d *decoder) responseHeader(channel, kind, version, id int64, ns bool) (int64, error) {
	d.expect(channel, kind)
	// Channel zero retains the peer's pre-negotiation factory. Stock CE
	// writes v4 replies even when the negotiated messaging version is 3.
	d.implVersion = d.number(32)
	if d.implVersion != version && !(channel == 0 && d.implVersion == 4) {
		return 0, errWire
	}
	d.expect(0, pofInt64)
	if d.number(64) != id || d.err != nil {
		return 0, fmt.Errorf("%w: response identity", errWire)
	}
	field := d.number(32)
	if field == 1 {
		d.expect(pofTrue) // compact true, followed by the remote exception
		if d.err != nil {
			return 0, errWire
		}
		// The failure flag alone cannot settle a mutation if the
		// response stops before the POF terminator.
		var end [1]byte
		if _, err := d.ReadAt(end[:], d.Size()-1); d.Len() == 0 || err != nil || end[0] != 0x40 {
			return 0, errWire
		}
		if channel == 0 && kind == 0 && !ns {
			return 0, d.redirect()
		}
		// A bare failure flag followed by the terminator has no failure
		// result. Require property 3 and room for its value and terminator.
		if d.number(32) != 3 || d.err != nil || d.Len() < 2 {
			return 0, errWire
		}
		return 0, errRejected
	}
	return field, d.err
}
