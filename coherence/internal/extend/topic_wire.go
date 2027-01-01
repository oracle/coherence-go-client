/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"math"
	"strconv"
	"strings"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Protocol POF uses the Java system types. None of these registrations
// come from the application's portable type registry.
const (
	publisherStatus = 540
	publishStatus   = 541
	publishResult   = 542
	publisherEvent  = 547
	receiveStatus   = 545
	receiveResult   = 546
	groupID         = 560
	pagedPosition   = 580
	commitResult    = 582
	commitStatus    = 583
	subscriberID    = 599
	sparseArray     = -26
	maxTopicBatch   = 65536
)

// Position is meaningful only on its original topic channel.
type Position struct {
	Page   int64
	Offset int32
}
type Element struct {
	Channel  int32
	Position Position
	Millis   int64
	Value    []byte
}

type Published struct {
	Positions []Position
	Remaining int32
	Status    string
}

type CommitResult struct {
	Status string
	Head   Position
}

func (d *decoder) topicInt() int32 {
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

func (d *decoder) topicSize(maximum int) int {
	n := d.number(32)
	if n < 0 || n > int64(maximum) || n > int64(d.Len()) {
		d.err = errWire
		return 0
	}
	return int(n)
}

func (d *decoder) topicEnum(id int64) string {
	d.expect(id, 0, 0)
	value := string(d.blob(pofString))
	d.expect(-1)
	return value
}

func (d *decoder) position() Position {
	d.expect(pagedPosition, 0)
	var p Position
	i := d.number(32)
	if i == 0 {
		d.expect(pofInt64)
		p.Page = d.number(64)
		i = d.number(32)
	}
	if i == 1 {
		p.Offset = d.topicInt()
		i = d.number(32)
	}
	if i != -1 {
		d.err = errWire
	}
	return p
}

func (p Position) valid() bool { return p.Page >= 0 && p.Offset >= 0 }
func (p Position) before(q Position) bool {
	return p.Page < q.Page || p.Page == q.Page && p.Offset < q.Offset
}

func (m *message) position(ch int32, p Position) {
	m.ints(10, pofInt32, int64(ch), 11, pagedPosition, 0, 0, pofInt64, p.Page, 1, pofInt32, int64(p.Offset), -1)
}

func (d *decoder) topicURI(serviceID int64) int64 {
	uri := string(d.blob(pofString))
	raw := strings.TrimSuffix(strings.TrimPrefix(uri, "channel:"), "#NamedTopicProtocol")
	id, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || id <= 0 || id == serviceID || uri != "channel:"+strconv.FormatInt(id, 10)+"#NamedTopicProtocol" {
		d.err = errWire
	}
	return id
}

func (d *decoder) subscriberGroup() (string, bool) {
	d.expect(groupID, 0, 0)
	group := string(d.blob(pofString))
	i := d.number(32)
	if i == 1 {
		d.expect(pofInt64)
		if d.number(64) <= 0 {
			d.err = errWire
		}
		d.expect(-1)
		return group, true
	}
	if i != -1 {
		d.err = errWire
	}
	return group, false
}

func (d *decoder) opened(t *TopicChannel) {
	switch t.kind {
	case ensureTopic:
		t.id = d.topicURI(t.s.serviceID)
	case ensurePublisher:
		d.expect(pofArray, 4)
		t.id = d.topicURI(t.s.serviceID)
		d.expect(pofInt64)
		t.MemberID = d.number(64)
		d.expect(pofInt64)
		t.batchBytes = d.number(64)
		t.ChannelCount = d.topicInt()
		if t.ChannelCount <= 0 || t.batchBytes <= 0 {
			d.err = errWire
		}
	case ensureSimpleSubscriber:
		d.expect(pofArray, 3)
		t.id = d.topicURI(t.s.serviceID)
		d.expect(subscriberID, 0, 0)
		notification := d.topicInt()
		d.expect(1)
		member := d.topicInt()
		d.expect(2)
		d.uuid()
		d.expect(3, pofInt64)
		t.MemberID = d.number(64)
		if member <= 0 || t.MemberID != int64(member)<<32|int64(uint32(notification)) {
			d.err = errWire
		}
		d.expect(-1)
		name, anonymous := d.subscriberGroup()
		if anonymous != (t.group == "") || !anonymous && name != t.group {
			d.err = errWire
		}
	default:
		d.err = errWire
	}
}

func (d *decoder) published(ch int32, count int) Published {
	d.expect(publishResult, 0, 0)
	if d.topicInt() != ch {
		d.err = errWire
	}
	var r Published
	i := d.number(32)
	var accepted int
	if i == 1 {
		accepted = int(d.topicInt())
		i = d.number(32)
	}
	if accepted < 0 || accepted > count || accepted > maxTopicBatch {
		d.err = errWire
		return r
	}
	if i == 2 {
		d.expect(sparseArray, int64(accepted))
		for j := 0; j < accepted && d.err == nil; j++ {
			d.expect(int64(j), publisherStatus, 0, 0)
			if d.topicInt() != ch {
				d.err = errWire
			}
			d.expect(1)
			p := d.position()
			if !p.valid() || j > 0 && !r.Positions[j-1].before(p) {
				d.err = errWire
			}
			r.Positions = append(r.Positions, p)
			d.expect(-1)
		}
		d.expect(-1)
		i = d.number(32)
	}
	// Error arrays, holes or inconsistent counts cannot confirm a batch.
	if len(r.Positions) != accepted {
		d.err = errWire
	}
	if i == 4 {
		r.Remaining = d.topicInt()
		i = d.number(32)
	}
	if i == 5 {
		switch d.number(32) {
		case pofNull:
		case pofInt64:
			d.number(64) // retry cookie, never resubmit
		default:
			d.err = errWire
		}
		i = d.number(32)
	}
	if i != 6 {
		d.err = errWire
	}
	r.Status = d.topicEnum(publishStatus)
	d.expect(-1)
	switch r.Status {
	case "Success":
		if accepted != count {
			d.err = errWire
		}
	case "Retry", "TopicFull":
	default:
		d.err = errWire
	}
	return r
}

// PageElement.toBinary stores the external value and DECO_RSVD_1 (6).
// The metadata is four packed numbers, not application POF.
func pageElement(b []byte) (Element, error) {
	d := decoder{Reader: bytes.NewReader(b)}
	d.expect(18) // FMT_BIN_DECO, followed by the one-byte mask
	mask, err := d.ReadByte()
	if err != nil || mask != 0x41 {
		return Element{}, errWire
	}
	value := d.readBlob()
	meta := d.readBlob()
	if d.err != nil || d.Len() != 0 {
		return Element{}, errWire
	}
	if _, err = pof.NewRawValue(value); err != nil {
		return Element{}, errWire
	}
	d = decoder{Reader: bytes.NewReader(meta)}
	e := Element{Channel: int32(d.number(32)), Position: Position{Page: d.number(64), Offset: int32(d.number(32))}, Millis: d.number(64), Value: value}
	if d.err != nil || d.Len() != 0 || e.Channel < 0 || !e.Position.valid() || e.Millis < 0 {
		return Element{}, errWire
	}
	return e, nil
}

func (d *decoder) received(limit int) []Element {
	d.expect(receiveResult, 0, 0, pofUniformCollection, pofBinary)
	n := d.topicSize(limit)
	rows := make([]Element, 0, min(n, 256))
	last := make(map[int32]Position)
	for range n {
		e, err := pageElement(d.readBlob())
		prev, ok := last[e.Channel]
		if err != nil || ok && !prev.before(e.Position) {
			d.err = errWire
			return nil
		}
		last[e.Channel] = e.Position
		rows = append(rows, e)
	}
	d.expect(2)
	if d.topicEnum(receiveStatus) != "Success" {
		d.err = errWire
	}
	d.expect(3)
	if d.position() != (Position{Page: -1, Offset: math.MaxInt32}) {
		d.err = errWire
	}
	d.expect(-1)
	return rows
}

func (d *decoder) committed(ch int32, p Position) CommitResult {
	d.expect(pofArray, 2, commitResult, 1, 0)
	if d.topicInt() != ch {
		d.err = errWire
	}
	d.expect(1)
	if d.position() != p {
		d.err = errWire
	}
	d.expect(2)
	status := d.topicEnum(commitStatus)
	d.expect(3)
	exception := d.number(32)
	if status == "Rejected" && exception == 0 {
		// Only skip the bounded, cause-free PortableException from the
		// server. A malformed rejection cannot settle a mutation.
		d.expect(0, 0, pofString)
		d.readBlob()
		d.expect(1, pofString)
		d.readBlob()
		d.expect(2, pofUniformCollection, pofString)
		for range d.topicSize(1024) {
			d.readBlob()
		}
		d.expect(3, pofNull, -1)
	} else if exception != pofNull {
		d.err = errWire
	}
	d.expect(-1)
	switch status {
	case "Committed", "AlreadyCommitted", "Unowned", "NothingToCommit", "Rejected":
	default:
		d.err = errWire
	}
	return CommitResult{Status: status, Head: d.position()}
}

func (d *decoder) channels(uniform bool) []int32 {
	if !uniform {
		d.expect(pofCollection)
	}
	size := d.topicSize(maxTopicBatch)
	result := make([]int32, 0, min(size, 256))
	for i := 0; i < size && d.err == nil; i++ {
		var ch int32
		if uniform {
			ch = int32(d.number(32))
		} else {
			ch = d.topicInt()
		}
		if ch < 0 || i > 0 && result[i-1] >= ch {
			d.err = errWire
		}
		result = append(result, ch)
	}
	return result
}
