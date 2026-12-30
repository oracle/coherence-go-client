/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import "fmt"

const (
	tIdentity      = -31
	tReference     = -32
	identityMarker = 0x5e // packed T_IDENTITY
)

// EncodeGraph encodes a graph of application records with Java POF reference
// tracking. Use *UserType for every record, including fields that share a
// record or point back to an ancestor. Distinct pointers stay distinct even
// when their fields are equal. The identity table belongs to this frame.
// Use only when the receiving POF context supports references.
func EncodeGraph(root *UserType) (RawValue, error) {
	if root == nil {
		return RawValue{}, fmt.Errorf("%w: missing graph root", errInvalid)
	}
	w := writer{unbound: true, identities: make(map[*UserType]int32), budget: budget{remaining: maxItems}}
	if err := w.value(root, 0); err != nil {
		return RawValue{}, err
	}
	return RawValue{frame: append([]byte{fmtExt}, w.data...)}, nil
}

// DecodeGraph reads a reference-enabled application record as data without
// consulting a registry. Shared records and cycles use the same *UserType
// within this result. A later call creates an independent graph.
func DecodeGraph(frame RawValue) (*UserType, error) {
	v, err := readGraph(frame.frame, false)
	if err != nil {
		return nil, err
	}
	root, ok := v.(*UserType)
	if !ok || root == nil {
		return nil, errInvalid
	}
	return root, nil
}

func readGraph(frame []byte, validate bool) (any, error) {
	if len(frame) < 2 || frame[0] != fmtExt || frame[1] != identityMarker {
		return nil, fmt.Errorf("%w: expected an identity-wrapped record", ErrUnsupported)
	}
	// Java numbers identities consecutively from one. Reserve slot zero.
	r := reader{data: frame[1:], validateOnly: validate, unbound: true, identities: []*UserType{nil}}
	return r.root()
}

func (w *writer) graphRecord(v *UserType, depth int) error {
	if w.identities == nil {
		return fmt.Errorf("%w: record references require EncodeGraph", ErrUnsupported)
	}
	if v == nil {
		w.packed(vNull)
		return nil
	}
	if id, seen := w.identities[v]; seen {
		w.packed(tReference)
		w.packed(int64(id))
		return nil
	}
	id := int32(len(w.identities) + 1)
	w.identities[v] = id
	w.packed(tIdentity)
	w.packed(int64(id))
	return w.userType(*v, depth, 0)
}

func (r *reader) graphRecord(tag int32, depth int) (any, error) {
	if r.identities == nil {
		return nil, &UnsupportedTypeError{tag}
	}
	id, err := r.int32()
	if err != nil {
		return nil, err
	}
	if tag == tReference {
		if id <= 0 || int(id) >= len(r.identities) {
			return nil, fmt.Errorf("%w: unknown reference %d", errInvalid, id)
		}
		return r.identities[id], nil
	}
	if int(id) != len(r.identities) {
		return nil, fmt.Errorf("%w: unexpected identity %d", errInvalid, id)
	}
	typ, err := r.int32()
	if err != nil {
		return nil, err
	}
	if typ < 1000 {
		return nil, fmt.Errorf("%w: identity requires an application record", ErrUnsupported)
	}
	// Register before reading children so they can reference this record.
	// Validation only needs the number of prior declarations.
	var node *UserType
	if !r.validateOnly {
		node = new(UserType)
	}
	r.identities = append(r.identities, node)
	value, err := r.object(typ, depth)
	if err != nil || r.validateOnly {
		return nil, err
	}
	*node = value.(UserType)
	return node, nil
}
