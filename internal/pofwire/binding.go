/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package pofwire defines the data shared by the POF writer and bindings.
// Bindings describe one level at a time so the writer can apply a single
// budget across nested values. Keep concrete controls outside this package.
package pofwire

// Encoder binds a concrete client control to a version-zero Java type.
// Fields are indexed consecutively from zero. A zero Object is unsupported.
type Encoder interface {
	POFControl() Object
}

type Object struct {
	ID     int32
	Fields []any
}

func New(id int32, fields ...any) Object { return Object{ID: id, Fields: fields} }

// Child requires a supported nested control, never a JSON alias or operand.
type Child struct{ Value any }

func Nested(value any) Child { return Child{value} }

// Array is Java Object[], distinct from a collection of boxed operands.
type Array []Child

// KeySet captures the exact identities accepted by one query encoder.
// JSON uses normalized tokens. POF keeps complete canonical key frames.
type KeySet map[string]struct{}

type Keys struct {
	Values []any
	Seen   KeySet
}

// Anchor uses the same canonical POF root as a standalone cache key.
type Anchor struct{ Key any }

// These primitive properties omit defaults, unlike boxed writeObject operands.
type PrimitiveBool bool
type PrimitiveChar rune
type PrimitiveInt int32
type PrimitiveLong int64

// Omit reserves an unused property index. A nil field is a boxed null.
type Omit struct{}

// Children preserves constructor order and defers recursive encoding.
func Children[T any](children []T) Array {
	a := make(Array, len(children))
	for i, c := range children {
		a[i] = Nested(c)
	}
	return a
}

// Frozen holds one complete, previously encoded predicate root (no external
// marker). It can be nested in a listener or key restriction without reading
// the caller's original predicate again.
type Frozen string

func (f Frozen) FrozenPredicate() Frozen { return f }

// Operand embeds application data rather than another built-in control.
type Operand struct {
	Value       any
	Versionable bool
}

type Entry struct{ Key, Value any }
type Entries struct {
	Pairs       []Entry
	Versionable bool
}

// PriorityTask describes the inherited AbstractPriorityTask properties.
// The concrete delegate follows at position 10.
func PriorityTask(id int32, execution, request, priority int64, delegate any) Object {
	if !ValidPriority(execution, request, priority) || delegate == nil {
		return Object{}
	}
	fields := make([]any, 11)
	fields[0] = int32(priority)
	fields[1] = PrimitiveLong(execution)
	fields[2] = PrimitiveLong(request)
	for i := 3; i < 10; i++ {
		fields[i] = Omit{}
	}
	fields[10] = Nested(delegate)
	return New(id, fields...)
}

// ValidPriority matches the setters on Java AbstractPriorityTask.
func ValidPriority(execution, request, priority int64) bool {
	return execution >= -1 && request >= -1 && priority >= 0 && priority <= 2
}

// FrozenOperand is a validated proposal serialized by the session's data
// codec. Its bytes exclude the external framing marker.
type FrozenOperand string
