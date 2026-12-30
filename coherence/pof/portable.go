/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
)

// PortableState carries the received versions and opaque data for every
// class in a Java PortableTypeSerializer record. Embed it by value in the
// base struct. Copy the whole value when editing a record.
type PortableState struct {
	schema *portableSchema
	levels map[int32]Evolution
}

// DataVersion returns the incoming version of the most derived class.
func (s PortableState) DataVersion() int32 {
	if s.schema == nil {
		return 0
	}
	return s.DataVersionFor(s.schema.id)
}

// DataVersionFor returns a class's received version, including unknown
// classes. It returns zero for an absent class or a newly constructed value.
func (s PortableState) DataVersionFor(id int32) int32 {
	return s.levels[id].dataVersion
}

// PortableField maps an exported field on one class to its Java property
// index. Boxed selects writeObject instead of a primitive or String writer.
// Use a pointer for a nullable boxed value or nullable String.
type PortableField struct {
	Index int32
	Name  string
	Boxed bool
}

type portableSchema struct {
	id     int32
	typ    reflect.Type
	levels map[int32]portableLevel
}

type portableLevel struct {
	version, last int32
	fields        []PortableField
}

// RegisterPortable registers one level of a Java PortableTypeSerializer
// hierarchy. The first field embeds PortableState or a previously registered
// base struct. Declare all remaining fields in increasing property order.
// Different levels can reuse indexes. Use bool, int32, int64, string or
// *string for unboxed fields. Register nested record types before use.
func RegisterPortable[T any](registry *Registry, id, version int32, fields ...PortableField) error {
	typ := reflect.TypeFor[T]()
	if registry == nil || id < 1000 || id == math.MaxInt32 || version < 0 ||
		typ.Kind() != reflect.Struct || typ.NumField() != len(fields)+1 ||
		!typ.Field(0).Anonymous || !typ.Field(0).IsExported() {
		return fmt.Errorf("%w: invalid portable registration for %v (type %d)", errInvalid, typ, id)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	schema := &portableSchema{id: id, typ: typ, levels: make(map[int32]portableLevel)}
	base := typ.Field(0).Type
	if base != reflect.TypeFor[PortableState]() {
		parent := registry.byType[base].portable
		if parent == nil {
			return fmt.Errorf("%w: register portable base %v before %v", errInvalid, base, typ)
		}
		maps.Copy(schema.levels, parent.levels)
	}
	last := int32(-1)
	names := make(map[string]bool, len(fields))
	for _, f := range fields {
		sf, found := typ.FieldByName(f.Name)
		_, inherited := base.FieldByName(f.Name)
		if !found || !sf.IsExported() || len(sf.Index) != 1 || sf.Anonymous ||
			inherited || names[f.Name] || f.Index <= last || f.Index == math.MaxInt32 {
			return fmt.Errorf("%w: invalid portable field %v.%s at %d", errInvalid, typ, f.Name, f.Index)
		}
		if !registry.portableType(sf.Type, f.Boxed) {
			return fmt.Errorf("%w: portable field %v.%s of type %v", ErrUnsupported, typ, f.Name, sf.Type)
		}
		last, names[f.Name] = f.Index, true
	}
	schema.levels[id] = portableLevel{version, last, slices.Clone(fields)}
	return registry.add(registration{id: id, typ: typ, version: version, portable: schema})
}

func (registry *Registry) portableType(typ reflect.Type, boxed bool) bool {
	if !boxed {
		switch reflect.Zero(typ).Interface().(type) {
		case bool, int32, int64, string, *string:
			return true
		}
		return false
	}
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if _, ok := registry.byType[typ]; ok {
		return true
	}
	switch reflect.Zero(typ).Interface().(type) {
	case bool, int16, int32, int64, float32, float64, string, Octet, Binary, Character,
		BigInteger, BigDecimal, Date, Time, Timestamp, YearMonthInterval, TimeInterval, DayTimeInterval,
		[]byte, []bool, []uint16, []int16, []int32, []int64, []float32, []float64, []any,
		Map, ObjectArray, SparseArray, UniformArray, UniformMap, UniformCollection:
		return true
	}
	return false
}

// The outer properties are class IDs, each followed by a nested POF
// record of the same type. Reading these as ordinary application records
// would recursively invoke the leaf reader and materialize unknown levels.
func (r *reader) portableLevels(obj *object, schema *portableSchema, depth int) error {
	if obj.version != 0 {
		return fmt.Errorf("%w: portable envelope version must be zero", errInvalid)
	}
	prev := int32(-1)
	found := false
	for {
		id, err := r.int32()
		if err != nil {
			return err
		}
		if id == -1 {
			if !found {
				return fmt.Errorf("%w: missing portable leaf %d", errInvalid, obj.typeID)
			}
			return nil
		}
		if id < 1000 || id <= prev || id == math.MaxInt32 {
			return fmt.Errorf("%w: invalid portable level index %d", errInvalid, id)
		}
		if depth+1 >= maxDepth || r.consume(1) != nil {
			return errLimit
		}
		nested, err := r.int32()
		if err != nil || nested != id {
			return fmt.Errorf("%w: mismatched portable level %d", errInvalid, id)
		}
		version, err := r.int32()
		if err != nil || version < 0 {
			return fmt.Errorf("%w: invalid portable level version", errInvalid)
		}
		level, known := schema.levels[id]
		if !known {
			if _, registered := r.codec.byID[id]; registered {
				return fmt.Errorf("%w: unrelated registered level %d", errInvalid, id)
			}
			// Retain every property of this class, sharing the enclosing budget.
			level.last = -1
		}
		item := object{typeID: id, version: version, evolution: Evolution{
			typeID: id, version: level.version, dataVersion: version, lastIndex: level.last,
		}}
		if err = r.properties(&item, depth+1); err != nil {
			return err
		}
		obj.fields = append(obj.fields, property{id, item})
		found = found || id == obj.typeID
		prev = id
	}
}

func (s *portableSchema) decode(obj object) (any, error) {
	v := reflect.New(s.typ).Elem()
	state := PortableState{schema: s, levels: make(map[int32]Evolution, len(obj.fields))}
	for _, entry := range obj.fields {
		item := entry.value.(object)
		state.levels[item.typeID] = item.evolution
		fields := s.levels[item.typeID].fields
		for _, p := range item.fields {
			for len(fields) > 0 && fields[0].Index < p.index {
				fields = fields[1:]
			}
			if len(fields) == 0 || fields[0].Index != p.index {
				return nil, fmt.Errorf("%w: undeclared property %d in portable level %d", errInvalid, p.index, item.typeID)
			}
			field := fields[0]
			if err := setPortableField(v.FieldByName(field.Name), p.value, field.Boxed); err != nil {
				return nil, fmt.Errorf("POF level %d property %d: %w", item.typeID, p.index, err)
			}
		}
	}
	v.FieldByName("PortableState").Set(reflect.ValueOf(state))
	return v.Interface(), nil
}

func setPortableField(dst reflect.Value, value any, boxed bool) error {
	if value == nil {
		if dst.Kind() != reflect.Pointer {
			return fmt.Errorf("%w: null for %v", errInvalid, dst.Type())
		}
		return nil
	}
	if dst.Kind() == reflect.Pointer {
		dst.Set(reflect.New(dst.Type().Elem()))
		dst = dst.Elem()
	}
	if c, ok := value.(Compact); ok {
		value = c.Value
		if n, ok := value.(int32); ok && !boxed && dst.Kind() == reflect.Int64 {
			value = int64(n)
		}
	}
	if reflect.TypeOf(value) != dst.Type() {
		return fmt.Errorf("%w: decoded %T, expected %v", errInvalid, value, dst.Type())
	}
	dst.Set(reflect.ValueOf(value))
	return nil
}

func (w *writer) portable(reg registration, v reflect.Value, depth int, declared UniformType) error {
	state := v.FieldByName("PortableState").Interface().(PortableState)
	if state.schema != nil && state.schema != reg.portable {
		return fmt.Errorf("%w: portable state belongs to a different registration", errInvalid)
	}
	obj := object{typeID: reg.id}
	for id, level := range reg.portable.levels {
		e := state.levels[id]
		out := Writer{obj: object{typeID: id, version: max(level.version, e.dataVersion), evolution: e}}
		for _, f := range level.fields {
			field := v.FieldByName(f.Name)
			var value any
			if f.Boxed && field.Kind() == reflect.Pointer {
				if !field.IsNil() {
					value = field.Elem().Interface()
				}
			} else {
				value = field.Interface()
			}
			out.write(f.Index, value, f.Boxed)
			if out.err != nil {
				return out.err
			}
		}
		obj.fields = append(obj.fields, property{id, out.obj})
	}
	for id, e := range state.levels {
		if _, known := reg.portable.levels[id]; known {
			continue
		}
		if _, registered := w.codec.byID[id]; registered {
			return fmt.Errorf("%w: unrelated registered level %d", errInvalid, id)
		}
		obj.fields = append(obj.fields, property{id, object{typeID: id, version: e.dataVersion, evolution: e}})
	}
	// Wire order is independent of the inheritance order.
	slices.SortFunc(obj.fields, func(a, b property) int { return int(a.index) - int(b.index) })
	return w.record(obj, depth, declared)
}
