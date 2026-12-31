/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"

// Type IDs and inherited property positions come from coherence-pof-config.xml.
// writeObject preserves boxed width, null, false and zero even at property 1.
func (*alwaysFilter) POFControl() ctl.Object  { return ctl.New(61) }
func (*neverFilter) POFControl() ctl.Object   { return ctl.New(80) }
func (*presentFilter) POFControl() ctl.Object { return ctl.New(84) }
func (f *equalsFilter[V]) POFControl() ctl.Object {
	return ctl.New(68, ctl.Nested(f.Extractor), f.Value)
}
func (f *notEqualsFilter[V]) POFControl() ctl.Object {
	return ctl.New(81, ctl.Nested(f.Extractor), f.Value)
}
func (f *greaterFilter[V]) POFControl() ctl.Object {
	return ctl.New(70, ctl.Nested(f.Extractor), f.Value)
}
func (f *greaterEqualsFilter[V]) POFControl() ctl.Object {
	return ctl.New(69, ctl.Nested(f.Extractor), f.Value)
}
func (f *lessFilter[V]) POFControl() ctl.Object { return ctl.New(76, ctl.Nested(f.Extractor), f.Value) }
func (f *lessEqualsFilter[V]) POFControl() ctl.Object {
	return ctl.New(75, ctl.Nested(f.Extractor), f.Value)
}
func (f *isNilFilter[V]) POFControl() ctl.Object    { return ctl.New(74, ctl.Nested(f.Extractor), nil) }
func (f *isNotNilFilter[V]) POFControl() ctl.Object { return ctl.New(73, ctl.Nested(f.Extractor), nil) }
func (f *containsFilter[V]) POFControl() ctl.Object {
	return ctl.New(67, ctl.Nested(f.Extractor), f.Value)
}
func (f *containsAllFilter[V]) POFControl() ctl.Object {
	return f.collectionControl(65)
}
func (f *containsAnyFilter[V]) POFControl() ctl.Object {
	return f.collectionControl(66)
}
func (f *likeFilter[V]) POFControl() ctl.Object {
	if !f.EscapeChar.valid() {
		return ctl.Object{}
	}
	return ctl.New(77, ctl.Nested(f.Extractor), f.Value, ctl.PrimitiveBool(f.IgnoreCase), ctl.PrimitiveChar(f.EscapeChar))
}
func (f *regExFilter[T, E]) POFControl() ctl.Object {
	return ctl.New(201, ctl.Nested(f.Extractor), f.Value)
}
func (f *inFilter[V]) POFControl() ctl.Object {
	return f.collectionControl(71)
}

// The operands are always a collection, even when matching a Java Object[].
func (f *comparisonFilterValues[V]) collectionControl(id int32) ctl.Object {
	values := make([]any, len(f.Value))
	for i, v := range f.Value {
		values[i] = v
	}
	return ctl.New(id, ctl.Nested(f.Extractor), values)
}

func (f *keyAssociatedFilter) POFControl() ctl.Object {
	if !f.valid() {
		return ctl.Object{}
	}
	return ctl.New(200, ctl.Nested(f.Filter), ctl.Anchor{Key: f.HostKey})
}

func (f *inKeySetFilter) POFControl() ctl.Object {
	return ctl.New(72, ctl.Nested(f.Filter), ctl.Keys{Values: f.Keys, Seen: f.seen})
}
func (f *allFilter) POFControl() ctl.Object {
	if f.and {
		return ctl.New(62, ctl.Children(f.Filters))
	}
	return ctl.New(60, ctl.Children(f.Filters))
}
func (f *anyFilter) POFControl() ctl.Object        { return ctl.New(63, ctl.Children(f.Filters)) }
func (f *orFilter) POFControl() ctl.Object         { return ctl.New(83, ctl.Children(f.Filters)) }
func (f *xorFilter) POFControl() ctl.Object        { return ctl.New(86, ctl.Children(f.Filters)) }
func (f *notFilter) POFControl() ctl.Object        { return ctl.New(82, ctl.Nested(f.Filter)) }
func (f *betweenFilter[V]) POFControl() ctl.Object { return ctl.New(64, ctl.Children(f.Filters)) }

// POFControl retains an explicitly absent predicate, distinct from Always.
func (f MapEventFilter) POFControl() ctl.Object {
	if f.singleFilterHolder == nil || f.Mask <= 0 || f.Mask&^0x3f != 0 {
		return ctl.Object{}
	}
	var predicate any
	if f.Filter != nil {
		predicate = ctl.Nested(f.Filter)
	}
	return ctl.New(79, int32(f.Mask), predicate)
}
