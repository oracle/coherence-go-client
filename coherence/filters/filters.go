/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"unicode/utf8"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

const (
	filterPackage = "util.filter."

	allFilterType           = filterPackage + "AllFilter"
	alwaysFilterType        = filterPackage + "AlwaysFilter"
	andFilterType           = filterPackage + "AndFilter"
	anyFilterType           = filterPackage + "AnyFilter"
	betweenFilterType       = filterPackage + "BetweenFilter"
	containsAllFilterType   = filterPackage + "ContainsAllFilter"
	containsAnyFilterType   = filterPackage + "ContainsAnyFilter"
	containsFilterType      = filterPackage + "ContainsFilter"
	equalsFilterType        = filterPackage + "EqualsFilter"
	greaterEqualsFilterType = filterPackage + "GreaterEqualsFilter"
	greaterFilterType       = filterPackage + "GreaterFilter"
	inFilterType            = filterPackage + "InFilter"
	inKeySetFilterType      = filterPackage + "InKeySetFilter"
	isNilFilterType         = filterPackage + "IsNullFilter"
	isNotNilFilterType      = filterPackage + "IsNotNullFilter"
	keyAssociatedFilterType = filterPackage + "KeyAssociatedFilter"
	lessEqualsFilterType    = filterPackage + "LessEqualsFilter"
	lessFilterType          = filterPackage + "LessFilter"
	likeFilterType          = filterPackage + "LikeFilter"
	mapEventFilterType      = filterPackage + "MapEventFilter"
	neverFilterType         = filterPackage + "NeverFilter"
	notEqualsFilterType     = filterPackage + "NotEqualsFilter"
	notFilterType           = filterPackage + "NotFilter"
	orFilterType            = filterPackage + "OrFilter"
	presentFilterType       = filterPackage + "PresentFilter"
	regexFilterType         = filterPackage + "RegexFilter"
	xorFilterType           = filterPackage + "XorFilter"
)

// Filter defines the common operations on filters. All, Any, In,
// ContainsAll and ContainsAny copy their input lists. They share the
// elements, so finish configuring nested objects before use.
type Filter interface {
	// And returns a composed filter that represents a short-circuiting logical
	// AND of this filter and another.  When evaluating the composed
	// filter, if this filter is false, then the other
	// filter is not evaluated.
	// The returned filter can be used for further composition.
	And(other Filter) Filter

	// Or returns a composed predicate that represents a short-circuiting logical
	// OR of this predicate and another.  When evaluating the composed
	// predicate, if this predicate is true, then the other
	// predicate is not evaluated.
	// The returned filter can be used for further composition.
	Or(other Filter) Filter

	// Xor Returns a composed predicate that represents a logical XOR of this
	// predicate and another.
	// The returned filter can be used for further composition.
	Xor(other Filter) Filter

	// AssociatedWith limits a keys, entries or values query to the partition
	// of an anchor key. The anchor need not exist. Use only at the root.
	AssociatedWith(key any) Filter
}

// Between selects values in the inclusive range [from, to].
func Between[V comparable](extractor extractors.ValueExtractor[any, V], from, to V) Filter {
	return BetweenWithBounds(extractor, from, to, true, true)
}

// BetweenExclusive selects values strictly greater than from and less than to.
func BetweenExclusive[V comparable](extractor extractors.ValueExtractor[any, V], from, to V) Filter {
	return BetweenWithBounds(extractor, from, to, false, false)
}

// BetweenWithBounds selects each endpoint independently. For example,
// BetweenWithBounds(age, 18, 21, true, false) selects 18 <= age < 21.
func BetweenWithBounds[V comparable](extractor extractors.ValueExtractor[any, V], from, to V, includeFrom, includeTo bool) Filter {
	lower, upper := Greater[V], Less[V]
	if includeFrom {
		lower = GreaterEqual[V]
	}
	if includeTo {
		upper = LessEqual[V]
	}
	f := &betweenFilter[V]{}
	f.arrayOfFilters = newArrayOfFiltersHolder(betweenFilterType, []Filter{lower(extractor, from), upper(extractor, to)}, f)
	return f
}

// Contains creates a Filter that tests a collection or array value returned from
// a method invocation based on the given property for containment of a
// given value.
func Contains[V any](extractor extractors.ValueExtractor[any, V], value V) Filter {
	return newContainsFilter[V](extractor, value)
}

// ContainsAll creates a filter that tests a collection or array value returned from
// a method invocation based on the given property for containment of
// all the given values.
func ContainsAll[V any](extractor extractors.ValueExtractor[any, V], values ...V) Filter {
	return newContainsAllFilter[V](extractor, values)
}

// ContainsAny creates a filter that tests a collection or array value returned from
// a method invocation based on the given property for containment of
// the given values. Byte operands form a collection of JSON numbers.
func ContainsAny[V any](extractor extractors.ValueExtractor[any, V], values ...V) Filter {
	return newContainsAnyFilter[V](extractor, values...)
}

// Equal creates a Filter that compares the result of a method invocation with a value
// for equality.
func Equal[V any](extractor extractors.ValueExtractor[any, V], value V) Filter {
	return newEqualsFilter[V](extractor, value)
}

// Greater creates a Filter that checks if the result of a method invocation is greater
// than the specified value. If either result of a method invocation or a value to
// compare are equal to nil, the evaluation yields false.
func Greater[V any](extractor extractors.ValueExtractor[any, V], value V) Filter {
	return newGreaterFilter[V](extractor, value)
}

// GreaterEqual creates a Filter that checks if the result of a method invocation is greater
// or equal to the specified value. If either result of a method invocation or a value to
// compare are equal to nil, the evaluation yields false.
func GreaterEqual[V any](extractor extractors.ValueExtractor[any, V], value V) Filter {
	return newGreaterEqualsFilter[V](extractor, value)
}

// In creates a Filter which checks whether the result of a method invocation based on
// the given property belongs to a predefined set of values.
func In[V any](extractor extractors.ValueExtractor[any, V], values []V) Filter {
	return newInFilter[V](extractor, values)
}

// Like creates a filter that compares the result of a method invocation based on the provided
// property with a value for pattern match. A pattern can include regular characters
// and wildcard characters '_' and '%'. Like disables escaping, so '0' is
// an ordinary digit. Use LikeWithEscape to choose an escape character.
//
// During pattern matching, regular characters must exactly match the
// characters in an evaluated string. Wildcard character '_' (underscore) can
// be matched with any single character, and wildcard character '%' can be
// matched with any string fragment of zero or more characters.
func Like(extractor extractors.ValueExtractor[any, string], pattern string, ignoreCase bool) Filter {
	return newLikeFilter(extractor, pattern, ignoreCase)
}

// LikeWithEscape is Like with an explicit escape character for literal '%' and
// '_'. Use zero for no escape. A Java char must fit in one non-surrogate UTF-16
// code unit. Invalid escapes fail during request serialization.
func LikeWithEscape(extractor extractors.ValueExtractor[any, string], pattern string, escape rune, ignoreCase bool) Filter {
	f := newLikeFilter(extractor, pattern, ignoreCase)
	f.EscapeChar = escapeChar(escape)
	return f
}

// IsNil creates a Filter which compares the result of a method invocation with nil.
func IsNil[V any](extractor extractors.ValueExtractor[any, V]) Filter {
	return newIsNilFilter(extractor)
}

// IsNotNil creates a Filter which tests the result of a method invocation for inequality to nil.
func IsNotNil[V any](extractor extractors.ValueExtractor[any, V]) Filter {
	return newIsNotNilFilter(extractor)
}

// Less creates a Filter compares the result of a method invocation with a value for
// "Less" condition. In a case when either result of a method
// invocation or a value to compare are equal to nil, the evaluation
// yields false.
func Less[V comparable](extractor extractors.ValueExtractor[any, V], value V) Filter {
	return newLessFilter[V](extractor, value)
}

// LessEqual creates a Filter compares the result of a method invocation with a value for
// "Less or Equals" condition. In a case when either result of a method
// invocation or a value to compare are equal to nil, the evaluation
// yields false.
func LessEqual[V comparable](extractor extractors.ValueExtractor[any, V], value V) Filter {
	return newLessEqualsFilter[V](extractor, value)
}

// Never creates a Filter always evaluates to false.
func Never() Filter {
	return newNeverFilter()
}

// Not returns a filter that negates the results of the passed filter.
func Not(filter Filter) Filter {
	return newNotFilter(filter)
}

// NotEqual creates a Filter compares the result of a method invocation with a value for inequality.
func NotEqual[V any](extractor extractors.ValueExtractor[any, V], value V) Filter {
	return newNotEqualsFilter[V](extractor, value)
}

// Or creates a Filter evaluates the logical 'and' of the the two filters.
func Or(left Filter, right Filter) Filter {
	return newOrFilter(left, right)
}

// Present creates a Filter returns true for entries that currently exist in a NamedMap.
// This Filter is intended to be used solely in combination with a ConditionalProcessor.
func Present() Filter {
	return newPresentFilter()
}

// Regex creates a Filter that uses the regular expression pattern match defined by the
// Java's String.matches(String) contract.
func Regex(extractor extractors.ValueExtractor[any, string], pattern string) Filter {
	return newRegExFilter[any, string](extractor, pattern)
}

// Xor creates a  Filter evaluates the logical 'xor' of the two filters.
func Xor(left Filter, right Filter) Filter {
	return newXorFilter(left, right)
}

type allFilter struct {
	*arrayOfFilters
	and bool
}

// All returns a Filter that is the logical "and" of all the specified filters.
// With no children All matches every entry, including for bulk mutations.
// Use Never when an empty application selection must match nothing.
func All(filters ...Filter) Filter {
	if len(filters) == 0 {
		return Always()
	}
	af := &allFilter{}
	af.arrayOfFilters = newArrayOfFiltersHolder(allFilterType, filters, af)

	return af
}

type alwaysFilter struct {
	*arrayOfFilters
}

func (af alwaysFilter) String() string {
	return "AlwaysFilter"
}

// Always returns a Filter that always evaluates to true.
func Always() Filter {
	af := &alwaysFilter{}
	af.arrayOfFilters = newArrayOfFiltersHolder(alwaysFilterType, []Filter{}, af)

	return af
}

type neverFilter struct {
	*arrayOfFilters
}

func newNeverFilter() *neverFilter {
	nf := &neverFilter{}
	nf.arrayOfFilters = newArrayOfFiltersHolder(neverFilterType, []Filter{}, nf)

	return nf
}

// And filter evaluates the logical 'and' of the two filters.
// When evaluating the composed filter, if the 'left' filter is false, then the other
// filter is not evaluated. The returned filter can be used for further composition.
func And(left Filter, right Filter) Filter {
	af := &allFilter{and: true}
	af.arrayOfFilters = newArrayOfFiltersHolder(andFilterType, []Filter{left, right}, af)

	return af
}

type anyFilter struct {
	*arrayOfFilters
}

// Any returns the logical "or" of a filter array.
// With no children Any matches no entries.
// When evaluating the composed filter, if any of the specified filters
// evaluates to true, then the other filters are not evaluated.
// The returned filter can be used for further composition.
func Any(filters ...Filter) Filter {
	if len(filters) == 0 {
		return Never()
	}
	af := &anyFilter{}
	af.arrayOfFilters = newArrayOfFiltersHolder(anyFilterType, filters, af)

	return af
}

// ArrayOfFilters represents a base structure for an array of Filters.
type arrayOfFilters struct {
	Type     string   `json:"@class,omitempty"`
	Filters  []Filter `json:"filters,omitempty"`
	delegate Filter
}

func newArrayOfFiltersHolder(typeName string, filters []Filter, delegate Filter) *arrayOfFilters {
	af := &arrayOfFilters{
		Type:     typeName,
		Filters:  slices.Clone(filters),
		delegate: delegate,
	}

	return af
}

// And returns a composed filter that represents a short-circuiting logical
// AND of this filter and another.  When evaluating the composed filter, if
// this filter is false, then the other filter is not evaluated.
func (af *arrayOfFilters) And(other Filter) Filter {
	return And(af.delegate, other)
}

// Or returns a composed predicate that represents a short-circuiting logical
// OR of this predicate and another.  When evaluating the composed predicate, if
// this predicate is true, then the other predicate is not evaluated.
func (af *arrayOfFilters) Or(other Filter) Filter {
	return Or(af.delegate, other)
}

// Xor returns a composed predicate that represents a logical XOR of this
// predicate and the other predicate.
func (af *arrayOfFilters) Xor(other Filter) Filter {
	return newXorFilter(af.delegate, other)
}

// AssociatedWith returns a key associated filter based on this filter and a specified key.
func (af *arrayOfFilters) AssociatedWith(key any) Filter {
	return newKeyAssociatedFilter(af.delegate, key)
}

type xorFilter struct {
	*arrayOfFilters
}

func newXorFilter(left Filter, right Filter) *xorFilter {
	af := &xorFilter{}
	af.arrayOfFilters = newArrayOfFiltersHolder(xorFilterType, []Filter{left, right}, af)

	return af
}

type containsAnyFilter[V any] struct {
	*comparisonFilterValues[V]
}

// newEqualsFilter extracts a value for a Filter.
func newContainsAnyFilter[V any](extractor extractors.ValueExtractor[any, V], values ...V) *containsAnyFilter[V] {
	ef := &containsAnyFilter[V]{}
	ef.comparisonFilterValues = newComparisonFilterValues[V](containsAnyFilterType, extractor, values, ef)

	return ef
}

type containsFilter[V any] struct {
	*comparisonFilter[V]
}

// newContainsFilter returns a filter using contains
func newContainsFilter[V any](extractor extractors.ValueExtractor[any, V], value V) *containsFilter[V] {
	ef := &containsFilter[V]{}
	ef.comparisonFilter = newComparisonFilter[V](containsFilterType, extractor, value, ef)

	return ef
}

// AssociatedWith returns a key associated filter based on this filter and a specified key.
func (ef *extractorFilter[T, E]) AssociatedWith(key any) Filter {
	return newKeyAssociatedFilter(ef.delegate, key)
}

func newKeyAssociatedFilter(fltr Filter, key any) *keyAssociatedFilter {
	kaf := &keyAssociatedFilter{HostKey: key}
	kaf.singleFilterHolder = newSingleFilterHolder(keyAssociatedFilterType, fltr, kaf)

	return kaf
}

type betweenFilter[V comparable] struct {
	*arrayOfFilters
	PreserveOrder bool `json:"preserveOrder"`
}

type comparisonFilter[V any] struct {
	*extractorFilter[any, V]
	Value    V `json:"value"`
	delegate Filter
}

type comparisonFilterNil[V any] struct {
	*extractorFilter[any, V]
	Value    V `json:"value,omitempty"`
	delegate Filter
}

// A membership operand is a Java collection, including when V is a byte.
// Encode each byte separately to avoid encoding/json's binary slice rule.
// A binary element inside a collection still uses its ordinary encoding.
type membership[V any] []V

func (values membership[V]) MarshalJSON() ([]byte, error) {
	if reflect.TypeFor[V]().Kind() != reflect.Uint8 {
		return json.Marshal([]V(values))
	}
	items := make([]*V, len(values))
	for i := range values {
		items[i] = &values[i]
	}
	return json.Marshal(items)
}

type comparisonFilterValues[V any] struct {
	*extractorFilter[any, V]
	Value    membership[V] `json:"value"`
	delegate Filter
}

func newComparisonFilter[V any](typeName string, extractor extractors.ValueExtractor[any, V], value V, delegate Filter) *comparisonFilter[V] {
	compFilter := &comparisonFilter[V]{Value: value, delegate: delegate}
	compFilter.extractorFilter = newExtractorFilter[any, V](typeName, extractor, delegate)
	return compFilter
}

func newComparisonFilterNil[V any](typeName string, extractor extractors.ValueExtractor[any, V], value V, delegate Filter) *comparisonFilterNil[V] {
	compFilter := &comparisonFilterNil[V]{Value: value, delegate: delegate}
	compFilter.extractorFilter = newExtractorFilter[any, V](typeName, extractor, delegate)
	return compFilter
}

func newComparisonFilterValues[V any](typeName string, extractor extractors.ValueExtractor[any, V], values []V, delegate Filter) *comparisonFilterValues[V] {
	compFilter := &comparisonFilterValues[V]{Value: slices.Clone(values), delegate: delegate}
	compFilter.extractorFilter = newExtractorFilter[any, V](typeName, extractor, delegate)
	// A Java collection operand must be present even for the empty set.
	if compFilter.Value == nil {
		compFilter.Value = []V{}
	}
	return compFilter
}

type containsAllFilter[V any] struct {
	*comparisonFilterValues[V]
}

func newContainsAllFilter[V any](extractor extractors.ValueExtractor[any, V], values []V) *containsAllFilter[V] {
	ef := &containsAllFilter[V]{}
	ef.comparisonFilterValues = newComparisonFilterValues[V](containsAllFilterType, extractor, values, ef)

	return ef
}

type equalsFilter[V any] struct {
	*comparisonFilter[V]
}

// newEqualsFilter creates a filter that returns `true` if the specified property's value
// matches the specified value.
func newEqualsFilter[V any](extractor extractors.ValueExtractor[any, V], value V) *equalsFilter[V] {
	ef := &equalsFilter[V]{}
	ef.comparisonFilter = newComparisonFilter[V](equalsFilterType, extractor, value, ef)

	return ef
}

type extractorFilter[T, E any] struct {
	Type      string                          `json:"@class,omitempty"`
	Extractor extractors.ValueExtractor[T, E] `json:"extractor,omitempty"`
	delegate  Filter
}

// newExtractorFilter creates a new ExtractorFilter whose Evaluate() method delegates to another filter.
func newExtractorFilter[T, E any](typeName string, extractor extractors.ValueExtractor[T, E], delegate Filter) *extractorFilter[T, E] {
	// Constructors return a filter, so report missing operands at serialization.
	// This also covers embedded comparisons, without changing optional fields
	// elsewhere (for example an absent index comparator).
	if controls.Missing(extractor) {
		extractor = missingExtractor[T, E]{}
	}
	return &extractorFilter[T, E]{Type: typeName, Extractor: extractor, delegate: delegate}
}

// And returns a composed filter that represents a short-circuiting logical
// AND of this filter and another.  When evaluating the composed filter, if
// this filter is false, then the other filter is not evaluated.
func (ef *extractorFilter[T, E]) And(other Filter) Filter {
	return And(ef.delegate, other)
}

// Or returns a composed predicate that represents a short-circuiting logical
// OR of this predicate and another.  When evaluating the composed predicate, if
// this predicate is true, then the other predicate is not evaluated.
func (ef *extractorFilter[T, E]) Or(other Filter) Filter {
	return newOrFilter(ef.delegate, other)
}

// Xor returns a composed predicate that represents a logical XOR of this
// predicate and the other predicate.
func (ef *extractorFilter[T, E]) Xor(other Filter) Filter {
	return newXorFilter(ef.delegate, other)
}

type greaterEqualsFilter[V any] struct {
	*comparisonFilter[V]
}

// newGreaterEqualsFilter extracts a value for a Filter.
func newGreaterEqualsFilter[V any](extractor extractors.ValueExtractor[any, V], value V) *greaterEqualsFilter[V] {
	gef := &greaterEqualsFilter[V]{}
	gef.comparisonFilter = newComparisonFilter[V](greaterEqualsFilterType, extractor, value, gef)

	return gef
}

type greaterFilter[V any] struct {
	*comparisonFilter[V]
}

// newGreaterFilter extracts a value for a Filter.
func newGreaterFilter[V any](extractor extractors.ValueExtractor[any, V], value V) *greaterFilter[V] {
	gf := &greaterFilter[V]{}
	gf.comparisonFilter = newComparisonFilter(greaterFilterType, extractor, value, gf)

	return gf
}

type inFilter[V any] struct {
	*comparisonFilterValues[V]
}

func newInFilter[V any](extractor extractors.ValueExtractor[any, V], values []V) *inFilter[V] {
	ef := &inFilter[V]{}
	ef.comparisonFilterValues = newComparisonFilterValues[V](inFilterType, extractor, values, ef)

	return ef
}

type isNilFilter[V any] struct {
	*comparisonFilterNil[V]
}

func newIsNilFilter[V any](extractor extractors.ValueExtractor[any, V]) *isNilFilter[V] {
	var zeroValue V
	nf := &isNilFilter[V]{}
	nf.comparisonFilterNil = newComparisonFilterNil[V](isNilFilterType, extractor, zeroValue, nf)

	return nf
}

type isNotNilFilter[V any] struct {
	*comparisonFilterNil[V]
}

// newIsNotNilFilter extracts a value for a Filter.
func newIsNotNilFilter[V any](extractor extractors.ValueExtractor[any, V]) *isNotNilFilter[V] {
	var zeroValue V
	nf := &isNotNilFilter[V]{}
	nf.comparisonFilterNil = newComparisonFilterNil[V](isNotNilFilterType, extractor, zeroValue, nf)

	return nf
}

type inKeySetFilter struct {
	*singleFilterHolder
	Keys []any `json:"keys"`
	seen ctl.KeySet
}

// WithQueryKeys returns a request-local copy. The original can be reused
// concurrently without sharing the set of remaining reply keys.
func (f *inKeySetFilter) WithQueryKeys(seen ctl.KeySet) Filter {
	copyFilter := *f
	copyFilter.seen = seen
	return &copyFilter
}

func (f *inKeySetFilter) MarshalJSON() ([]byte, error) {
	seen := jsonkey.Set(f.seen)
	if seen == nil {
		seen = make(jsonkey.Set, len(f.Keys))
	}
	keys := make([]json.RawMessage, len(f.Keys))
	for i, k := range f.Keys {
		raw, err := seen.Add(k)
		if err != nil {
			return nil, err
		}
		keys[i] = raw
	}
	return json.Marshal(struct {
		*singleFilterHolder
		Keys []json.RawMessage `json:"keys"`
	}{f.singleFilterHolder, keys})
}

// InKeySet restricts a query to the supplied keys and the original predicate.
// Use it as the outermost filter. An empty key set matches no entries.
// A priming key listener can use an outer InKeySet with Always.
func InKeySet[K comparable](predicate Filter, keys ...K) Filter {
	if predicate == nil {
		predicate = Always()
	}
	f := &inKeySetFilter{Keys: make([]any, len(keys))}
	for i, key := range keys {
		f.Keys[i] = key
	}
	f.singleFilterHolder = newSingleFilterHolder(inKeySetFilterType, predicate, f)
	return f
}

// PrimingKeys returns a copy of the explicit keys when the filter has
// no additional predicate. A priming subscription cannot evaluate one.
func PrimingKeys(f Filter) ([]any, bool) {
	set, ok := f.(*inKeySetFilter)
	if !ok || set == nil {
		return nil, false
	}
	if always, ok := set.Filter.(*alwaysFilter); !ok || always == nil {
		return nil, false
	}
	return append([]any(nil), set.Keys...), true
}

// IsQueryOnly reports whether f contains a restriction that requires
// a top-level backing-map query.
func IsQueryOnly(f Filter) bool {
	return restricted(f, false, 0)
}

// QueryScope checks the position of key restrictions and reports whether
// the query is partition-scoped.
func QueryScope(f Filter) (associated bool, err error) {
	switch v := f.(type) {
	case *partitionedFilter:
		if v.valid() {
			return true, nil
		}
	case *keyAssociatedFilter:
		// The wire encoder also validates the anchor for the selected format.
		if v.valid() {
			return true, nil
		}
	case *inKeySetFilter:
		if !restricted(v.Filter, true, 0) {
			return false, nil
		}
	default:
		if !restricted(f, true, 0) {
			return false, nil
		}
	}
	return false, fmt.Errorf("key restrictions require one outermost selector with a value predicate and valid keys")
}

// A listener can have an event selector at its root. A partition-scoped
// predicate must contain neither an event selector nor another restriction.
func restricted(f Filter, event bool, depth int) bool {
	if depth >= 64 {
		return true
	}
	// A listener may omit its top-level predicate. A missing child is
	// never a valid restriction, including a typed nil interface.
	if controls.Missing(f) {
		return event || depth > 0
	}
	switch v := f.(type) {
	case eventSelector:
		return event || depth > 0 || !v.validEvent()
	case *inKeySetFilter, *keyAssociatedFilter, *partitionedFilter:
		return true
	case *priorityFilter:
		return restricted(v.Filter, true, depth+1)
	case *notFilter:
		return restricted(v.Filter, event, depth+1)
	case interface{ predicates() []Filter }:
		for _, part := range v.predicates() {
			if restricted(part, event, depth+1) {
				return true
			}
		}
	}
	return false
}

type keyAssociatedFilter struct {
	*singleFilterHolder
	HostKey any `json:"hostKey"`
}

func (f *keyAssociatedFilter) valid() bool {
	if f.HostKey == nil || !reflect.ValueOf(f.HostKey).Comparable() || restricted(f.Filter, true, 0) {
		return false
	}
	_, isFilter := f.HostKey.(Filter)
	return !isFilter
}

func (f *keyAssociatedFilter) MarshalJSON() ([]byte, error) {
	if !f.valid() {
		return nil, fmt.Errorf("KeyAssociatedFilter requires a value predicate and an anchor key")
	}
	switch reflect.TypeOf(f.HostKey).Kind() {
	case reflect.String, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64, reflect.Struct:
	default:
		return nil, fmt.Errorf("invalid JSON anchor key %T", f.HostKey)
	}
	raw, err := jsonkey.Marshal(f.HostKey)
	if err != nil {
		return nil, err
	}
	type wire keyAssociatedFilter
	return json.Marshal(wire{singleFilterHolder: f.singleFilterHolder, HostKey: raw})
}

type lessEqualsFilter[V comparable] struct {
	*comparisonFilter[V]
}

// newEqualsFilter extracts a value for a Filter.
func newLessEqualsFilter[V comparable](extractor extractors.ValueExtractor[any, V], value V) *lessEqualsFilter[V] {
	leq := &lessEqualsFilter[V]{}
	leq.comparisonFilter = newComparisonFilter[V](lessEqualsFilterType, extractor, value, leq)

	return leq
}

type lessFilter[V comparable] struct {
	*comparisonFilter[V]
}

// newLessFilter extracts a value for a Filter.
func newLessFilter[V comparable](extractor extractors.ValueExtractor[any, V], value V) *lessFilter[V] {
	lf := &lessFilter[V]{}
	lf.comparisonFilter = newComparisonFilter[V](lessFilterType, extractor, value, lf)

	return lf
}

type escapeChar rune

func (c escapeChar) valid() bool { return c <= 0xffff && utf8.ValidRune(rune(c)) }

func (c escapeChar) MarshalJSON() ([]byte, error) {
	if !c.valid() {
		return nil, fmt.Errorf("invalid Like escape character %U", c)
	}
	return json.Marshal(string(c))
}

type likeFilter[V string] struct {
	*comparisonFilter[V]
	IgnoreCase bool       `json:"ignoreCase"`
	EscapeChar escapeChar `json:"escapeChar,omitempty"`
}

func newLikeFilter[V string](extractor extractors.ValueExtractor[any, V], pattern V, ignoreCase bool) *likeFilter[V] {
	ef := &likeFilter[V]{IgnoreCase: ignoreCase}
	ef.comparisonFilter = newComparisonFilter[V](likeFilterType, extractor, pattern, ef)

	return ef
}

type MapEventMask int

const (
	// MaskInserted indicates that insert events should be evaluated.
	// The event will be fired if there is no filter specified or if the
	// filter evaluates to true for a new value.
	MaskInserted MapEventMask = 0x0001

	// MaskUpdated indicates that update events should be evaluated.
	// The event will be fired if there is no filter specified or the
	// filter evaluates to true when applied to either old or new value.
	MaskUpdated MapEventMask = 0x0002

	// MaskDeleted indicates that delete events should be evaluated.
	// The event will be fired if there is no filter specified or the
	// filter evaluates to true for an old value.
	MaskDeleted MapEventMask = 0x0004

	// MaskUpdatedEntered matches updates from outside to inside the predicate.
	MaskUpdatedEntered MapEventMask = 0x0008

	// MaskUpdatedLeft matches updates from inside to outside the predicate.
	MaskUpdatedLeft MapEventMask = 0x0010

	// MaskUpdatedWithin matches updates whose old and new values both match.
	MaskUpdatedWithin MapEventMask = 0x0020

	// MaskAll indicates that all events should be evaluated.
	MaskAll MapEventMask = MaskInserted | MaskUpdated | MaskDeleted
)

func (m MapEventMask) String() string {
	switch m {
	case MaskAll:
		return "ALL"
	case MaskUpdated:
		return "UPDATED"
	case MaskUpdatedEntered:
		return "UPDATED_ENTERED"
	case MaskUpdatedLeft:
		return "UPDATED_LEFT"
	case MaskUpdatedWithin:
		return "UPDATED_WITHIN"
	case MaskDeleted:
		return "DELETED"
	case MaskInserted:
		return "INSERTED"
	default:
		return "UNKNOWN"
	}
}

type MapEventFilter struct {
	*singleFilterHolder
	Mask MapEventMask `json:"mask"`
}

func (mef MapEventFilter) validMask() bool {
	return mef.singleFilterHolder != nil && mef.Mask > 0 && mef.Mask&^0x3f == 0
}

// MarshalJSON rejects invalid event masks before a subscription is installed.
func (mef MapEventFilter) MarshalJSON() ([]byte, error) {
	if !mef.validMask() {
		return nil, fmt.Errorf("invalid map event mask %d", int(mef.Mask))
	}
	type wire MapEventFilter
	return json.Marshal(wire(mef))
}

func (mef MapEventFilter) String() string {
	return fmt.Sprintf("MapEventFilter{mask=%v, type=%v, filter=%v}",
		mef.Mask, mef.singleFilterHolder.Type, mef.singleFilterHolder.Filter)
}

func NewEventFilter(mask MapEventMask, filter Filter) *MapEventFilter {
	af := &MapEventFilter{}
	filterLocal := filter
	if filterLocal == nil {
		filterLocal = Always()
	}
	af.singleFilterHolder = newSingleFilterHolder(mapEventFilterType, filterLocal, af)
	af.Mask = mask
	return af
}

func NewEventFilterFromMask(mask MapEventMask) *MapEventFilter {
	filter := Always()
	return NewEventFilter(mask, filter)
}

func NewEventFilterFromFilter(filter Filter) *MapEventFilter {
	return NewEventFilter(MaskAll, filter)
}

type notEqualsFilter[V any] struct {
	*comparisonFilter[V]
}

// newNotEqualsFilter extracts a value for a Filter.
func newNotEqualsFilter[V any](extractor extractors.ValueExtractor[any, V], value V) *notEqualsFilter[V] {
	neq := &notEqualsFilter[V]{}
	neq.comparisonFilter = newComparisonFilter[V](notEqualsFilterType, extractor, value, neq)

	return neq
}

type notFilter struct {
	*singleFilterHolder
}

func newNotFilter(filter Filter) *notFilter {
	nf := &notFilter{}
	nf.singleFilterHolder = newSingleFilterHolder(notFilterType, filter, nf)
	return nf
}

type orFilter struct {
	*arrayOfFilters
}

func newOrFilter(left Filter, right Filter) *orFilter {
	of := &orFilter{}
	of.arrayOfFilters = newArrayOfFiltersHolder(orFilterType, []Filter{left, right}, of)

	return of
}

type presentFilter struct {
	*singleFilterHolder
}

func newPresentFilter() *presentFilter {
	pf := &presentFilter{}
	pf.singleFilterHolder = newSingleFilterHolder(presentFilterType, nil, pf)

	return pf
}

type regExFilter[T any, E string] struct {
	*extractorFilter[T, E]
	Value E `json:"value"`
}

// newRegExFilter extracts a regular expression for a Filter.
func newRegExFilter[T any, E string](extractor extractors.ValueExtractor[T, E], pattern E) *regExFilter[T, E] {
	filter := &regExFilter[T, E]{Value: pattern}
	filter.extractorFilter = newExtractorFilter[T, E](regexFilterType, extractor, filter)

	return filter
}

type singleFilterHolder struct {
	Type     string `json:"@class,omitempty"`
	Filter   Filter `json:"filter,omitempty"`
	delegate Filter
}

func newSingleFilterHolder(typeName string, filter Filter, delegate Filter) *singleFilterHolder {
	af := &singleFilterHolder{
		Type:     typeName,
		Filter:   filter,
		delegate: delegate,
	}

	return af
}

// And returns a composed filter that represents a short-circuiting logical
// AND of this filter and another.  When evaluating the composed filter, if
// this filter is false, then the other filter is not evaluated.
func (sf *singleFilterHolder) And(other Filter) Filter {
	return And(sf.delegate, other)
}

// Or returns a composed predicate that represents a short-circuiting logical
// OR of this predicate and another.  When evaluating the composed predicate, if
// this predicate is true, then the other predicate is not evaluated.
func (sf *singleFilterHolder) Or(other Filter) Filter {
	return Or(sf.delegate, other)
}

// Xor returns a composed predicate that represents a logical XOR of this
// predicate and the other predicate.
func (sf *singleFilterHolder) Xor(other Filter) Filter {
	return newXorFilter(sf.delegate, other)
}

// AssociatedWith returns a key associated filter based on this filter and a specified key.
func (sf *singleFilterHolder) AssociatedWith(key any) Filter {
	return newKeyAssociatedFilter(sf.delegate, key)
}

// IsViewPredicate accepts stateless value predicates built by this package.
// Event, key-associated, key-set and unknown filters are unsafe for a view,
// including when nested under a logical operator.
func IsViewPredicate(f Filter) bool {
	return validPredicate(f, 0)
}

func validPredicate(f Filter, depth int) bool {
	if depth >= 64 {
		return false
	}
	switch p := f.(type) {
	case *notFilter:
		return validPredicate(p.Filter, depth+1)
	case *presentFilter:
		return true
	case interface{ viewExtractorOK() bool }:
		return p.viewExtractorOK()
	case interface{ predicates() []Filter }:
		for _, child := range p.predicates() {
			if !validPredicate(child, depth+1) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (af *arrayOfFilters) predicates() []Filter { return af.Filters }

func (ef *extractorFilter[T, E]) viewExtractorOK() bool {
	return extractors.IsViewExtractor(ef.Extractor)
}

// IsKeyPredicate reports whether a view predicate depends only on the key.
// Its result cannot change when a value is inserted or replaced.
func IsKeyPredicate(f Filter) bool {
	return IsViewPredicate(f) && keyPredicate(f)
}

func keyPredicate(f Filter) bool {
	switch p := f.(type) {
	case *notFilter:
		return keyPredicate(p.Filter)
	case interface{ keyOnly() bool }:
		return p.keyOnly()
	case interface{ predicates() []Filter }:
		for _, child := range p.predicates() {
			if !keyPredicate(child) {
				return false
			}
		}
		return true
	}
	return false
}

func (ef *extractorFilter[T, E]) keyOnly() bool {
	return extractors.IsViewKeyExtractor(ef.Extractor)
}

// missingExtractor has no POF binding. JSON must reject the same filter
// even when the supplied interface held a typed nil.
type missingExtractor[T, E any] struct{}

func (missingExtractor[T, E]) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("filter requires a value extractor")
}

func (missingExtractor[T, E]) Extract(T) (E, error) {
	var zero E
	return zero, fmt.Errorf("filter requires a value extractor")
}
