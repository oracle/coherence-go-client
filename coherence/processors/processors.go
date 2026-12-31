/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"encoding/json"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"unicode"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

const (
	processorPrefix = "processor."
	extractorPrefix = "extractor."

	compositeProcessorType         = processorPrefix + "CompositeProcessor"
	conditionalProcessorType       = processorPrefix + "ConditionalProcessor"
	conditionalPutProcessorType    = processorPrefix + "ConditionalPut"
	conditionalPutAllProcessorType = processorPrefix + "ConditionalPutAll"
	conditionalRemoveProcessorType = processorPrefix + "ConditionalRemove"
	extractorProcessorType         = processorPrefix + "ExtractorProcessor"
	incrementProcessorType         = processorPrefix + "NumberIncrementor"
	methodInvocationProcessorType  = processorPrefix + "MethodInvocationProcessor"
	multiplierProcessorType        = processorPrefix + "NumberMultiplier"
	preloadProcessorType           = processorPrefix + "PreloadRequest"
	touchProcessorType             = processorPrefix + "TouchProcessor"
	updateProcessorType            = processorPrefix + "UpdaterProcessor"
	versionedPutProcessorType      = processorPrefix + "VersionedPut"
	versionedPutAllProcessorType   = processorPrefix + "VersionedPutAll"
	compositeUpdaterType           = extractorPrefix + "CompositeUpdater"
	universalUpdaterType           = extractorPrefix + "UniversalUpdater"
)

// Processor interface allows composition of Processors. An instance of a Processor
// should be created using the various factory methods.
type Processor interface {
	// AndThen returns a new chain that runs this processor followed by next.
	// Keep the returned chain. Existing chains retain their original steps.
	// The steps themselves are shared, so finish configuring them before use.
	AndThen(next Processor) Processor

	// When creates a Processor that executes only if the specified Filter passes. If the underlying filter
	// expects to evaluate existent entries only it should be combined with a filter to test for presence
	// like and(present).
	When(filter filters.Filter) Processor
}

// Number represents a type that can be incremented or multiplied
type Number interface {
	~float32 | ~float64 | ~int | ~int8 | ~int16 | ~int32 | ~int64 |
		~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 |
		~complex64 | ~complex128 | big.Rat | big.Int
}

// ConditionalPut puts the value if the filter returns true. While the conditional insert processing
// could be implemented via direct key-based QueryMap operations, this method is more efficient and
// enforces concurrency control without explicit locking.
func ConditionalPut[V any](filter filters.Filter, value V) Processor {
	return newConditionalPutProcessor[V](filter, value)
}

// ConditionalPutReturning performs ConditionalPut and returns the current
// value if the predicate rejects the put. A successful put returns nil.
func ConditionalPutReturning[V any](filter filters.Filter, value V) Processor {
	return newConditionalPutProcessor[V](filter, value, true)
}

// ConditionalPutAll inserts the specified values if the filter evaluates to true. While the conditional
// insert processing could be implemented via direct key-based QueryMap operations, this is more efficient
// and enforces concurrency control without explicit locking.
func ConditionalPutAll[K comparable, V any](filter filters.Filter, entries map[K]V) Processor {
	return newConditionalPutAllProcessor[K, V](filter, entries)
}

// ConditionalRemove removes the values if the filter evaluates to true.  While the conditional remove
// could be implemented via direct key-based QueryMap operations, this is more efficient and
// enforces concurrency control without explicit locking. If returnCurrent is set to true and
// the remove does not occur, then the current value will be returned.
func ConditionalRemove(filter filters.Filter, returnCurrent ...bool) Processor {
	return newConditionalRemoveProcessor(filter, returnCurrent...)
}

// Extractor creates a processor to extract the specified property from an entry's value. If the property
// contains a "." (period), then a chained extractor is created.
func Extractor[E any](property string) Processor {
	return newExtractorProcessor[E](property)
}

// InvokeAccessor invokes an accessor method on an entry. The specified method will
// be invoked with a copy of the argument list. The individual objects are shared.
func InvokeAccessor(method string, args ...interface{}) Processor {
	return newMethodInvocationProcessor(method, false, args)
}

// InvokeMutator invokes a mutator method. The specified method will
// be invoked with a copy of the argument list. The individual objects are shared.
func InvokeMutator(method string, args ...interface{}) Processor {
	return newMethodInvocationProcessor(method, true, args)
}

// Increment creates an Increment Processor that increments the numeric value of the
// specified property by the specified value. Dots separate path segments. An empty property selects
// the whole numeric value. If postInc is true then
// return the value as it was before it was incremented, or if false return the
// value as it is after it is incremented.
func Increment[I Number](property string, value I, postInc ...bool) Processor {
	return newNumberIncrementor[I](newCompositeIncrementor[I](property, false), value, postInc...)
}

// Multiply creates a Multiply Processor that multiplies the numeric value of the
// specified property by the specified value. Dots separate path segments. An empty property selects
// the whole numeric value. If postInc is true then
// return the value as it was before it was incremented, or if false return the
// value as it is after it is incremented.
func Multiply[I Number](property string, value I, postInc ...bool) Processor {
	return newNumberMultiplier[I](newCompositeIncrementor[I](property, false), value, postInc...)
}

// Preload loads an entry into a NamedMap. This processor provides a means to "pre-load"
// an entry or a collection of entries into the cache without incurring the cost of
// sending the value(s) over the network. If the corresponding entry (or entries) already
// exists in the map, or if the map does not have a loader, then invoking this Processor
// has no effect.
func Preload() Processor {
	return newPreloadProcessor()
}

// Touch touches an entry (if present) in order to trigger interceptor re-evaluation
// and possibly increment expiry time.
func Touch() Processor {
	return newTouchProcessor()
}

// Update modifies an entry's specified property with the specified value.
// Dots separate path segments. Use UpdateLiteral for one name containing dots.
// The processor will return a bool indicating if the entry to be updated was present.
func Update[V any](property string, value V) Processor {
	return newUpdaterProcessor(property, value, false)
}

// UpdateLiteral updates a single property name, including any dots in it.
func UpdateLiteral[V any](name string, value V) Processor {
	return newUpdaterProcessor(name, value, true)
}

// IncrementLiteral increments one literal property name, including any dots.
// Like Increment it returns the prior value when postInc is true.
func IncrementLiteral[I Number](name string, value I, postInc ...bool) Processor {
	return newNumberIncrementor(newCompositeIncrementor[I](name, true), value, postInc...)
}

// MultiplyLiteral multiplies one literal property name, including any dots.
// Like Multiply it returns the prior value when postInc is true.
func MultiplyLiteral[I Number](name string, value I, postInc ...bool) Processor {
	return newNumberMultiplier(newCompositeIncrementor[I](name, true), value, postInc...)
}

// VersionedPut requires a non-null proposed value. It inserts the value if its version
// matches the version of the current value. If insertion occurs
// the version of the entry within the map will be incremented.
func VersionedPut[V any](value V, canInsert, returnCurrent bool) Processor {
	return newVersionedPutProcessor[V](value, canInsert, returnCurrent)
}

// VersionedPutAll requires non-null proposed values. Each proposal is applied if its version
// matches the version of the current value. If insertion occurs
// the version of the entry within the map will be incremented.
func VersionedPutAll[K comparable, V any](entries map[K]V, canInsert, returnCurrent bool) Processor {
	return newVersionedPutAllProcessor[K, V](entries, canInsert, returnCurrent)
}

type abstractProcessor struct {
	Type     string    `json:"@class,omitempty"`
	delegate Processor // delegate processor whose type name is set in the Type
}

func newAbstractProcessor(typeName string, delegate Processor) *abstractProcessor {
	return &abstractProcessor{
		Type:     typeName,
		delegate: delegate,
	}
}

// AndThen creates a Processor that executes the current Processor followed by the specified Processor.
func (ap *abstractProcessor) AndThen(next Processor) Processor {
	return newCompositeProcessor(ap.delegate, next)
}

// When creates a Processor that executes only if the specified Filter passes.
func (ap *abstractProcessor) When(filter filters.Filter) Processor {
	return Conditional(filter, ap.delegate)
}

type compositeProcessor struct {
	*abstractProcessor
	Processors []Processor `json:"processors,omitempty"`
}

func newCompositeProcessor(steps ...Processor) *compositeProcessor {
	cp := &compositeProcessor{}
	cp.abstractProcessor = newAbstractProcessor(compositeProcessorType, cp)
	cp.Processors = steps

	return cp
}

// AndThen creates a Processor that executes the current Processor followed by the specified Processor.
func (ap *compositeProcessor) AndThen(next Processor) Processor {
	steps := make([]Processor, len(ap.Processors)+1)
	copy(steps, ap.Processors)
	steps[len(ap.Processors)] = next
	return newCompositeProcessor(steps...)
}

// A conditional processor runs against one entry at a time. Even when
// nested in a composite it cannot apply a partition or key-set restriction.
func marshalConditional(f filters.Filter, wire any) ([]byte, error) {
	if controls.Missing(f) {
		return nil, fmt.Errorf("conditional processor requires a predicate")
	}
	if filters.IsQueryOnly(f) || filters.IsEventSelector(f) {
		return nil, fmt.Errorf("key restrictions cannot be used as processor conditions")
	}
	return json.Marshal(wire)
}

func (p *compositeProcessor) MarshalJSON() ([]byte, error) {
	for _, step := range p.Processors {
		if controls.Missing(step) {
			return nil, fmt.Errorf("composite processor requires a processor at each step")
		}
	}
	type wire compositeProcessor
	return json.Marshal((*wire)(p))
}

type conditionalProcessor struct {
	*abstractProcessor
	Filter    filters.Filter `json:"filter,omitempty"`
	Processor Processor      `json:"processor,omitempty"`
}

func (p *conditionalProcessor) MarshalJSON() ([]byte, error) {
	if controls.Missing(p.Processor) {
		return nil, fmt.Errorf("conditional processor requires a processor")
	}
	type wire conditionalProcessor
	return marshalConditional(p.Filter, (*wire)(p))
}

// Conditional wraps proc in a server-side predicate without calling
// proc.When. This preserves an independently imposed outer condition
// even when a caller supplies a custom processor implementation.
func Conditional(filter filters.Filter, proc Processor) Processor {
	cp := &conditionalProcessor{Filter: filter, Processor: proc}
	cp.abstractProcessor = newAbstractProcessor(conditionalProcessorType, cp)

	return cp
}

type conditionalPutAllProcessor[K comparable, V any] struct {
	*abstractProcessor
	Filter     filters.Filter      `json:"filter,omitempty"`
	Entries    putAllEntries[K, V] `json:"entries,omitempty"`
	RetCurrent bool                `json:"return"`
}

func (p *conditionalPutAllProcessor[K, V]) MarshalJSON() ([]byte, error) {
	type wire conditionalPutAllProcessor[K, V]
	return marshalConditional(p.Filter, (*wire)(p))
}

type putAllEntry[K comparable, V any] struct {
	Key   K `json:"key"`
	Value V `json:"value"`
}

type putAllEntries[K comparable, V any] struct {
	Entries []*putAllEntry[K, V] `json:"entries,omitempty"`
}

// ConditionalPutAll and VersionedPutAll both embed a map as entries.
// Freeze validated keys even when this processor is nested in another.
func (p putAllEntries[K, V]) MarshalJSON() ([]byte, error) {
	type entry struct {
		Key   json.RawMessage `json:"key"`
		Value V               `json:"value"`
	}
	// Java reads an explicit entries array even when the map is empty.
	entries := make([]entry, len(p.Entries))
	seen := make(jsonkey.Set, len(entries))
	for i, e := range p.Entries {
		raw, err := seen.Add(e.Key)
		if err != nil {
			return nil, err
		}
		entries[i] = entry{raw, e.Value}
	}
	return json.Marshal(struct {
		Entries []entry `json:"entries"`
	}{entries})
}

func newConditionalPutAllProcessor[K comparable, V any](filter filters.Filter, entries map[K]V, returnCurrent ...bool) *conditionalPutAllProcessor[K, V] {
	retCurrent := false
	if len(returnCurrent) > 0 {
		retCurrent = returnCurrent[0]
	}
	e := make([]*putAllEntry[K, V], len(entries))
	counter := 0
	for k, v := range entries {
		e[counter] = &putAllEntry[K, V]{Key: k, Value: v}
		counter++
	}

	cp := &conditionalPutAllProcessor[K, V]{Filter: filter, Entries: putAllEntries[K, V]{Entries: e}, RetCurrent: retCurrent}
	cp.abstractProcessor = newAbstractProcessor(conditionalPutAllProcessorType, cp)

	return cp
}

type conditionalPutProcessor[V any] struct {
	*abstractProcessor
	Filter     filters.Filter `json:"filter,omitempty"`
	Value      V              `json:"value"`
	RetCurrent bool           `json:"return"`
}

func (p *conditionalPutProcessor[V]) MarshalJSON() ([]byte, error) {
	type wire conditionalPutProcessor[V]
	return marshalConditional(p.Filter, (*wire)(p))
}

func newConditionalPutProcessor[V any](filter filters.Filter, value V, returnCurrent ...bool) *conditionalPutProcessor[V] {
	retCurrent := false
	if len(returnCurrent) > 0 {
		retCurrent = returnCurrent[0]
	}
	cp := &conditionalPutProcessor[V]{Filter: filter, Value: value, RetCurrent: retCurrent}
	cp.abstractProcessor = newAbstractProcessor(conditionalPutProcessorType, cp)

	return cp
}

// ReturnCurrent marks if this processor should return current value or not.
func (cp *conditionalPutProcessor[V]) ReturnCurrent() Processor {
	cp.RetCurrent = true
	return cp
}

type conditionalRemoveProcessor struct {
	*abstractProcessor
	Filter     filters.Filter `json:"filter,omitempty"`
	RetCurrent bool           `json:"return"`
}

func (p *conditionalRemoveProcessor) MarshalJSON() ([]byte, error) {
	type wire conditionalRemoveProcessor
	return marshalConditional(p.Filter, (*wire)(p))
}

func newConditionalRemoveProcessor(filter filters.Filter, returnCurrent ...bool) *conditionalRemoveProcessor {
	retCurrent := false
	if len(returnCurrent) > 0 {
		retCurrent = returnCurrent[0]
	}
	cp := &conditionalRemoveProcessor{Filter: filter, RetCurrent: retCurrent}
	cp.abstractProcessor = newAbstractProcessor(conditionalRemoveProcessorType, cp)

	return cp
}

// ReturnCurrent marks if this processor should return current value or not.
func (cp *conditionalRemoveProcessor) ReturnCurrent(returnCurrent bool) Processor {
	cp.RetCurrent = returnCurrent
	return cp
}

type extractorProcessor[E any] struct {
	*abstractProcessor
	Extractor extractors.ValueExtractor[any, E] `json:"extractor,omitempty"`
	Name      string                            `json:"name,omitempty"`
	Params    []interface{}                     `json:"params"`
	Target    int                               `json:"target,omitempty"` //1 for Key extractor, 0 for value extractor
}

func (p *extractorProcessor[E]) MarshalJSON() ([]byte, error) {
	if controls.Missing(p.Extractor) {
		return nil, fmt.Errorf("extraction requires an extractor")
	}
	raw, err := json.Marshal(p.Extractor)
	if err != nil {
		return nil, err
	}
	if string(raw) == "null" {
		return nil, fmt.Errorf("extractor encoded as null")
	}
	// Embed the checked bytes so an application extractor runs only once.
	type wire extractorProcessor[E]
	return json.Marshal(struct {
		*wire
		Extractor json.RawMessage `json:"extractor"`
	}{(*wire)(p), raw})
}

func newExtractorProcessor[E any](property string) *extractorProcessor[E] {
	ep := &extractorProcessor[E]{Name: property, Extractor: extractors.Extract[E](property)}
	ep.abstractProcessor = newAbstractProcessor(extractorProcessorType, ep)

	return ep
}

type methodInvocationProcessor struct {
	*abstractProcessor
	MethodName string        `json:"methodName,omitempty"`
	IsMutator  bool          `json:"mutator"`
	Args       []interface{} `json:"args"`
}

func newMethodInvocationProcessor(property string, isMutator bool, args []interface{}) *methodInvocationProcessor {
	if args == nil {
		args = make([]interface{}, 0)
	}
	ep := &methodInvocationProcessor{
		MethodName: property,
		IsMutator:  isMutator,
		Args:       slices.Clone(args),
	}
	ep.abstractProcessor = newAbstractProcessor(methodInvocationProcessorType, ep)

	return ep
}

type numberIncrementor[I Number] struct {
	*abstractProcessor
	Manipulator   ctl.Encoder `json:"manipulator,omitempty"`
	IncBy         I           `json:"increment"`
	ReturnPostInc bool        `json:"postInc"`
}

func newNumberIncrementor[I Number](manipulator ctl.Encoder, incBy I, postInc ...bool) *numberIncrementor[I] {
	postIncrement := false
	if len(postInc) > 0 {
		postIncrement = postInc[0]
	}
	ni := &numberIncrementor[I]{IncBy: incBy, ReturnPostInc: postIncrement}
	ni.abstractProcessor = newAbstractProcessor(incrementProcessorType, ni)
	ni.Manipulator = manipulator
	return ni
}

type numberMultiplier[I Number] struct {
	*abstractProcessor
	Manipulator     ctl.Encoder `json:"manipulator,omitempty"`
	MultiplyBy      I           `json:"multiplier"`
	ReturnPostValue bool        `json:"postMultiplication"`
}

func newNumberMultiplier[I Number](manipulator ctl.Encoder, multiplyBy I, postInc ...bool) *numberMultiplier[I] {
	postIncrement := false
	if len(postInc) > 0 {
		postIncrement = postInc[0]
	}
	ni := &numberMultiplier[I]{MultiplyBy: multiplyBy, ReturnPostValue: postIncrement}
	ni.abstractProcessor = newAbstractProcessor(multiplierProcessorType, ni)
	ni.Manipulator = manipulator

	return ni
}

type preloadProcessor struct {
	*abstractProcessor
}

func newPreloadProcessor() *preloadProcessor {
	cp := &preloadProcessor{}
	cp.abstractProcessor = newAbstractProcessor(preloadProcessorType, cp)

	return cp
}

type touchProcessor struct {
	*abstractProcessor
}

func newTouchProcessor() *touchProcessor {
	tp := &touchProcessor{}
	tp.abstractProcessor = newAbstractProcessor(touchProcessorType, tp)

	return tp
}

type updaterProcessor[V any] struct {
	*abstractProcessor
	Updater *compositeUpdater `json:"updater,omitempty"`
	Value   V                 `json:"value"`
}

func newUpdaterProcessor[V any](name string, value V, literal bool) *updaterProcessor[V] {
	up := &updaterProcessor[V]{Value: value, Updater: propertyUpdater(name, literal)}
	up.abstractProcessor = newAbstractProcessor(updateProcessorType, up)
	return up
}

type compositeUpdater struct {
	Type      string                              `json:"@class"`
	Extractor extractors.ValueExtractor[any, any] `json:"extractor"`
	Updater   *universalUpdater                   `json:"updater"`
	nested    bool
}

type compositeIncrementor[E any] struct {
	Type      string                            `json:"@class"`
	Extractor extractors.ValueExtractor[any, E] `json:"extractor"`
	Updater   ctl.Encoder                       `json:"updater"`
}

type universalUpdater struct {
	Type string `json:"@class"`
	Name string `json:"name"`
}

func (u *universalUpdater) MarshalJSON() ([]byte, error) {
	if u.Name == "" {
		return nil, fmt.Errorf("invalid property name or path")
	}
	type wire universalUpdater
	return json.Marshal((*wire)(u))
}

// A standalone updater extracts the parent. A numeric manipulator instead
// reads the full path and uses this updater for its write back to the root.
func propertyUpdater(name string, literal bool) *compositeUpdater {
	u := &compositeUpdater{Type: compositeUpdaterType, Extractor: extractors.Identity[any](), Updater: &universalUpdater{Type: universalUpdaterType}}
	if literal {
		if strings.TrimSpace(name) != "" && !strings.ContainsAny(name, "(),") {
			u.Updater.Name = name
		}
		return u
	}
	for part := range strings.SplitSeq(name, ".") {
		if !validProperty(part) {
			return u
		}
	}
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		u.nested = true
		u.Extractor = extractors.Chained[any, any](name[:i])
		name = name[i+1:]
	}
	u.Updater.Name = name
	return u
}

func (u *compositeUpdater) target() ctl.Encoder {
	if u.nested {
		return u
	}
	return u.Updater
}

func newCompositeIncrementor[I Number](name string, literal bool) ctl.Encoder {
	if name == "" && !literal {
		return nil
	}
	read := extractors.Universal[I](name)
	if !literal {
		read = extractors.Extract[I](name)
	}
	return &compositeIncrementor[I]{Type: compositeUpdaterType, Extractor: read, Updater: propertyUpdater(name, literal).target()}
}

type versionedPutAllProcessor[K comparable, V any] struct {
	*abstractProcessor
	Entries    putAllEntries[K, V] `json:"entries,omitempty"`
	CanInsert  bool                `json:"insert"`
	RetCurrent bool                `json:"return"`
}

func newVersionedPutAllProcessor[K comparable, V any](entries map[K]V, canInsert, returnCurrent bool) *versionedPutAllProcessor[K, V] {
	e := make([]*putAllEntry[K, V], len(entries))
	counter := 0
	for k, v := range entries {
		e[counter] = &putAllEntry[K, V]{Key: k, Value: v}
		counter++
	}
	cp := &versionedPutAllProcessor[K, V]{
		Entries:    putAllEntries[K, V]{Entries: e},
		CanInsert:  canInsert,
		RetCurrent: returnCurrent,
	}

	cp.abstractProcessor = newAbstractProcessor(versionedPutAllProcessorType, cp)

	return cp
}

// ReturnCurrent marks if this processor should return current value or not.
func (cp *versionedPutAllProcessor[K, V]) ReturnCurrent(returnCurrent bool) *versionedPutAllProcessor[K, V] {
	cp.RetCurrent = returnCurrent
	return cp
}

// AllowInsert marks if this processor should allow inserts or not.
func (cp *versionedPutAllProcessor[K, V]) AllowInsert(allowInsert bool) *versionedPutAllProcessor[K, V] {
	cp.CanInsert = allowInsert
	return cp
}

type versionedPutProcessor[V any] struct {
	*abstractProcessor
	Value      V    `json:"value,omitempty"`
	CanInsert  bool `json:"insert"`
	RetCurrent bool `json:"return"`
}

func newVersionedPutProcessor[V any](value V, canInsert, returnCurrent bool) *versionedPutProcessor[V] {
	cp := &versionedPutProcessor[V]{
		Value:      value,
		CanInsert:  canInsert,
		RetCurrent: returnCurrent,
	}
	cp.abstractProcessor = newAbstractProcessor(versionedPutProcessorType, cp)

	return cp
}

// ReturnCurrent marks if this processor should return current value or not.
func (cp *versionedPutProcessor[V]) ReturnCurrent(returnCurrent bool) Processor {
	cp.RetCurrent = returnCurrent
	return cp
}

// AllowInsert marks if this processor should allow inserts or not.
func (cp *versionedPutProcessor[V]) AllowInsert(allowInsert bool) Processor {
	cp.CanInsert = allowInsert
	return cp
}

type nopProcessor struct{ *abstractProcessor }

// Nop returns true without changing the entry.
func Nop() Processor {
	p := &nopProcessor{}
	p.abstractProcessor = newAbstractProcessor("util.NullEntryProcessor", p)
	return p
}

// PropertyManipulator selects a JavaBean getter and setter. Name is the
// JavaBean suffix (for example, "Score" for getScore and setScore).
// Dotted paths such as "Child.Score" use getChild on the parent and
// getScore/setScore on the child. UseIsPrefix selects isScore on the
// leaf only. Every segment must be present and accessible on the server.
type PropertyManipulator struct {
	Name        string
	UseIsPrefix bool
}

type propertyManipulator struct {
	Type        string `json:"@class"`
	Name        string `json:"name"`
	UseIsPrefix bool   `json:"useIsPrefix"`
}

func (m propertyManipulator) valid() bool {
	for part := range strings.SplitSeq(m.Name, ".") {
		if !validProperty(part) || strings.IndexFunc(part, unicode.IsSpace) >= 0 {
			return false
		}
	}
	return true
}

func (m propertyManipulator) MarshalJSON() ([]byte, error) {
	if !m.valid() {
		return nil, fmt.Errorf("invalid JavaBean property path %q", m.Name)
	}
	type wire propertyManipulator
	return json.Marshal(wire(m))
}

func (m PropertyManipulator) binding() propertyManipulator {
	return propertyManipulator{processorPrefix + "PropertyManipulator", m.Name, m.UseIsPrefix}
}

// IncrementWith applies Increment using JavaBean property access.
func IncrementWith[I Number](property PropertyManipulator, value I, postInc ...bool) Processor {
	return newNumberIncrementor(property.binding(), value, postInc...)
}

// MultiplyWith applies Multiply using JavaBean property access.
func MultiplyWith[I Number](property PropertyManipulator, value I, postMultiply ...bool) Processor {
	return newNumberMultiplier(property.binding(), value, postMultiply...)
}
