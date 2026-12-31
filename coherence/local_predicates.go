/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"cmp"
	"errors"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
)

// LocalValueView provides ordered reads of one committed image. Full-value,
// projected and extracted views implement this interface.
type LocalValueView[K comparable, V any] interface {
	SelectOrdered(func(K, *V) bool, func(Entry[K, *V], Entry[K, *V]) int) ([]Entry[K, *V], error)
}

// SelectLocal evaluates an identity filter on the resident values of a view.
// Ascending order puts null first. Descending order puts it last. Both break
// ties by ascending serialized key. There is no server query or index creation.
// See [filters.CompileLocal] for the supported subset.
func SelectLocal[K comparable, V filters.LocalScalar](view LocalValueView[K, V], predicate filters.Filter, ascending bool) ([]Entry[K, *V], error) {
	if controls.Missing(view) {
		return nil, errors.New("SelectLocal requires a value view")
	}
	test, err := filters.CompileLocal[V](predicate)
	if err != nil {
		return nil, err
	}
	return view.SelectOrdered(func(_ K, v *V) bool { return test(v) }, func(a, b Entry[K, *V]) int {
		if ascending {
			return compareLocal(a.Value, b.Value)
		}
		return compareLocal(b.Value, a.Value)
	})
}

func compareLocal[V filters.LocalScalar](a, b *V) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	if x, ok := any(*a).(string); ok {
		return compareJavaStrings(x, any(*b).(string))
	}
	return cmp.Compare(*a, *b)
}

// SelectLocalEntries filters and orders a detached, committed view image.
// Selectors can read the whole key, the scalar value or a direct struct
// field. See [filters.CompileLocalEntry]. Nulls sort first in ascending
// order and last in descending order. Ties retain ascending encoded key
// order in either direction. This is a local scan with no backing query.
func SelectLocalEntries[K comparable, V any, E filters.LocalScalar](view LocalValueView[K, V], predicate filters.Filter, orderBy extractors.ValueExtractor[any, E], ascending bool) ([]Entry[K, *V], error) {
	if controls.Missing(view) {
		return nil, errors.New("SelectLocalEntries requires a value view")
	}
	match, err := filters.CompileLocalEntry[K, V](predicate)
	if err != nil {
		return nil, err
	}
	read, err := extractors.LocalAccessor[K, V](orderBy)
	if err != nil {
		return nil, err
	}
	return view.SelectOrdered(match, func(a, b Entry[K, *V]) int {
		if !ascending {
			a, b = b, a
		}
		return compareLocal(read(a.Key, a.Value), read(b.Key, b.Value))
	})
}
