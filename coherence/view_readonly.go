/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import "errors"

// ErrViewReadOnly is returned when a writer no longer accepts mutations.
var ErrViewReadOnly = errors.New("continuous view is read-only")

// MakeReadOnly permanently stops accepting new writes through this view,
// including aliases. Calling it again has no effect. Already admitted writes
// can still finish. It leaves the image, observers, indexes and backing
// map alone. The restriction survives a reload of the image.
func (w *WritableQueryCache[K, V]) MakeReadOnly() {
	c := w.view
	c.mu.Lock()
	c.readOnly = true
	c.mu.Unlock()
}

// IsReadOnly reports whether MakeReadOnly has been called. Check Status on
// the underlying view separately for availability or closure.
func (w *WritableQueryCache[K, V]) IsReadOnly() bool {
	c := w.view
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readOnly
}

// MakeReadOnly permanently stops accepting writes through this proposed
// view. See [WritableQueryCache.MakeReadOnly] for the admission boundary.
func (w *ProposedQueryCache[K, V]) MakeReadOnly() { w.writer.MakeReadOnly() }

// IsReadOnly reports whether MakeReadOnly has been called.
func (w *ProposedQueryCache[K, V]) IsReadOnly() bool { return w.writer.IsReadOnly() }
