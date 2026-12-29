/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// PofUpdater modifies a binary property in a POF-backed cache.
type PofUpdater struct{ path pofcontrol.Path }

// NewPofUpdater builds a reusable updater for a POF session and POF storage.
// Supply 1 to 64 non-negative indexes below math.MaxInt32, as for extractors.Pof.
// Invalid paths fail during request serialization.
func NewPofUpdater(indexes ...int32) PofUpdater {
	return PofUpdater{pofcontrol.NewPath(indexes)}
}

// Update returns a processor that writes the supplied value at this path.
// It returns a Boolean indicating whether the entry was present. Use the
// field's exact Go type, for example int64 for Java Long, or nil for null.
func (u PofUpdater) Update(value any) Processor {
	p := &pathUpdate{updater: u, value: value}
	p.abstractProcessor = newAbstractProcessor(updateProcessorType, p)
	return p
}

// POFControl embeds the SimplePofPath directly in the PofUpdater.
func (u PofUpdater) POFControl() ctl.Object { return ctl.New(59, ctl.Nested(u.path)) }

// MarshalJSON rejects binary navigation on JSON sessions.
func (PofUpdater) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("%w: PofUpdater requires a POF session", pof.ErrUnsupported)
}

type pathUpdate struct {
	*abstractProcessor
	updater PofUpdater
	value   any
}

func (p *pathUpdate) MarshalJSON() ([]byte, error) { return p.updater.MarshalJSON() }

func (p *pathUpdate) POFControl() ctl.Object {
	return ctl.New(100, ctl.Nested(p.updater), ctl.Operand{Value: p.value})
}
