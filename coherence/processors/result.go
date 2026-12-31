/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import "github.com/oracle/coherence-go-client/v2/internal/controls"

func (p *compositeProcessor) CompositeResult() *controls.Composite {
	result := &controls.Composite{Steps: make([]*controls.Composite, len(p.Processors))}
	for i, step := range p.Processors {
		result.Steps[i] = controls.ResultOf(step)
	}
	return result
}

func (p *priorityProcessor) CompositeResult() *controls.Composite {
	return controls.ResultOf(p.Processor)
}

func (p *conditionalProcessor) CompositeResult() *controls.Composite {
	result := controls.ResultOf(p.Processor)
	if result != nil {
		result.Optional = true
	}
	return result
}
