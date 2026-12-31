/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import "github.com/oracle/coherence-go-client/v2/internal/pofwire"

func (p *compositeProcessor) CompositeResult() *pofwire.Composite {
	result := &pofwire.Composite{Steps: make([]*pofwire.Composite, len(p.Processors))}
	for i, step := range p.Processors {
		result.Steps[i] = pofwire.ResultOf(step)
	}
	return result
}

func (p *priorityProcessor) CompositeResult() *pofwire.Composite {
	return pofwire.ResultOf(p.Processor)
}

func (p *conditionalProcessor) CompositeResult() *pofwire.Composite {
	result := pofwire.ResultOf(p.Processor)
	if result != nil {
		result.Optional = true
	}
	return result
}
