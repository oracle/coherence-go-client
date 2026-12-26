/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
)

func (p *extractorProcessor[E]) POFControl() ctl.Object {
	if p.Target != 0 || len(p.Params) > 0 {
		return ctl.Object{}
	}
	return ctl.New(95, ctl.Nested(p.Extractor))
}

// ExtractWith creates an ExtractorProcessor from an existing extractor,
// including extractors.Identity when the whole entry value is needed.
func ExtractWith[E any](extractor extractors.ValueExtractor[any, E]) Processor {
	p := &extractorProcessor[E]{Extractor: extractor}
	p.abstractProcessor = newAbstractProcessor(extractorProcessorType, p)
	return p
}
