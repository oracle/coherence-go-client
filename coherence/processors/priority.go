/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package processors

import (
	"encoding/json"
	"errors"

	"github.com/oracle/coherence-go-client/v2/internal/controls"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// Priority wraps an entry processor with a server scheduling priority (0,
// 1 or 2) and execution and request timeouts in milliseconds. Zero selects
// the service default and -1 removes the server timeout. Cancellation of
// the caller's context does not guarantee that a mutation was prevented.
func Priority(executionTimeout, requestTimeout, schedulingPriority int64, processor Processor) Processor {
	p := &priorityProcessor{ExecutionTimeout: executionTimeout, RequestTimeout: requestTimeout, SchedulingPriority: schedulingPriority, Processor: processor}
	p.abstractProcessor = newAbstractProcessor("util.processor.PriorityProcessor", p)
	return p
}

type priorityProcessor struct {
	*abstractProcessor
	ExecutionTimeout   int64     `json:"executionTimeout"`
	Processor          Processor `json:"processor"`
	RequestTimeout     int64     `json:"requestTimeout"`
	SchedulingPriority int64     `json:"schedulingPriority"`
}

func (p *priorityProcessor) MarshalJSON() ([]byte, error) {
	if controls.Missing(p.Processor) || !ctl.ValidPriority(p.ExecutionTimeout, p.RequestTimeout, p.SchedulingPriority) {
		return nil, errors.New("invalid priority processor or scheduling options")
	}
	type wire priorityProcessor
	return json.Marshal((*wire)(p))
}

func (p *priorityProcessor) POFControl() ctl.Object {
	return ctl.PriorityTask(103, p.ExecutionTimeout, p.RequestTimeout, p.SchedulingPriority, p.Processor)
}
