/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import (
	"encoding/json"
	"errors"

	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// Priority applies the server's scheduling priority (0, 1 or 2) and
// execution and request timeouts in milliseconds to a query predicate.
// Zero uses the service default and -1 means no server timeout.
// The caller's context continues to bound the request.
func Priority(executionTimeout, requestTimeout, schedulingPriority int64, predicate Filter) Filter {
	f := &priorityFilter{ExecutionTimeout: executionTimeout, RequestTimeout: requestTimeout, SchedulingPriority: schedulingPriority}
	f.singleFilterHolder = newSingleFilterHolder("util.filter.PriorityFilter", predicate, f)
	return f
}

type priorityFilter struct {
	*singleFilterHolder
	ExecutionTimeout   int64 `json:"executionTimeout"`
	RequestTimeout     int64 `json:"requestTimeout"`
	SchedulingPriority int64 `json:"schedulingPriority"`
}

func (f *priorityFilter) MarshalJSON() ([]byte, error) {
	if restricted(f.Filter, true, 0) || !ctl.ValidPriority(f.ExecutionTimeout, f.RequestTimeout, f.SchedulingPriority) {
		return nil, errors.New("invalid priority filter or scheduling options")
	}
	type wire priorityFilter
	return json.Marshal((*wire)(f))
}

func (f *priorityFilter) POFControl() ctl.Object {
	if restricted(f.Filter, true, 0) {
		return ctl.Object{}
	}
	return ctl.PriorityTask(87, f.ExecutionTimeout, f.RequestTimeout, f.SchedulingPriority, f.Filter)
}
