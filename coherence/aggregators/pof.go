/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
)

func (*countAggregator) POFControl() ctl.Object { return ctl.New(28) }

// Java Count returns Integer. Only this aggregator widens its result to
// the int64 promised by the existing Go API.
func (*countAggregator) DecodePOFResult(data []byte) (*int64, error) {
	n, err := pof.NewSerializer[int32](nil).Deserialize(data)
	if err != nil || n == nil {
		return nil, err
	}
	count := int64(*n)
	return &count, nil
}
