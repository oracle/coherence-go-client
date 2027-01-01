/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// JSONAggregate derives known result containers from final request bytes.
// Normal control validation has already checked child roles and budgets.
func JSONAggregate(data []byte) (*pofwire.Aggregate, error) {
	if err := ValidateJSON(data, "aggregator"); err != nil {
		return nil, err
	}
	budget := 65536
	return jsonAggregate(data, 0, &budget)
}

func jsonAggregate(data []byte, depth int, budget *int) (*pofwire.Aggregate, error) {
	if depth >= 64 || *budget <= 0 {
		return nil, fmt.Errorf("aggregate control limit exceeded")
	}
	*budget--
	f, err := controlFields(data)
	if err != nil {
		return nil, err
	}
	var name string
	if err = json.Unmarshal(f["@class"], &name); err != nil {
		return nil, err
	}
	p := &pofwire.Aggregate{}
	switch strings.TrimPrefix(name, "util.") {
	case "aggregator.PriorityAggregator":
		child, err := jsonAggregate(f["aggregator"], depth+1, budget)
		if err == nil && child != nil && child.Kind == "record" {
			err = fmt.Errorf("QueryRecorder must be standalone")
		}
		return child, err
	case "aggregator.CompositeAggregator":
		p.Kind = "composite"
		var parts []json.RawMessage
		if err = json.Unmarshal(f["aggregators"], &parts); err != nil || len(parts) == 0 || len(parts) > *budget {
			return nil, fmt.Errorf("invalid composite aggregate children")
		}
		p.Parts = make([]*pofwire.Aggregate, len(parts))
		for i, child := range parts {
			if p.Parts[i], err = jsonAggregate(child, depth+1, budget); err != nil {
				return nil, err
			}
		}
	case "aggregator.GroupAggregator":
		p.Kind = "group"
		p.Child, err = jsonAggregate(f["aggregator"], depth+1, budget)
		if err != nil {
			return nil, err
		}
		var extractor struct {
			Name  string            `json:"@class"`
			Parts []json.RawMessage `json:"extractors"`
		}
		if err = json.Unmarshal(f["extractor"], &extractor); err != nil {
			return nil, err
		}
		if strings.TrimPrefix(extractor.Name, "util.") == "extractor.MultiExtractor" {
			p.Width = len(extractor.Parts)
		}
	case "aggregator.ReducerAggregator":
		p.Kind = "reducer"
	case "aggregator.DistinctValues":
		p.Kind = "list"
	case "aggregator.TopNAggregator":
		p.Kind = "top"
		if err = json.Unmarshal(f["results"], &p.Limit); err != nil || p.Limit <= 0 || p.Limit > 2147483647 {
			return nil, fmt.Errorf("invalid aggregate result limit")
		}
	case "aggregator.LongMin", "aggregator.LongMax", "aggregator.LongSum":
		p.Kind = "long"
	case "aggregator.DoubleMin", "aggregator.DoubleMax", "aggregator.DoubleSum", "aggregator.DoubleAverage":
		p.Kind = "double"
	case "aggregator.QueryRecorder":
		p.Kind = "record"
		var mode struct {
			Enum string `json:"enum"`
		}
		if err = json.Unmarshal(f["type"], &mode); err != nil || mode.Enum != "EXPLAIN" && mode.Enum != "TRACE" {
			return nil, fmt.Errorf("invalid query recorder mode")
		}
		p.Mode = mode.Enum
	default:
		return nil, nil
	}
	return p, nil
}
