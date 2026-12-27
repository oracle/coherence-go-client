/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Only the v2 reader may interpret index 2. The v1 editor preserves its
// opaque bytes and the original data version through Evolution.
type account struct {
	owner    string
	balance  int64
	currency string
	state    pof.Evolution
}

func registry(version int32) (*pof.Registry, error) {
	var r pof.Registry
	err := pof.RegisterEvolvable(&r, 10002, version, version,
		func(w *pof.Writer, a account) {
			w.Write(0, a.owner)
			w.Write(1, a.balance)
			if version == 2 {
				w.Write(2, a.currency)
			}
		}, func(r *pof.Reader) account {
			a := account{owner: pof.Read[string](r, 0), balance: pof.Read[int64](r, 1)}
			if version == 2 {
				a.currency = pof.Read[string](r, 2)
			}
			return a
		}, func(a *account) *pof.Evolution { return &a.state })
	return &r, err
}

func long(v any) (int64, error) {
	s, ok := v.(string)
	n, err := strconv.ParseInt(s, 10, 64)
	if !ok || err != nil || strconv.FormatInt(n, 10) != s {
		return 0, invalid("expected canonical signed int64 string")
	}
	return n, nil
}

func score(v any) (int32, error) {
	i, err := integer(v)
	if err != nil || int(int32(i)) != i {
		return 0, invalid("expected Integer score")
	}
	return int32(i), nil
}

func decode(format string, v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	if format == "json" {
		switch v.(type) {
		case string, bool:
			return v, nil
		case json.Number:
			return score(v)
		}
		return nil, invalid("expected JSON scalar")
	}
	o, ok := v.(object)
	if !ok {
		return nil, invalid("expected tagged POF value")
	}
	switch o["root"] {
	case "Integer":
		return score(o["value"])
	case "Long":
		return long(o["value"])
	case "String":
		if s, ok := o["value"].(string); ok {
			return s, nil
		}
	case "Boolean":
		if b, ok := o["value"].(bool); ok {
			return b, nil
		}
	case nil:
		if o["typeId"] != json.Number("10002") || o["version"] != json.Number("2") {
			return nil, unsupported("expected Account 10002 v2")
		}
		fields, _ := o["fields"].(object)
		owner, ok := fields["owner"].(string)
		currency, has := fields["currency"].(string)
		balance, err := long(fields["balance"])
		if !ok || !has || err != nil || len(fields) != 3 {
			return nil, invalid("expected owner, balance and currency")
		}
		return account{owner: owner, balance: balance, currency: currency}, nil
	}
	return nil, invalid("invalid POF root or payload")
}

func encode(format string, v any) (any, error) {
	if format == "json" || v == nil {
		return v, nil
	}
	var root string
	switch x := v.(type) {
	case account:
		return object{"typeId": 10002, "version": 2, "fields": object{"owner": x.owner, "balance": strconv.FormatInt(x.balance, 10), "currency": x.currency}}, nil
	case int32:
		root = "Integer"
	case int64:
		root = "Long"
		v = strconv.FormatInt(x, 10)
	case bool:
		root = "Boolean"
	case string:
		root = "String"
	default:
		return nil, fmt.Errorf("unexpected POF type %T", v)
	}
	return object{"root": root, "value": v}, nil
}

func presence(format string, v *any, present any) (object, error) {
	obj := object{"present": present}
	if present == false {
		return obj, nil
	}
	var value any
	if v != nil {
		value = *v
	}
	encoded, err := encode(format, value)
	obj["value"] = encoded
	return obj, err
}

func entries(format string, rows map[string]any) ([]object, error) {
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	result := make([]object, 0, len(rows))
	for _, k := range keys {
		val, err := encode(format, rows[k])
		if err != nil {
			return nil, err
		}
		result = append(result, object{"key": k, "value": val})
	}
	return result, nil
}

func predicate(format string, raw any) (filters.Filter, int32, error) {
	obj, ok := raw.(object)
	if !ok || obj["kind"] != "greaterThan" {
		return nil, 0, unsupported("expected greaterThan predicate")
	}
	v := obj["threshold"]
	if format == "pof" {
		if tagged, ok := v.(object); ok && tagged["root"] == "Integer" {
			v = tagged["value"]
		}
	}
	n, err := score(v)
	return filters.Greater(extractors.Identity[int32](), n), n, err
}
