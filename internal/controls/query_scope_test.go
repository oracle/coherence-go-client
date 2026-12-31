/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

import (
	"strings"
	"testing"
)

const alwaysQueryChild = `"filter":{"@class":"filter.AlwaysFilter"}`

func queryControl(name, operands string) string {
	return `{"@class":"` + name + `",` + alwaysQueryChild + `,` + operands + `}`
}

func TestJSONQueryIdentity(t *testing.T) {
	keys := []string{`"a"`, `9007199254740992`, `9007199254740993`, `true`, `1`,
		`{"@class":"math.BigInteger","value":"1"}`, `{"id":1,"tenant":"east"}`, `{"tenant":"east","id":1}`}
	raw := queryControl("util.filter.InKeySetFilter", `"keys":["\u0061",`+strings.Join(keys[1:], ",")+`]`)
	scope, err := ValidateJSONQuery([]byte(raw))
	if err != nil || len(scope.Keys) != len(keys) || scope.PartitionScoped {
		t.Fatalf("scope %#v: %v", scope, err)
	}
	for _, key := range keys {
		if _, ok := scope.Keys[key]; !ok {
			t.Fatalf("lost exact key %s", key)
		}
	}
	empty, err := ValidateJSONQuery([]byte(queryControl("filter.InKeySetFilter", `"keys":[]`)))
	if err != nil || empty.Keys == nil || len(empty.Keys) != 0 {
		t.Fatalf("empty selection %#v: %v", empty, err)
	}
	for _, raw := range []string{`{"@class":"filter.AlwaysFilter"}`, `{"@class":"example.Filter","keys":null,"filter":null}`} {
		scope, err := ValidateJSONQuery([]byte(raw))
		if err != nil || scope.Keys != nil || scope.PartitionScoped {
			t.Fatalf("opaque/unrestricted %s: %#v %v", raw, scope, err)
		}
	}
}

func TestJSONQueryContexts(t *testing.T) {
	for _, root := range []string{
		queryControl("filter.InKeySetFilter", `"keys":["a"]`),
		queryControl("util.filter.KeyAssociatedFilter", `"hostKey":0`),
		queryControl("filter.PartitionedFilter", `"partitions":{"@class":"net.partition.PartitionSet","partitionCount":1,"markedCount":1,"bits":[1],"tailMask":1}`),
		queryControl("util.filter.LimitFilter", `"pageSize":2,"page":0`),
	} {
		if _, err := ValidateJSONQuery([]byte(root)); err != nil {
			t.Fatalf("root %s: %v", root, err)
		}
		for _, role := range []string{"filter", "event", "processor", ""} {
			if ValidateJSON([]byte(root), role) == nil {
				t.Fatalf("accepted selector in %q", role)
			}
		}
		for _, wrapper := range []string{
			`{"@class":"filter.NotFilter","filter":%s}`,
			`{"@class":"filter.AllFilter","filters":[%s]}`,
			`{"@class":"filter.PriorityFilter","filter":%s}`,
			`{"@class":"filter.InKeySetFilter","keys":["a"],"filter":%s}`,
			`{"@class":"filter.LimitFilter","pageSize":2,"filter":%s}`,
		} {
			raw := strings.Replace(wrapper, "%s", root, 1)
			if _, err := ValidateJSONQuery([]byte(raw)); err == nil {
				t.Fatalf("accepted nested selector: %s", raw)
			}
		}
	}
}

func TestJSONQueryOperands(t *testing.T) {
	for _, operand := range []string{`"missing":[]`, `"keys":null`, `"keys":{}`, `"keys":[null]`,
		`"keys":["a","\u0061"]`, `"keys":[{"a":1,"a":2}]`, `"keys":[-0]`, `"keys":["\ud800"]`} {
		if _, err := ValidateJSONQuery([]byte(queryControl("filter.InKeySetFilter", operand))); err == nil {
			t.Fatalf("accepted keys %s", operand)
		}
	}
	for _, operand := range []string{`"missing":0`, `"hostKey":null`, `"hostKey":-0`, `"hostKey":{"a":1,"a":2}`} {
		if _, err := ValidateJSONQuery([]byte(queryControl("filter.KeyAssociatedFilter", operand))); err == nil {
			t.Fatalf("accepted anchor %s", operand)
		}
	}
	for _, operand := range []string{`"hostKey":false`, `"hostKey":0`, `"hostKey":""`, `"hostKey":{"tenant":"east","id":1}`} {
		scope, err := ValidateJSONQuery([]byte(queryControl("filter.KeyAssociatedFilter", operand)))
		if err != nil || !scope.PartitionScoped || scope.Keys != nil {
			t.Fatalf("anchor %s: %#v %v", operand, scope, err)
		}
	}
	tooMany := queryControl("filter.InKeySetFilter", `"keys":[`+strings.Repeat(`"a",`, 65536)+`"b"]`)
	if _, err := ValidateJSONQuery([]byte(tooMany)); err == nil {
		t.Fatal("accepted oversized key selection")
	}
}

func TestJSONPartitionScope(t *testing.T) {
	valid := `{"@class":"net.partition.PartitionSet","partitionCount":65,"markedCount":2,"bits":[-9223372036854775808,1],"tailMask":1}`
	scope, err := ValidateJSONQuery([]byte(queryControl("filter.PartitionedFilter", `"partitions":`+valid)))
	if err != nil || !scope.PartitionScoped || scope.Keys != nil {
		t.Fatalf("signed partition bits: %#v %v", scope, err)
	}
	lazy := strings.Replace(valid, `"markedCount":2`, `"markedCount":-1`, 1)
	if _, err := ValidateJSONQuery([]byte(queryControl("filter.PartitionedFilter", `"partitions":`+lazy))); err != nil {
		t.Fatalf("lazy Java cardinality: %v", err)
	}
	for _, mask := range []string{"null", `{}`, strings.Replace(valid, `65`, `0`, 1), strings.Replace(valid, `65`, `65536`, 1),
		strings.Replace(valid, `"markedCount":2`, `"markedCount":-2`, 1),
		strings.Replace(valid, `"markedCount":2`, `"markedCount":1`, 1), strings.Replace(valid, `"markedCount":2`, `"markedCount":null`, 1),
		strings.Replace(valid, `"tailMask":1`, `"tailMask":-1`, 1), strings.Replace(valid, `"tailMask":1`, `"tailMask":null`, 1),
		strings.Replace(valid, `,1]`, `,2]`, 1), strings.Replace(valid, `,1]`, `]`, 1),
		strings.Replace(valid, `-9223372036854775808`, `null`, 1), strings.Replace(valid, `-9223372036854775808`, `1.5`, 1)} {
		if _, err := ValidateJSONQuery([]byte(queryControl("filter.PartitionedFilter", `"partitions":`+mask))); err == nil {
			t.Fatalf("accepted mask %s", mask)
		}
	}
}
