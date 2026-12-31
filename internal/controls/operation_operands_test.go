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

const identityOperand = `{"@class":"extractor.IdentityExtractor"}`
const updaterOperand = `{"@class":"extractor.UniversalUpdater","name":"score"}`
const compositeOperand = `{"@class":"extractor.CompositeUpdater","extractor":` + identityOperand + `,"updater":` + updaterOperand + `}`

func operationControl(name, fields string) string {
	if fields != "" {
		fields = "," + fields
	}
	return `{"@class":"` + name + `"` + fields + `}`
}

func TestJSONOperationOperands(t *testing.T) {
	for _, tc := range []struct{ name, field string }{
		{"processor.NumberIncrementor", "increment"}, {"util.processor.NumberMultiplier", "multiplier"},
	} {
		for _, operand := range []string{"", "null", `false`, `"1"`, `[]`, `{}`, `{"@class":null}`} {
			fields := ""
			if operand != "" {
				fields = `"` + tc.field + `":` + operand
			}
			if err := ValidateJSON([]byte(operationControl(tc.name, fields)), "processor"); err == nil {
				t.Errorf("accepted %s %s", tc.name, operand)
			}
		}
		for _, operand := range []string{`0`, `-0`, `2.5`, `9007199254740993`, `1e300`,
			`{"@class":"math.BigInteger","value":"9007199254740993"}`,
			`{"@class":"math.BigDec","value":"0.00"}`,
			`{"@class":"example.Number","filter":null,"increment":null}`} {
			for _, manipulator := range []string{"", `,"manipulator":null`, `,"manipulator":` + compositeOperand,
				`,"manipulator":{"@class":"processor.PropertyManipulator","name":"Child.Score","useIsPrefix":true}`,
				`,"manipulator":{"@class":"example.Manipulator","extractor":null}`} {
				raw := operationControl(tc.name, `"`+tc.field+`":`+operand+manipulator)
				if err := ValidateJSON([]byte(raw), "processor"); err != nil {
					t.Errorf("rejected %s: %v", raw, err)
				}
			}
		}
	}
}

func TestJSONUpdaterRoles(t *testing.T) {
	for _, role := range []string{"updater", "manipulator", ""} {
		if err := ValidateJSON([]byte(compositeOperand), role); err != nil {
			t.Errorf("composite %q: %v", role, err)
		}
	}
	for _, role := range []string{"extractor", "processor", "filter", "comparator"} {
		if ValidateJSON([]byte(compositeOperand), role) == nil {
			t.Errorf("composite accepted as %s", role)
		}
	}
	for _, class := range []string{"extractor.UniversalUpdater", "extractor.ReflectionUpdater", "extractor.PofUpdater"} {
		raw := operationControl(class, `"name":"score"`)
		if err := ValidateJSON([]byte(raw), "updater"); err != nil {
			t.Errorf("updater %s: %v", class, err)
		}
		for _, role := range []string{"extractor", "manipulator", "processor"} {
			if ValidateJSON([]byte(raw), role) == nil {
				t.Errorf("%s accepted as %s", class, role)
			}
		}
	}
	for _, fields := range []string{"", `"extractor":null,"updater":` + updaterOperand,
		`"extractor":` + identityOperand + `,"updater":null`,
		`"extractor":` + updaterOperand + `,"updater":` + updaterOperand,
		`"extractor":` + identityOperand + `,"updater":` + identityOperand} {
		if ValidateJSON([]byte(operationControl("extractor.CompositeUpdater", fields)), "manipulator") == nil {
			t.Errorf("accepted incomplete/wrong-role composite %s", fields)
		}
	}
	for _, fields := range []string{"", `"name":null`, `"name":""`, `"name":1`} {
		if ValidateJSON([]byte(operationControl("extractor.UniversalUpdater", fields)), "updater") == nil {
			t.Errorf("accepted updater name %s", fields)
		}
	}
	// A literal universal updater name is not a JavaBean path.
	for _, name := range []string{`"child.score"`, `"setScore()"`, `" a "`} {
		if err := ValidateJSON([]byte(operationControl("extractor.UniversalUpdater", `"name":`+name)), "updater"); err != nil {
			t.Errorf("literal updater %s: %v", name, err)
		}
	}
	for _, name := range []string{`null`, `""`, `"Child..Score"`, `"Child.Score()"`, `" Child.Score"`, `"Child.\tScore"`, `"Child,Score"`} {
		if ValidateJSON([]byte(operationControl("processor.PropertyManipulator", `"name":`+name)), "manipulator") == nil {
			t.Errorf("accepted bean path %s", name)
		}
	}
	bean := operationControl("processor.PropertyManipulator", `"name":"Child.Score"`)
	for _, role := range []string{"processor", "updater", "extractor"} {
		if ValidateJSON([]byte(bean), role) == nil {
			t.Errorf("bean accepted as %s", role)
		}
	}
}

func TestJSONWholeValueUpdaterAndMethod(t *testing.T) {
	for _, updater := range []string{"", `"updater":null`, `"updater":` + compositeOperand,
		`"updater":{"@class":"example.Updater","filter":null}`} {
		for _, value := range []string{"", `"value":null`, `"value":0`, `"value":false`,
			`"value":{"@class":"processor.NumberIncrementor","increment":null}`} {
			fields := strings.Trim(updater+","+value, ",")
			if err := ValidateJSON([]byte(operationControl("processor.UpdaterProcessor", fields)), "processor"); err != nil {
				t.Errorf("whole/nullable update %s: %v", fields, err)
			}
		}
	}
	for _, raw := range []string{identityOperand, `false`, `"updater"`, `{"@class":"processor.PropertyManipulator","name":"Score"}`} {
		if ValidateJSON([]byte(operationControl("processor.UpdaterProcessor", `"updater":`+raw)), "processor") == nil {
			t.Errorf("accepted updater %s", raw)
		}
	}
	for _, fields := range []string{"", `"methodName":null`, `"methodName":""`, `"methodName":7`,
		`"methodName":"apply","args":{}`, `"methodName":"apply","args":false`, `"methodName":"apply","args":"one"`} {
		if ValidateJSON([]byte(operationControl("processor.MethodInvocationProcessor", fields)), "processor") == nil {
			t.Errorf("accepted method %s", fields)
		}
	}
	for _, args := range []string{"", `,"args":null`, `,"args":[]`,
		`,"args":[null,0,false,"",{"@class":"processor.NumberIncrementor","increment":null}]`} {
		if err := ValidateJSON([]byte(operationControl("processor.MethodInvocationProcessor", `"methodName":"apply"`+args)), "processor"); err != nil {
			t.Errorf("method args %s: %v", args, err)
		}
	}
}

func TestJSONOperationSharedBudget(t *testing.T) {
	raw := []byte(operationControl("processor.NumberIncrementor", `"increment":0,"manipulator":`+compositeOperand))
	budget := controlBudget(4) // processor, manipulator, extractor, updater
	if err := budget.check(raw, "processor", 0); err != nil || budget != 0 {
		t.Fatalf("shared budget %d: %v", budget, err)
	}
	budget = 3
	if budget.check(raw, "processor", 0) == nil {
		t.Fatal("operation children bypassed shared budget")
	}
	deep := updaterOperand
	for range 64 {
		deep = operationControl("extractor.CompositeUpdater", `"extractor":`+identityOperand+`,"updater":`+deep)
	}
	if ValidateJSON([]byte(deep), "updater") == nil {
		t.Fatal("accepted excessive nested updaters")
	}
}
