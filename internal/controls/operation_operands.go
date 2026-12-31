/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
)

// Some built-ins live in a package that does not describe their control role.
// CompositeUpdater implements both ValueUpdater and ValueManipulator, never
// ValueExtractor. Unknown application aliases retain their existing handling.
func controlCategory(name, role string) string {
	switch name {
	case "NullEntryProcessor":
		return "processor"
	case "extractor.CompositeUpdater":
		if role == "manipulator" {
			return role
		}
		return "updater"
	case "extractor.UniversalUpdater", "extractor.ReflectionUpdater", "extractor.PofUpdater":
		return "updater"
	case "processor.PropertyManipulator":
		return "manipulator"
	default:
		category, _, _ := strings.Cut(name, ".")
		return category
	}
}

func (b *controlBudget) checkOperationOperands(name string, fields map[string]json.RawMessage, depth int) error {
	switch name {
	case "processor.NumberIncrementor", "processor.NumberMultiplier":
		operand := "increment"
		if name == "processor.NumberMultiplier" {
			operand = "multiplier"
		}
		if !numericOperand(fields[operand]) {
			return fmt.Errorf("%s.%s requires a JSON number or tagged numeric value", name, operand)
		}
		return b.optionalOperationChild(name, fields, "manipulator", depth)
	case "processor.UpdaterProcessor":
		// A null updater replaces the whole entry, including with a null
		// value. Neither value nor method arguments are control children.
		return b.optionalOperationChild(name, fields, "updater", depth)
	case "extractor.UniversalUpdater":
		if !nonemptyJSONString(fields["name"]) {
			return errors.New("universal updater requires a name")
		}
	case "processor.PropertyManipulator":
		var path string
		if json.Unmarshal(fields["name"], &path) != nil {
			return errors.New("property manipulator requires a JavaBean path")
		}
		for part := range strings.SplitSeq(path, ".") {
			if part == "" || strings.ContainsAny(part, "(),") || strings.IndexFunc(part, unicode.IsSpace) >= 0 {
				return errors.New("property manipulator requires a JavaBean path")
			}
		}
	case "processor.MethodInvocationProcessor":
		if !nonemptyJSONString(fields["methodName"]) {
			return errors.New("method invocation requires a method name")
		}
		args := bytes.TrimSpace(fields["args"])
		if !missingProposal(args) && args[0] != '[' {
			return errors.New("method invocation arguments must be an array or null")
		}
	}
	return nil
}

func (b *controlBudget) optionalOperationChild(name string, fields map[string]json.RawMessage, role string, depth int) error {
	raw := bytes.TrimSpace(fields[role])
	if missingProposal(raw) {
		return nil
	}
	if err := b.check(raw, role, depth+1); err != nil {
		return fmt.Errorf("%s.%s: %w", name, role, err)
	}
	return nil
}

func nonemptyJSONString(raw json.RawMessage) bool {
	var value string
	return json.Unmarshal(raw, &value) == nil && value != ""
}

// The JSON parser already checked number syntax. Keep exact numeric tokens,
// including wide integers, and do not impose the POF primitive whitelist.
// A registered numeric alias is server-owned; its payload remains opaque.
func numericOperand(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return false
	}
	if raw[0] == '-' || raw[0] >= '0' && raw[0] <= '9' {
		return true
	}
	fields, err := controlFields(raw)
	if err != nil {
		return false
	}
	var alias string
	return json.Unmarshal(fields["@class"], &alias) == nil && strings.TrimSpace(alias) != ""
}
