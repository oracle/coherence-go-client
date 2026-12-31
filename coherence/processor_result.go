/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	"github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

type preparedProcessor struct {
	frame []byte
	shape *pofwire.Composite
}

func (s *Session) serializeProcessor(proc processors.Processor) (preparedProcessor, error) {
	if s.sessOpts.Format != "pof" && controls.Missing(proc) {
		return preparedProcessor{}, errors.New("invocation requires a processor")
	}
	frame, err := s.serializeControl(proc)
	if err != nil {
		return preparedProcessor{}, err
	}
	return preparedProcessor{frame, pofwire.ResultOf(proc)}, nil
}

func invocationDecoder[R any](s *Session, p preparedProcessor) func([]byte) (*R, error) {
	decode := processorDecoder[R](s)
	if p.shape == nil {
		return decode
	}
	return func(data []byte) (*R, error) {
		if len(data) == 0 {
			if p.shape.Optional {
				return nil, nil
			}
			return nil, errors.New("missing composite processor result")
		}
		if s.sessOpts.Format == "pof" {
			if err := pof.ValidateCompositeResult(data, p.shape); err != nil {
				return nil, err
			}
		} else {
			if data[0] != jsonSerializationPrefix {
				return nil, errors.New("invalid composite result prefix")
			}
			if err := checkCompositeJSON(data[1:], p.shape); err != nil {
				return nil, err
			}
		}
		return decode(data)
	}
}

func checkCompositeJSON(raw []byte, shape *pofwire.Composite) error {
	if shape.Optional && bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return fmt.Errorf("expected composite processor array: %w", err)
	}
	if len(items) != len(shape.Steps) {
		return fmt.Errorf("expected %d processor results, got %d", len(shape.Steps), len(items))
	}
	for i, step := range shape.Steps {
		if step != nil {
			if err := checkCompositeJSON(items[i], step); err != nil {
				return fmt.Errorf("processor result %d: %w", i, err)
			}
		}
	}
	return nil
}
