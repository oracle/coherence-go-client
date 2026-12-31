/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLogicalIdentities(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		s := &Session{sessOpts: &SessionOptions{Format: format}, genericSerializer: NewSerializer[any](format), pofCodec: pof.NewCodec(nil)}
		encode := func(f filters.Filter) []byte {
			t.Helper()
			data, err := s.serializeControl(f)
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
		var none []filters.Filter
		for _, pair := range [][2]filters.Filter{
			{filters.All(none...), filters.Always()},
			{filters.Any(none...), filters.Never()},
			{filters.Not(filters.Any()), filters.Not(filters.Never())},
			{filters.All().And(filters.Any()), filters.And(filters.Always(), filters.Never())},
		} {
			if !bytes.Equal(encode(pair[0]), encode(pair[1])) {
				t.Errorf("%s identity for %T", format, pair[0])
			}
		}
	}
}
