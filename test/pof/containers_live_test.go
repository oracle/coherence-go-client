/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLiveTaggedContainers(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s := accountSession(t, ctx, address, 2)
	for _, store := range []string{"pof", "java"} {
		t.Run(store+"/tagged", func(t *testing.T) {
			checkContainers(t, ctx, s, store, taggedValues(t))
		})
		t.Run(store+"/uniform", func(t *testing.T) {
			values := uniformValues(t)
			values["charMap"] = pof.UniformMap{
				KeyType: pof.UniformCharacter, ValueType: pof.UniformLong,
				Entries: pof.Map{{Key: pof.Character('a'), Value: int64(0)}, {Key: pof.Character('€'), Value: int64(1)}},
			}
			checkContainers(t, ctx, s, store, values)
		})
	}
	t.Run("pof/intervals", func(t *testing.T) {
		checkContainers(t, ctx, s, "pof", intervalValues())
	})
}

func checkContainers(t *testing.T, ctx context.Context, s *coherence.Session, store string, values map[string]any) {
	t.Helper()
	g := gomega.NewWithT(t)
	m, err := coherence.GetNamedMap[string, any](s, store+"-containers-"+uuid.NewString())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer m.Release()
	g.Expect(m.PutAll(ctx, values)).To(gomega.Succeed())
	if store == "java" {
		// Conversion materializes the containers and writes individually
		// tagged elements. Primitive arrays retain their component types.
		for key, value := range values {
			switch v := value.(type) {
			case pof.UniformCollection:
				values[key] = v.Values
			case pof.UniformArray:
				values[key] = pof.ObjectArray(v.Values)
			case pof.UniformMap:
				values[key] = v.Entries
			case pof.SparseArray:
				v.ElementType = 0
				values[key] = v
			}
		}
	}
	checkTypeRows(t, ctx, s, m, values)
	for key, expected := range values {
		got, err := m.Get(ctx, key)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(got).To(gomega.HaveValue(gomega.Equal(expected)), key)
		previous, err := m.Put(ctx, key, int32(0))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(previous).To(gomega.HaveValue(gomega.Equal(expected)), key)
		removed, err := m.Remove(ctx, key)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(removed).To(gomega.HaveValue(gomega.Equal(int32(0))), key)
	}
}
