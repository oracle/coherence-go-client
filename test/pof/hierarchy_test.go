/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/hierarchy.hex
var hierarchyFrames []byte

const (
	personID   = 10110
	regionID   = 10105
	employeeID = 10101
)

type OldPerson struct {
	pof.PortableState
	Name *string
}

type OldEmployee struct {
	OldPerson
	Balance int64
}

type Person struct {
	pof.PortableState
	Name   *string
	Active bool
}

type Region struct {
	Person
	City *string
}

type Employee struct {
	Region
	Balance int64
	Bonus   *int64
}

func hierarchyRegistry(t *testing.T, current bool) *pof.Registry {
	t.Helper()
	g := gomega.NewWithT(t)
	r := &pof.Registry{}
	name := pof.PortableField{Index: 0, Name: "Name"}
	balance := pof.PortableField{Index: 0, Name: "Balance"}
	if current {
		g.Expect(pof.RegisterPortable[Person](r, personID, 3, name, pof.PortableField{Index: 4, Name: "Active"})).To(gomega.Succeed())
		g.Expect(pof.RegisterPortable[Region](r, regionID, 1, pof.PortableField{Index: 0, Name: "City"})).To(gomega.Succeed())
		g.Expect(pof.RegisterPortable[Employee](r, employeeID, 5, balance, pof.PortableField{Index: 2, Name: "Bonus", Boxed: true})).To(gomega.Succeed())
	} else {
		g.Expect(pof.RegisterPortable[OldPerson](r, personID, 1, name)).To(gomega.Succeed())
		g.Expect(pof.RegisterPortable[OldEmployee](r, employeeID, 2, balance)).To(gomega.Succeed())
	}
	return r
}

func hierarchySamples(t *testing.T) map[string][]byte {
	t.Helper()
	g := gomega.NewWithT(t)
	g.Expect(fmt.Sprintf("%x", sha256.Sum256(hierarchyFrames))).To(gomega.Equal("028e78900abfa2a5acf0c2dd3bda6010f7ef374ca008648a24832e2c3837486b"))
	frames := make(map[string][]byte)
	for line := range strings.Lines(string(hierarchyFrames)) {
		name, data, _ := strings.Cut(strings.TrimSpace(line), " ")
		frame, err := hex.DecodeString(data)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		frames[name] = frame
	}
	return frames
}

func TestPortableHierarchy(t *testing.T) {
	g := gomega.NewWithT(t)
	frames := hierarchySamples(t)
	old := pof.NewSerializer[OldEmployee](pof.NewCodec(hierarchyRegistry(t, false)))
	codec := pof.NewCodec(hierarchyRegistry(t, true))
	current := pof.NewSerializer[Employee](codec)
	ada, london := "Ada", "London"
	one := int64(1)
	g.Expect(old.Serialize(OldEmployee{OldPerson: OldPerson{Name: &ada}, Balance: 1})).To(gomega.Equal(frames["old"]))
	g.Expect(pof.NewSerializer[Person](codec).Serialize(Person{})).To(gomega.Equal(frames["base"]))
	g.Expect(current.Serialize(Employee{})).To(gomega.Equal(frames["defaults"]))
	original := Employee{Region: Region{Person: Person{Name: &ada, Active: true}, City: &london}, Balance: 42, Bonus: &one}
	g.Expect(current.Serialize(original)).To(gomega.Equal(frames["new"]))
	value, err := current.DeserializeResult(frames["new"])
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(current.Serialize(*value)).To(gomega.Equal(frames["new"]))
	older, err := old.Deserialize(frames["new"])
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(older.DataVersion()).To(gomega.Equal(int32(5)))
	g.Expect(older.DataVersionFor(regionID)).To(gomega.Equal(int32(1)))
	g.Expect(older.DataVersionFor(personID)).To(gomega.Equal(int32(3)))
	g.Expect(old.Serialize(*older)).To(gomega.Equal(frames["new"]))
	newer, err := current.Deserialize(frames["old"])
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(newer.DataVersion()).To(gomega.Equal(int32(2)))
	g.Expect(newer.DataVersionFor(regionID)).To(gomega.BeZero())
	g.Expect(newer.DataVersionFor(personID)).To(gomega.Equal(int32(1)))
	g.Expect(newer.Active).To(gomega.BeFalse())
	g.Expect(newer.Bonus).To(gomega.BeNil())
	g.Expect(newer.City).To(gomega.BeNil())
}

func TestLivePortableHierarchy(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires split-member POF storage")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	open := func(reg *pof.Registry) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithFormat("pof"),
			coherence.WithPlainText(), coherence.WithPOFRegistry(reg))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		checkNegotiated(t, s, "pof")
		return s
	}
	name := "pof-hierarchy-" + uuid.NewString()
	oldRegistry, newRegistry := hierarchyRegistry(t, false), hierarchyRegistry(t, true)
	old, err := coherence.GetNamedCache[string, OldEmployee](open(oldRegistry), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	current, err := coherence.GetNamedCache[string, Employee](open(newRegistry), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	raw, err := coherence.GetNamedCache[string, pof.RawValue](open(nil), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	frames := hierarchySamples(t)
	stored := func(key, expected string) string {
		t.Helper()
		frame, err := raw.Get(ctx, key)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(frame).NotTo(gomega.BeNil())
		g.Expect(frame.Bytes()).To(gomega.Equal(frames[expected]))
		return hex.EncodeToString(frame.Bytes())
	}

	ada, london, grace := "Ada", "London", "Grace"
	one := int64(1)
	original := Employee{Region: Region{Person: Person{Name: &ada, Active: true}, City: &london}, Balance: 42, Bonus: &one}
	g.Expect(current.Put(ctx, "a", original)).To(gomega.BeNil())
	stored("a", "new")
	before, err := old.Get(ctx, "a")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(*before.Name).To(gomega.Equal(ada))
	g.Expect(before.Balance).To(gomega.Equal(int64(42)))
	before.Name, before.Balance = &grace, 43
	g.Expect(old.Put(ctx, "a", *before)).To(gomega.HaveValue(gomega.HaveField("Balance", int64(42))))
	first := stored("a", "oldEdit")
	check, err := current.Get(ctx, "a")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(*check.Name).To(gomega.Equal(grace))
	g.Expect(*check.City).To(gomega.Equal(london))
	g.Expect(*check.Bonus).To(gomega.Equal(one))
	g.Expect(check.Active).To(gomega.BeTrue())

	g.Expect(old.Put(ctx, "b", OldEmployee{OldPerson: OldPerson{Name: &ada}, Balance: 1})).To(gomega.BeNil())
	stored("b", "old")
	upgrade, err := current.Get(ctx, "b")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(upgrade.City).To(gomega.BeNil())
	lin, paris, zero := "Lin", "Paris", int64(0)
	upgrade.Name, upgrade.City, upgrade.Active, upgrade.Balance, upgrade.Bonus = &lin, &paris, true, 0, &zero
	_, err = current.Put(ctx, "b", *upgrade)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	second := stored("b", "upgrade")
	prior, err := old.Get(ctx, "b")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	prior.Balance = 7
	_, err = old.Put(ctx, "b", *prior)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	third := stored("b", "secondEdit")
	fmt.Println("HIERARCHY", first, second, third)
}
