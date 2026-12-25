/*
 * Copyright (c) 2024, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package standalone

import (
	"context"
	"os"
	"strconv"
	"testing"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
)

// These tests assume a cluster with gRPC proxies and NameService on localhost:7574.

// TestNsLookupGrpcAddresses tests NsLookupGrpcAddresses.
func TestNsLookupGrpcAddresses(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	expected := 3
	if value := os.Getenv("COHERENCE_EXPECTED_GRPC_PROXIES"); value != "" {
		count, err := strconv.Atoi(value)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(count).To(gomega.BeNumerically(">", 0))
		expected = count
	}

	results, err := coherence.NsLookupGrpcAddresses("127.0.0.1:7574")
	g.Expect(err).To(gomega.Not(gomega.HaveOccurred()))
	g.Expect(results).To(gomega.HaveLen(expected))

	_, err = coherence.NsLookupGrpcAddresses("rubbish")
	g.Expect(err).To(gomega.HaveOccurred())
}

// TestNsLookupGrpcAddresses tests NsLookupGrpcAddresses.
func TestConnectingUsingNSResolver(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	ctx := context.Background()
	t.Setenv("COHERENCE_LOG_LEVEL", "DEBUG")

	session, err := coherence.NewSession(ctx, coherence.WithPlainText(), coherence.WithAddress("coherence:///localhost:7574"))
	g.Expect(err).To(gomega.Not(gomega.HaveOccurred()))

	defer session.Close()
	RunNSTestWithNamedMap(ctx, g, session, "grpc-ns-test")
}

func RunNSTestWithNamedMap(ctx context.Context, g *gomega.WithT, session *coherence.Session, cache string) {
	namedMap, err := coherence.GetNamedMap[string, string](session, cache)
	g.Expect(err).To(gomega.Not(gomega.HaveOccurred()))
	defer func() {
		_ = namedMap.Destroy(ctx)
	}()

	_, err = namedMap.Put(ctx, "one", "ONE")
	g.Expect(err).To(gomega.Not(gomega.HaveOccurred()))

	value, err := namedMap.Get(ctx, "one")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(value).NotTo(gomega.BeNil())
	g.Expect(*value).To(gomega.Equal("ONE"))

	size, err := namedMap.Size(ctx)
	g.Expect(err).To(gomega.Not(gomega.HaveOccurred()))
	g.Expect(size).To(gomega.Equal(1))
}
