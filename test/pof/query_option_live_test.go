/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveQueryOptions(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				g := gomega.NewWithT(t)
				s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer s.Close()
				checkNegotiated(t, s, format)
				m, err := coherence.GetNamedMap[string, any](s, store+"-query-options-"+uuid.NewString())
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
				g.Expect(m.PutAll(ctx, map[string]any{"a": "xx", "b": "xx", "c": "x", "d": "zzzz"})).To(gomega.Succeed())
				word := extractors.Identity[string]()
				length := extractors.Extract[int32]("length()")
				top := a.TopValuesBy(word, extractors.Inverse[string](), 3)
				g.Expect(coherence.Aggregate(ctx, m, top)).To(gomega.HaveValue(gomega.Equal([]string{"x", "xx", "xx"})))
				g.Expect(coherence.AggregateFilter(ctx, m, filters.Never(), top)).To(gomega.HaveValue(gomega.BeEmpty()))
				compare := extractors.Compare[int32](length, length)
				g.Expect(coherence.AggregateFilter(ctx, m, filters.Equal(compare, 0), a.Count())).To(gomega.HaveValue(gomega.Equal(int64(4))))
				reverse := extractors.Compare[int32](word, extractors.Extract[string]("toUpperCase()"), extractors.Inverse[string]())
				g.Expect(coherence.AggregateFilter(ctx, m, filters.Less(reverse, 0), a.Count())).To(gomega.HaveValue(gomega.Equal(int64(4))))
				group := a.GroupByMulti(a.Count(), word, length)
				result, err := coherence.Aggregate(ctx, m, group)
				if err != nil && format == "json" && store == "pof" && knownTupleError(s.GetProtocolVersion() == 0, err) {
					g.Expect(result).To(gomega.BeNil())
					g.Expect(coherence.Aggregate(ctx, m, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(4))))
					t.Log("Verified mixed-format tuple serialization error and session reuse")
					return
				}
				g.Expect(err).NotTo(gomega.HaveOccurred())
				number := func(n int32) any {
					if format == "json" {
						return json.Number(strconv.Itoa(int(n)))
					}
					return n
				}
				g.Expect(result.Entries).To(gomega.ConsistOf([]a.TupleGroup[int64]{
					{Key: []any{"x", number(1)}, Value: 1}, {Key: []any{"xx", number(2)}, Value: 2}, {Key: []any{"zzzz", number(4)}, Value: 1},
				}))
				g.Expect(m.Clear(ctx)).To(gomega.Succeed())
				_, err = m.Put(ctx, "null", nil)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				byEntry := a.GroupByMulti(a.Count(), extractors.Key[string](), word)
				g.Expect(coherence.Aggregate(ctx, m, byEntry)).To(gomega.HaveField("Entries", []a.TupleGroup[int64]{{Key: []any{"null", nil}, Value: 1}}))
			})
		}
	}
}

// Test-only fingerprints of the four stock cores where the JSON proxy
// could not return a list-keyed group from POF storage. Any other failure
// (including the same failure on a new build) must fail the test.
func knownTupleError(v0 bool, err error) bool {
	const binding = "Failed to serialize object of type class java.lang.Object"
	const internal = "internal gRPC request failed"
	var message string
	switch os.Getenv("GO_POF_TEST_CORE_SHA256") {
	case "4353be734cad788209355a5f369e5551d5bbb43ec9d02d731791e0258063b403", // 14.1.2-0-10
		"a74e7c68e78350076a94713cac6751409fb093e4ea03140fd6b73806260a1fc9": // 15.1.1-0-6
		message = binding
		if v0 {
			message = "com.oracle.coherence.io.json.genson.JsonBindingException: " + message
		}
	case "fb3532ae13df03777ae1fffa3c2f52af25f18f6c49982b891b3a19a2a8035054", // 26.1.0-0-0
		"1c973969ab3a469d4aa9d7a4d9a1d6841fb2063ff8766252160f19df6f6fa4cf": // 26.10
		message = internal
	default:
		return false
	}
	if v0 {
		return err.Error() == "rpc error: code = Internal desc = "+message
	}
	return err.Error() == "error: "+message
}
