/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// A stock proxy can be ready and carry the original requests while lacking
// owner evidence. Requiring guards must never fall back to those requests.
func guarded(ctx context.Context, addr string, version int32) {
	s := must(coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(),
		coherence.WithFormat("pof"), coherence.WithGuardedCacheOperations()))
	defer closeSession(s)
	m := must(coherence.GetNamedCache[string, string](s, "guarded"))
	defer m.Release()
	require(s.GetProtocolVersion() == version && must(m.IsReady(ctx)), "guarded cache readiness")
	before := s.Capabilities()
	ids := []coherence.CacheOperation{
		coherence.OperationBulkExpiry, coherence.OperationConditionalExpiry,
		coherence.OperationContinuousAggregation, coherence.OperationOrderedPages,
		coherence.OperationManagedTrigger,
	}
	report := must(coherence.ProbeCacheCapabilities(ctx, m, ids...))
	require(len(report) == len(ids), "short capability report")
	var service int32
	if version == 1 {
		service = 2
	}
	for i, r := range report {
		available := ids[i] == coherence.OperationBulkExpiry || ids[i] == coherence.OperationConditionalExpiry ||
			(ids[i] == coherence.OperationContinuousAggregation && service == 2)
		require(r.Operation == ids[i] && r.Effective == coherence.CapabilityUnknown && r.CacheServiceVersion == service,
			"unexpected owner evidence or service version")
		require(r.ClientSupported == (ids[i] != coherence.OperationManagedTrigger) && r.ProtocolSupported == available,
			"unexpected stock operation profile")
	}
	require(!report[0].DeploymentAllowed && !report[1].DeploymentAllowed, "unverified expiry admitted")
	bulk := m.PutAllWithExpiry(ctx, map[string]string{"bulk": "unexpected"}, coherence.ExpiryNever)
	_, conditional := m.PutIfAbsentWithExpiry(ctx, "conditional", "unexpected", time.Minute)
	require(!errors.Is(bulk, coherence.ErrUncertainMutation) && !errors.Is(conditional, coherence.ErrUncertainMutation), "ambiguous local refusal")
	if version == 0 {
		require(errors.Is(bulk, coherence.ErrUnsupportedOperation) && errors.Is(conditional, coherence.ErrUnsupportedOperation), "unguarded v0 write")
	} else {
		require(errors.Is(bulk, coherence.ErrBulkExpiryUnsupported) && errors.Is(conditional, coherence.ErrConditionalExpiryUnsupported), "bypassed expiry policy")
	}
	count, err := coherence.NewContinuousAggregation(m, filters.Always(), aggregators.Count())
	if version == 1 {
		check(err)
		err = count.Register(ctx)
		require(errors.Is(err, coherence.ErrUnsupportedOperation) && !errors.Is(err, coherence.ErrUncertainMutation), "unguarded v2 register")
	} else {
		require(errors.Is(err, coherence.ErrContinuousAggregationUnsupported), "v0 registration")
	}
	require(must(m.IsEmpty(ctx)) && before == s.Capabilities(), "operation refusal mutated cache or session")
	check(m.PutAll(ctx, map[string]string{"ordinary": "ok"}))
	equal(must(m.Get(ctx, "ordinary")), "ok")
	fmt.Printf("guarded refusals and reuse verified on gRPC %d, probe service %d\n", version, report[0].CacheServiceVersion)
}

const (
	rows    = 257
	width   = 4096
	workers = 4
)

func payload(source string, k int32) string {
	prefix := fmt.Sprintf("%s/%d/", source, k)
	return prefix + strings.Repeat("x", width-len(prefix))
}

// Each worker consumes a disjoint batch on the same reader. Drain the
// result channel on a bad row so producers can stop before we return.
func batch(ctx context.Context, reader coherence.NamedMap[int32, string], want map[int32]string, lane int) error {
	keys := make([]int32, 0, rows/workers+1)
	for i := lane; i < rows; i += workers {
		keys = append(keys, int32(i))
	}
	seen := make(map[int32]bool, len(keys))
	var failure error
	for row := range reader.GetAll(ctx, keys) {
		if row.Err != nil {
			failure = row.Err
			continue
		}
		if row.Key < 0 || row.Key >= rows || int(row.Key)%workers != lane || seen[row.Key] || row.Value != want[row.Key] {
			failure = fmt.Errorf("unexpected result for lane %d, key %d", lane, row.Key)
		}
		seen[row.Key] = true
	}
	if failure != nil {
		return failure
	}
	if len(seen) != len(keys) {
		return fmt.Errorf("lane %d returned %d of %d", lane, len(seen), len(keys))
	}
	return nil
}

func transfer(parent context.Context, writer, reader *coherence.Session) {
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	source := string(writer.GetTransport())
	name := "transfer-" + source
	w := must(coherence.GetNamedCache[int32, string](writer, name))
	r := must(coherence.GetNamedCache[int32, string](reader, name))
	defer w.Release()
	defer r.Release()
	want := make(map[int32]string, rows)
	for k := range int32(rows) {
		want[k] = payload(source, k)
	}
	check(w.PutAll(ctx, want))
	seen := make(map[int32]bool, rows)
	for row := range r.EntrySetFilter(ctx, filters.Always()) {
		check(row.Err)
		require(!seen[row.Key] && row.Key >= 0 && row.Key < rows && row.Value == want[row.Key], "large entry mismatch")
		seen[row.Key] = true
	}
	require(len(seen) == rows, "incomplete entry transfer")
	for row := range r.KeySetFilter(ctx, filters.Always()) {
		check(row.Err)
		require(seen[row.Key], "duplicate or unsolicited key")
		delete(seen, row.Key)
	}
	require(len(seen) == 0, "incomplete key transfer")

	var group sync.WaitGroup
	var results [workers]error
	start := make(chan struct{})
	for i := range workers {
		group.Go(func() { <-start; results[i] = batch(ctx, r, want, i) })
	}
	close(start)
	group.Wait()
	for _, err := range results {
		check(err)
	}
	check(ctx.Err())
	fmt.Printf("transfer from %s: %d entries, %d value bytes, %d workers joined\n", source, rows, rows*width, workers)
}
