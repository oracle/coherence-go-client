/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence_test

import (
	"context"
	"log"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func ExampleRPCMetrics() {
	metrics := coherence.NewRPCMetrics()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session, err := coherence.NewSession(ctx,
		coherence.WithAddress("localhost:1408"),
		coherence.WithUnaryInterceptors(metrics.UnaryClientInterceptor()),
		coherence.WithStreamInterceptors(metrics.StreamClientInterceptor()))
	if err != nil {
		log.Print(err)
		return
	}
	defer session.Close()
	cache, err := coherence.GetNamedMap[string, string](session, "example")
	if err != nil {
		log.Print(err)
		return
	}
	if _, err := cache.Size(ctx); err != nil {
		log.Print(err)
	}

	// The application decides when and where to export this owned snapshot.
	// A shared v1 stream normally remains active while the session is open.
	for _, row := range metrics.Snapshot() {
		log.Printf("%s %s: started=%d active=%d", row.Method, row.Type, row.Started, row.Active)
		for _, outcome := range row.Outcomes {
			log.Printf("  %s: completed=%d duration_seconds=%g", outcome.Code, outcome.Completed, outcome.DurationSeconds)
		}
	}
}
