/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := must(coherence.NewSession(ctx, coherence.WithAddress(os.Args[1]), coherence.WithPlainText(),
		coherence.WithFormat("pof"), coherence.WithTransport(coherence.TransportExtend)))
	defer closeSession(s)
	c := s.Capabilities()
	require(c.Transport == coherence.TransportExtend && c.ExtendEndpoint == os.Args[1] && c.MessagingVersion == 3 && c.CacheServiceVersion == 1 && c.NamedCacheVersion == 10, "unexpected native profile")
	exchange(ctx, s, "default", "native")
	fmt.Println("native Extend POF protocols=3/1/10")
}
