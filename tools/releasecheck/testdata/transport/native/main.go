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
	"strconv"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if len(os.Args) == 3 && os.Args[2] == "messaging" {
		messaging(ctx, os.Args[1])
		return
	}
	s := must(coherence.NewSession(ctx, coherence.WithAddress(os.Args[1]), coherence.WithPlainText(),
		coherence.WithFormat("pof"), coherence.WithTransport(coherence.TransportExtend)))
	defer closeSession(s)
	if len(os.Args) == 3 {
		profile(ctx, s, int32(must(strconv.Atoi(os.Args[2]))))
		return
	}
	c := s.Capabilities()
	require(c.Transport == coherence.TransportExtend && c.ExtendEndpoint == os.Args[1] && c.MessagingVersion == 3 && c.CacheServiceVersion == 2 && c.NamedCacheVersion == 13, "unexpected native profile")
	traced := must(coherence.WithExtendTrace(ctx, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "go=installed"))
	exchange(traced, s, "default", "native")
	fmt.Println("native Extend POF protocols=3/2/13")
}
