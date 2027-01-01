/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// The existing application deliberately specifies neither transport nor format.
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
	s := must(coherence.NewSession(ctx, coherence.WithAddress(os.Args[1]), coherence.WithPlainText()))
	defer closeSession(s)
	require(s.GetTransport() == coherence.TransportGRPC && s.GetOptions().Format == "json", "changed defaults")
	require(int(s.GetProtocolVersion()) == must(strconv.Atoi(os.Args[2])), "unexpected cache protocol")
	exchange(ctx, s, "java", "default")
	fmt.Printf("default gRPC JSON cache=%d\n", s.GetProtocolVersion())
}
