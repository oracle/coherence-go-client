/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package topics

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/test/utils"
)

func TestRunnableTopicExample(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	_, source, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate example source")
	}
	cmd := exec.CommandContext(ctx, "go", "test", "-v", "-count=1", "-run=^TestTopicExample$", ".")
	cmd.Dir = filepath.Join(filepath.Dir(source), "../../../examples/topics")
	server := utils.GetTestContext()
	cmd.Env = append(os.Environ(), "GO_TOPIC_EXAMPLE_TEST=1", "COHERENCE_SERVER_ADDRESS="+utils.GetGrpcURL(server.HostName, server.GrpcPort))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("topic example: %v\n%s", err, output)
	} else {
		t.Logf("%s", output)
	}
}
