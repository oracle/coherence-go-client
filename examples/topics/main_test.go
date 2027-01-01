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
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

// The topics E2E suite runs this against its existing cluster. Ordinary unit
// tests skip it; a local cluster can opt in with GO_TOPIC_EXAMPLE_TEST=1.
func TestTopicExample(t *testing.T) {
	if os.Getenv("GO_TOPIC_EXAMPLE_TEST") != "1" {
		t.Skip("requires the topic E2E cluster")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	binary := filepath.Join(t.TempDir(), "topic-example")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build example: %v\n%s", err, output)
	}
	name := "go-example-" + uuid.NewString()
	const group = "example-group"
	const count = 5
	runMode := func(mode string, extra ...string) (string, error) {
		args := []string{"-mode", mode, "-topic", name, "-group", group, "-count", fmt.Sprint(count)}
		args = append(args, extra...)
		output, err := exec.CommandContext(ctx, binary, args...).CombinedOutput()
		t.Logf("%s: %s", mode, output)
		return string(output), err
	}
	session, err := coherence.NewSession(ctx, coherence.WithPlainText())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	namedTopic, err := coherence.GetNamedTopic[string](ctx, session, name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := namedTopic.Destroy(cleanup); err != nil {
			t.Errorf("destroy isolated example topic: %v", err)
		}
	}()
	published, err := runMode("publish")
	if err != nil {
		t.Fatalf("publisher: %v", err)
	}
	if remaining, err := coherence.RemainingMessages(ctx, namedTopic, group); err != nil || remaining != count {
		t.Fatalf("retained after publisher exit: %d, %v", remaining, err)
	}
	received, err := runMode("subscribe")
	if err != nil {
		t.Fatalf("subscriber: %v", err)
	}
	publishedRows := exampleRows(t, published, "published", count)
	receivedRows := exampleRows(t, received, "received", count)
	commits := regexp.MustCompile(`(?m)^committed channel=(\d+) position=(.+)$`).FindAllStringSubmatch(received, -1)
	if len(commits) != count {
		t.Fatalf("expected %d commits, got %d", count, len(commits))
	}
	for i := range publishedRows {
		if publishedRows[i][1] != receivedRows[i][1] || publishedRows[i][2] != receivedRows[i][2] || receivedRows[i][2] != commits[i][1] {
			t.Fatalf("message/channel mismatch at %d", i)
		}
		position := examplePosition(t, publishedRows[i][3])
		if !proto.Equal(position, examplePosition(t, receivedRows[i][3])) || !proto.Equal(position, examplePosition(t, commits[i][2])) {
			t.Fatalf("publish/receive/commit position mismatch at %d", i)
		}
	}
	if remaining, err := coherence.RemainingMessages(ctx, namedTopic, group); err != nil || remaining != 0 {
		t.Fatalf("remaining after commits: %d, %v", remaining, err)
	}
	// An empty topic is not EOF: the subscriber must stop at its deadline,
	// preserve the group, and report failure instead of claiming a delivery.
	empty, err := runMode("subscribe", "-count", "1", "-timeout", "3s")
	if err == nil || !strings.Contains(empty, "receive: context deadline exceeded") || strings.Contains(empty, "committed channel=") {
		t.Fatalf("empty receive did not stop at the deadline: %v\n%s", err, empty)
	}
	groups, err := coherence.SubscriberGroups(ctx, namedTopic)
	if err != nil || !slices.Contains(groups, group) {
		t.Fatalf("group lost during close or timeout: %v, %v", groups, err)
	}
	if _, err := runMode("cleanup"); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	groups, err = coherence.SubscriberGroups(ctx, namedTopic)
	if err != nil || slices.Contains(groups, group) {
		t.Fatalf("group cleanup: %v, %v", groups, err)
	}
}

func exampleRows(t *testing.T, output, prefix string, count int) [][]string {
	t.Helper()
	rows := regexp.MustCompile(`(?m)^`+prefix+` value="(message-\d+)" channel=(\d+) position=(.+)$`).FindAllStringSubmatch(output, -1)
	if len(rows) != count {
		t.Fatalf("expected %d %s rows, got %d", count, prefix, len(rows))
	}
	for i, row := range rows {
		if row[1] != fmt.Sprintf("message-%d", i+1) {
			t.Fatalf("unexpected %s value %q at %d", prefix, row[1], i)
		}
	}
	return rows
}

func examplePosition(t *testing.T, text string) *topics.TopicPosition {
	t.Helper()
	position := &topics.TopicPosition{}
	if err := prototext.Unmarshal([]byte(text), position); err != nil || position.GetPosition() == nil {
		t.Fatalf("invalid opaque position %q: %v", text, err)
	}
	return position
}
