// Copyright 2027 Oracle Corporation and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at
// https://oss.oracle.com/licenses/upl.

package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Different candidate commits deliberately share a proposed release version.
// Go's persistent module index assumes a module-cache directory is immutable;
// reusing that path can hide an added source file despite a correct zip/sum.
func TestCandidateCommitsWithSharedBuildCache(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	write := func(name, contents string) {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(contents), 0644); err != nil {
			t.Fatal(err)
		}
	}
	git := func(args ...string) string {
		t.Helper()
		result, err := command(root, "git", args...)
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, result)
		}
		return strings.TrimSpace(result)
	}
	git("init", "-q")
	git("config", "user.name", "Release consumer test")
	git("config", "user.email", "release-test@example.invalid")
	write("go.mod", "module "+modulePath+"\n\ngo 1.26.0\n")
	write("coherence/value.go", "package coherence\nfunc Value() int {return 7}\n")
	write("tools/releasecheck/testdata/consumer_test.go", `package consumer_test
import (
 "testing"
 "github.com/oracle/coherence-go-client/v2/coherence"
)
func TestCandidate(t *testing.T) {
 if coherence.Value()!=7 { t.Fatal("wrong candidate value") }
}
`)
	commit := func(message string) string {
		t.Helper()
		git("add", ".")
		git("-c", "commit.gpgsign=false", "commit", "--no-verify", "-qm", message)
		return git("rev-parse", "HEAD")
	}
	first := commit("first candidate")
	output := filepath.Join(t.TempDir(), "candidate")
	makeWritable := func() error {
		return filepath.WalkDir(output, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				return os.Chmod(path, 0755)
			}
			return nil
		})
	}
	t.Cleanup(func() {
		if err := makeWritable(); err != nil && !os.IsNotExist(err) {
			t.Error(err)
		}
	})
	if err := qualify("v2.4.0", first, output); err != nil {
		t.Fatal(err)
	}
	// Simulate a later CI job reusing its build cache and output path, but
	// receiving a fresh module download. Remove only this test's owned output.
	if err := makeWritable(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(output); err != nil {
		t.Fatal(err)
	}
	write("coherence/value.go", "package coherence\nfunc Value() int {return added()}\n")
	write("coherence/added.go", "package coherence\nfunc added() int {return 7}\n")
	second := commit("candidate adds a source file")
	if second == first {
		t.Fatal("fixture did not create a second commit")
	}
	if err := qualify("v2.4.0", second, output); err != nil {
		t.Fatalf("second candidate with the same release version: %v", err)
	}
}
