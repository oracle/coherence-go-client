/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Command releasecheck qualifies a committed module through a separate consumer.
// Its file proxy is private to the output directory; it never publishes a release.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
	"golang.org/x/mod/semver"
	modzip "golang.org/x/mod/zip"
)

const modulePath = "github.com/oracle/coherence-go-client/v2"
const revParse = "rev-parse"
const moduleCache = "module-cache"

func main() {
	version := flag.String("version", "v2.4.0", "local candidate version")
	ref := flag.String("ref", "HEAD", "committed Git revision to package")
	out := flag.String("out", "", "new output directory (required)")
	flag.Parse()
	if err := qualify(*version, *ref, *out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func qualify(version, ref, output string) error {
	if output == "" || semver.Canonical(version) != version {
		return fmt.Errorf("provide -out and a canonical semantic -version")
	}
	if err := module.Check(modulePath, version); err != nil {
		return err
	}
	goBinary := filepath.Join(runtime.GOROOT(), "bin", "go")
	if runtime.GOOS == "windows" {
		goBinary += ".exe"
	}
	root, err := command("", "git", revParse, "--show-toplevel")
	if err != nil {
		return err
	}
	root = strings.TrimSpace(root)
	// x/mod's VCS packager expects the primary checkout's .git directory.
	// Resolve it for linked worktrees, then archive the same exact commit.
	common, err := command(root, "git", revParse, "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return err
	}
	common = strings.TrimSpace(common)
	if filepath.Base(common) != ".git" {
		return fmt.Errorf("module packaging requires a checkout with a .git directory")
	}
	archiveRoot := filepath.Dir(common)
	commit, err := command(root, "git", revParse, "--verify", "--end-of-options", ref+"^{commit}")
	if err != nil {
		return err
	}
	commit = strings.TrimSpace(commit)
	tree, err := command(root, "git", revParse, commit+"^{tree}")
	if err != nil {
		return err
	}
	stamp, err := command(root, "git", "show", "-s", "--format=%cI", commit)
	if err != nil {
		return err
	}
	when, err := time.Parse(time.RFC3339, strings.TrimSpace(stamp))
	if err != nil {
		return err
	}
	goMod, err := command(root, "git", "show", commit+":go.mod")
	if err != nil {
		return err
	}
	mf, err := modfile.Parse("go.mod", []byte(goMod), nil)
	if err != nil {
		return err
	}
	if mf.Module == nil || mf.Module.Mod.Path != modulePath || mf.Go == nil || len(mf.Replace) != 0 {
		return fmt.Errorf("candidate must have the expected module path, Go directive and no replacements")
	}
	fixture, err := command(root, "git", "show", commit+":tools/releasecheck/testdata/consumer_test.go")
	if err != nil {
		return err
	}
	output, err = filepath.Abs(output)
	if err != nil {
		return err
	}
	if err = os.Mkdir(output, 0755); err != nil {
		return err
	}
	proxy := filepath.Join(output, "proxy")
	versions := filepath.Join(proxy, filepath.FromSlash(modulePath), "@v")
	if err = os.MkdirAll(versions, 0755); err != nil {
		return err
	}
	archive := filepath.Join(versions, version+".zip")
	f, err := os.Create(archive)
	if err != nil {
		return err
	}
	digest := sha256.New()
	zipErr := modzip.CreateFromVCS(io.MultiWriter(f, digest), module.Version{Path: modulePath, Version: version}, archiveRoot, commit, "")
	closeErr := f.Close()
	if zipErr != nil {
		return zipErr
	}
	if closeErr != nil {
		return closeErr
	}
	info, err := json.Marshal(struct {
		Version string
		Time    time.Time
	}{version, when.UTC()})
	if err != nil {
		return err
	}
	consumer := filepath.Join(output, "consumer")
	if err = os.Mkdir(consumer, 0755); err != nil {
		return err
	}
	files := map[string][]byte{
		filepath.Join(versions, version+".mod"):     []byte(goMod),
		filepath.Join(versions, version+".info"):    info,
		filepath.Join(versions, "list"):             []byte(version + "\n"),
		filepath.Join(consumer, "go.mod"):           []byte(fmt.Sprintf("module example.com/coherence-release-consumer\n\ngo %s\n\nrequire %s %s\n", mf.Go.Version, modulePath, version)),
		filepath.Join(consumer, "consumer_test.go"): []byte(fixture),
	}
	for path, data := range files {
		if err = os.WriteFile(path, data, 0644); err != nil {
			return err
		}
	}
	proxyURL := (&url.URL{Scheme: "file", Path: filepath.ToSlash(proxy)}).String()
	// Candidate commits can share a proposed release version. Go's persistent
	// module index assumes each module-cache path is immutable, so keep that
	// path specific to the exact source even when CI reuses its build cache.
	consumerCache := filepath.Join(output, moduleCache, commit)
	env := environment(map[string]string{
		"GOENV": "off", "GOWORK": "off", "GOTOOLCHAIN": "local", "GOFLAGS": "",
		"GOMODCACHE": consumerCache,
		"GOPROXY":    proxyURL + ",https://proxy.golang.org",
		"GONOSUMDB":  modulePath, "GONOPROXY": "none", "GOPRIVATE": "", "GOSUMDB": "sum.golang.org",
	})
	log, err := os.Create(filepath.Join(output, "consumer.log"))
	if err != nil {
		return err
	}
	defer log.Close()
	for _, args := range [][]string{{"mod", "tidy"}, {"test", "-count=1", "-v", "./..."}} {
		cmd := exec.Command(goBinary, args...)
		cmd.Dir, cmd.Env = consumer, env
		cmd.Stdout, cmd.Stderr = io.MultiWriter(os.Stdout, log), io.MultiWriter(os.Stderr, log)
		if err = cmd.Run(); err != nil {
			return fmt.Errorf("consumer go %v: %w", args, err)
		}
	}
	cmd := exec.Command(goBinary, "list", "-m", "-json", modulePath)
	cmd.Dir, cmd.Env = consumer, env
	selected, err := cmd.Output()
	if err != nil {
		return err
	}
	var installed struct {
		Path, Version, Dir, Sum string
		Replace                 json.RawMessage
	}
	if err = json.Unmarshal(selected, &installed); err != nil {
		return err
	}
	expectedDir := filepath.Join(consumerCache, filepath.FromSlash(modulePath)+"@"+version)
	if installed.Path != modulePath || installed.Version != version || installed.Dir != expectedDir || installed.Sum == "" || len(installed.Replace) != 0 {
		return fmt.Errorf("unexpected consumer module selection: %s", selected)
	}
	downloaded, err := os.ReadFile(filepath.Join(consumerCache, "cache", "download", filepath.FromSlash(modulePath), "@v", version+".zip"))
	if err != nil {
		return err
	}
	downloadedHash := sha256.Sum256(downloaded)
	archiveHash := hex.EncodeToString(digest.Sum(nil))
	if hex.EncodeToString(downloadedHash[:]) != archiveHash {
		return fmt.Errorf("consumer downloaded a different module archive")
	}
	if err = os.WriteFile(filepath.Join(output, "module.json"), selected, 0644); err != nil {
		return err
	}
	cmd = exec.Command(goBinary, "version")
	cmd.Dir, cmd.Env = consumer, env
	compiler, err := cmd.Output()
	if err != nil {
		return err
	}
	receipt, err := json.MarshalIndent(map[string]any{
		"status": "PASS", "published": false, "commit": commit, "tree": strings.TrimSpace(tree),
		"version": version, "module": modulePath, "archive": archive,
		"archiveSHA256": archiveHash, "moduleSum": installed.Sum,
		"goVersion": strings.TrimSpace(string(compiler)), "minimumGo": mf.Go.Version,
	}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(output, "receipt.json"), append(receipt, '\n'), 0644)
}

func command(dir, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s %v: %w\n%s", name, args, err, out)
	}
	return string(out), nil
}

func environment(overrides map[string]string) []string {
	result := make([]string, 0, len(os.Environ())+len(overrides))
	for _, item := range os.Environ() {
		key, _, _ := strings.Cut(item, "=")
		if _, replaced := overrides[key]; !replaced {
			result = append(result, item)
		}
	}
	for key, value := range overrides {
		result = append(result, key+"="+value)
	}
	return result
}
