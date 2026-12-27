/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Command conformance implements the test-only S4 JSON Lines peer.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type object = map[string]any

type fault struct{ code, message string }

func (f *fault) Error() string         { return f.message }
func invalid(message string) error     { return &fault{"INVALID_REQUEST", message} }
func unsupported(message string) error { return &fault{"UNSUPPORTED", message} }

func integer(v any) (int, error) {
	n, ok := v.(json.Number)
	if ok {
		if i, err := strconv.Atoi(n.String()); err == nil {
			return i, nil
		}
	}
	return 0, invalid("expected integer")
}

func text(args object, field string) (string, error) {
	s, ok := args[field].(string)
	if !ok || s == "" {
		return "", invalid("expected nonempty " + field)
	}
	return s, nil
}

func flag(args object, field string) (bool, error) {
	v, exists := args[field]
	b, ok := v.(bool)
	if exists && !ok {
		return false, invalid("expected boolean " + field)
	}
	return b, nil
}

const budget = 15 * time.Second

type outcome struct {
	value object
	err   error
}

// The watchdog also covers constructors and Close, which do not all
// expose context-aware cancellation. A timed-out role is never reused.
func command(p *peer, op string, args object, limit time.Duration) outcome {
	if limit <= 0 {
		return outcome{err: context.DeadlineExceeded}
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	done := make(chan struct{})
	p.inflight = done
	result := make(chan outcome, 1)
	go func() {
		defer close(done)
		value, err := p.execute(ctx, op, args)
		result <- outcome{value, err}
	}()
	select {
	case res := <-result:
		if ctx.Err() == nil {
			return res
		}
	case <-ctx.Done():
	}
	return outcome{err: context.DeadlineExceeded}
}

func (p *peer) respond(req object, started time.Time, w *json.Encoder) (bool, error) {
	id, err := text(req, "id")
	if err != nil {
		return true, err
	}
	op, opErr := text(req, "op")
	args, ok := req["args"].(object)
	ms := 15000
	if raw, exists := req["deadlineMs"]; exists {
		ms, err = integer(raw)
	}
	if err != nil || ms < 1 || ms > 120000 {
		err = invalid("deadlineMs must be in [1, 120000]")
	} else if opErr != nil || !ok {
		err = invalid("expected op and args")
	}
	if op == "hello" || op == "close" {
		ms = min(ms, 15000)
	}
	var value object
	if err == nil {
		res := command(p, op, args, time.Duration(ms)*time.Millisecond-time.Since(started))
		value, err = res.value, res.err
	}
	response := object{"id": id, "ok": err == nil, "ms": time.Since(started).Milliseconds()}
	timedOut := errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
	if err != nil {
		code := "RPC"
		var f *fault
		if timedOut {
			code = "TIMEOUT"
		} else if errors.As(err, &f) {
			code = f.code
		}
		response["error"] = object{"code": code, "phase": op, "message": err.Error()}
	} else {
		response["result"] = value
	}
	if err := w.Encode(response); err != nil {
		return true, err
	}
	if timedOut {
		return true, context.DeadlineExceeded
	}
	return op == "close" && err == nil, nil
}

func run(p *peer, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	enc := json.NewEncoder(out)
	for scanner.Scan() {
		start := time.Now()
		line := scanner.Bytes()
		if !utf8.Valid(line) || !json.Valid(line) {
			return errors.New("expected one UTF-8 JSON object per line")
		}
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		var req object
		if err := dec.Decode(&req); err != nil {
			return err
		}
		if stop, err := p.respond(req, start, enc); stop {
			return err
		}
	}
	return scanner.Err()
}

func clientInfo() object {
	client := object{"name": "go", "version": "(devel)", "runtime": runtime.Version(), "revision": "local"}
	if info, ok := debug.ReadBuildInfo(); ok {
		if info.Main.Version != "" {
			client["version"] = info.Main.Version
		}
		for _, entry := range info.Settings {
			if entry.Key == "vcs.revision" {
				client["revision"] = entry.Value
			}
		}
	}
	return client
}

func launch(args []string) error {
	if len(args) != 5 {
		return errors.New("usage: conformance HOST PORT CACHE FORMAT ROLE")
	}
	port, err := strconv.Atoi(args[1])
	if err != nil || port <= 0 || port > 65535 || args[0] == "" || args[2] == "" ||
		(args[3] != "json" && args[3] != "pof") ||
		(args[4] != "reader" && args[4] != "writer" && args[4] != "subscriber") {
		return errors.New("invalid endpoint, cache, format or role")
	}
	switch os.Getenv("GO_S4_NEAR") {
	case "", "off", "invalidate":
	case "update":
		if args[3] == "pof" {
			return errors.New("POF near caching requires invalidate mode")
		}
	default:
		return errors.New("unknown GO_S4_NEAR mode")
	}
	p := &peer{address: net.JoinHostPort(args[0], args[1]), name: args[2], format: args[3], role: args[4], scope: os.Getenv("GO_S4_SCOPE")}
	err = run(p, os.Stdin, os.Stdout)
	// Wait for any timed-out call before touching its resources. Bound
	// the entire cleanup, including the wait, by a single deadline.
	done := make(chan struct{})
	go func() {
		defer close(done)
		if p.inflight != nil {
			<-p.inflight
		}
		if !p.closed {
			p.close()
		}
	}()
	select {
	case <-done:
		return err
	case <-time.After(budget):
		return errors.New("cleanup timeout")
	}
}

func main() {
	if err := launch(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
