# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Coordinate one real primary redistribution on each S2 service."""

import json
import os
import subprocess
import sys
import time
import uuid


def agreement(first, second):
    # Compare every primary, backup and version, bracketing B's observation.
    state = first.request("pair", "STATE")
    if ("moving" not in state and state == second.request("pair", "STATE")
            and state == first.request("pair", "STATE")):
        return state
    return None


def index_state(member, command):
    # Registration can return before all owned indexes have been published.
    # Never wait for a partial unscoped view to heal.
    deadline = time.monotonic() + 5
    attempts = 0
    while (state := member.request(command, "INDEX")) == "building":
        if time.monotonic() > deadline:
            raise TimeoutError(f"{member.role}: incomplete owned {command}")
        attempts += 1
        time.sleep(.01)
    if attempts:
        print(f"{member.role} {command} building samples: {attempts}", file=sys.stderr)
    return state


def run_transfer(s2, cp, test, protocol):
    cluster = "go-transfer-" + uuid.uuid4().hex
    ports = s2.ports()
    main = "grpc.client.interop.IndexMember"
    with s2.member(cp, "proxy", cluster, *ports, main) as first, \
            s2.member(cp, "storage", cluster, *ports, main) as second:
        if "moving" in first.request("single", "STATE"):
            raise RuntimeError("expected one owner for all partitions before setup")
        env = dict(os.environ, GO_INDEX_TRANSFER=f"{s2.HOST}:{ports[1]}", GO_POF_TEST_PROTOCOL=protocol)
        with subprocess.Popen([test, "-test.v", "-test.run=^TestIndexTransfer$", "-test.timeout=90s"],
                              text=True, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as go:
            try:
                queries = {}
                settled = None
                passed = False
                for line in go.stdout:
                    if line.startswith("QUERIES "):
                        _, store, client, pairs = line.split()
                        queries[store, client] = json.loads(pairs)
                        continue
                    print(line, end="", file=sys.stderr, flush=True)
                    if line.startswith("TRANSFER "):
                        print(line[9:].strip(), flush=True)
                    elif line.strip() == "PEER join":
                        if "moving" in first.request("single", "STATE"):
                            raise RuntimeError("ownership changed before the join")
                        second.request("join", "JOIN")
                        deadline = time.monotonic() + 40
                        while not (settled := agreement(first, second)):
                            if time.monotonic() > deadline:
                                raise TimeoutError("services did not reach balanced ownership")
                            time.sleep(.025)
                        masks = [store.split(":")[0] for store in settled.split()]
                        print(*masks, file=go.stdin, flush=True)
                    elif line.startswith("PEER index "):
                        command = line[5:].strip()
                        if index_state(second, command) != "complete":
                            raise RuntimeError(f"new member has a partial {command}")
                        print(index_state(first, command), file=go.stdin, flush=True)
                    elif line.startswith("--- PASS: TestIndexTransfer "):
                        passed = True
                if go.wait(timeout=10) or not passed or not settled:
                    raise RuntimeError("transfer check did not complete")
                if agreement(first, second) != settled:
                    raise RuntimeError("ownership changed after settlement")
                # All processes share one host. Count only notifications strictly
                # inside a client query interval, excluding equal microsecond ticks.
                commits = json.loads(first.request("commits", "COMMITS"))
                for store in ("java", "pof"):
                    for client in ("json", "pof"):
                        calls = queries[store, client]
                        if not calls or not any(calls[0][0] < ts < calls[-1][1] for ts in commits[store]):
                            raise RuntimeError(f"no {store} transfer during the {client} query series")
                        overlap = sum(any(start < ts < end for ts in commits[store]) for start, end in calls)
                        print(json.dumps(dict(store=store, client=client, queries=len(calls),
                                              overlap=overlap, commits=len(commits[store]))), flush=True)
                print(json.dumps(dict(transfer="passed", protocol="v" + protocol)), flush=True)
            finally:
                if go.poll() is None:
                    go.kill()
