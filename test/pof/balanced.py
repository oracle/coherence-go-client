# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Check indexes on fresh caches after both S2 services settle."""

import json
import os
import subprocess
import sys
import time

from transfer import agreement


def wait_for_balance(members):
    since = time.monotonic()
    deadline = since + 30
    previous = None
    while time.monotonic() < deadline:
        current = agreement(*members)
        if current != previous:
            previous, since = current, time.monotonic()
        elif current and time.monotonic() - since >= 1:
            return current
        time.sleep(.1)
    raise TimeoutError("both services must agree on 257 primary/backup pairs and versions for 1s")


def run_balanced(s2, cp, test, protocol):
    with s2.cluster(cp, "grpc.client.interop.IndexMember") as (first, second, port):
        members = first, second
        first.request("join", "JOIN")
        initial = wait_for_balance(members)
        env = dict(os.environ, GO_INDEX_BALANCED=f"{s2.HOST}:{port}", GO_POF_TEST_PROTOCOL=protocol)
        groups = {}
        for store in ("java", "pof"):
            a, b = [member.request("keys " + store, "KEYS").split() for member in members]
            if len(a) != 5 or len(b) != 5 or len(set(a + b)) != 10:
                raise RuntimeError(f"expected five distinct keys per owner for {store}: {a}, {b}")
            groups[store] = a, b
            env["GO_INDEX_KEYS_" + store.upper()] = " ".join(a + b)

        passed = set()
        caches = set()
        cmd = [test, "-test.v", "-test.run=^TestBalancedIndexes$", "-test.timeout=120s"]
        with subprocess.Popen(cmd, text=True, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as go:
            try:
                for line in go.stdout:
                    print(line, end="", file=sys.stderr, flush=True)
                    if line.startswith("PEER local "):
                        command = line[5:].strip()
                        name = command.split()[1]
                        store = name.split("-")[0]
                        if agreement(*members) != initial:
                            raise RuntimeError(f"ownership changed before checking {name}")
                        for member, expected in zip(members, groups[store]):
                            actual = member.request(command, "LOCAL").split()
                            if sorted(actual) != sorted(expected):
                                raise RuntimeError(f"{name} primary keys {actual}, expected {expected}")
                        caches.add(name)
                        print("verified", file=go.stdin, flush=True)
                    elif line.lstrip().startswith("--- PASS: TestBalancedIndexes/"):
                        passed.add(line.split()[2].split("/", 1)[1])
                if go.wait(timeout=10):
                    raise RuntimeError("balanced index test failed")
            finally:
                if go.poll() is None:
                    go.kill()

        required = {f"{client}/{store}/{handle}/{mode}/{field}"
                    for client in ("json", "pof") for store in groups for handle in ("map", "cache")
                    for mode in ("natural", "safe", "unordered") for field in ("identity", "owner", "balance")
                    if mode != "unordered" or field == "balance"}
        if required - passed or len(caches) != len(required):
            raise RuntimeError(f"verified {len(caches)} caches, missing cases {sorted(required - passed)}")
        if agreement(*members) != initial:
            raise RuntimeError("ownership changed during balanced checks")
        print(json.dumps(dict(protocol="v" + protocol, balanced=sorted(required), keys=groups)), flush=True)
