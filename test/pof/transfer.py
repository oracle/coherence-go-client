# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Coordinate one real primary redistribution on each S2 service."""

import hashlib
import json
import os
import subprocess
import sys
import time
import uuid
import zipfile

CONTROL = ("com/tangosol/coherence/component/util/daemon/queueProcessor/service/grid/"
           "partitionedService/PartitionedCache$TransferControl.class")

# Only these TransferControl class files have a measured oracle/coherence#244
# exception. A CE version (especially a snapshot) does not identify the code.
AFFECTED = {
    "9bbfb005b3b02ff642ba8ea0d17e3147d7f77d6c52f97fc14ee77bcaae85fbe6",  # 14.1.2-0-10
    "6e01e61cb6c1b9e6bc8ff02bfdbe79de47ccb2c2c2efe760b45cfeffa6717336",  # 15.1.1-0-6
    "0abe421cdffa11e5061d2627dd8858c97effe7b7768e17ce0467073a2c61139c",  # 26.1 and 26.10
    "e6b988b88fffb69ddcd326606f048ee605689c08b4c5ffe7b05e9ab63c261a18",  # 27.01 build 69
}


def transfer_policy(core, members, force_strict):
    with zipfile.ZipFile(core) as jar:
        digest = hashlib.sha256(jar.read(CONTROL)).hexdigest()
    for member in members:
        actual, origin = member.request("core", "CORE").split(" ", 1)
        if actual != digest or not core.samefile(origin):
            raise RuntimeError(f"unexpected TransferControl on {member.role}: {actual} from {origin}")
    return digest, force_strict or digest not in AFFECTED


def agreement(first, second):
    # Compare every primary, backup and version, bracketing B's observation.
    state = first.request("pair", "STATE")
    if ("moving" not in state and state == second.request("pair", "STATE")
            and state == first.request("pair", "STATE")):
        return state
    return None


def wait_for_balance(members, timeout=30):
    since = time.monotonic()
    deadline = since + timeout
    previous = None
    while time.monotonic() < deadline:
        current = agreement(*members)
        if current != previous:
            previous, since = current, time.monotonic()
        elif current and time.monotonic() - since >= 1:
            return current
        time.sleep(.1)
    raise TimeoutError("both services must agree on 257 primary/backup pairs and versions for 1s")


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


def verify_index(members, name, mask, strict):
    first, second = members
    command = "index " + name
    if index_state(second, command) != "complete":
        raise RuntimeError(f"new member has a partial {command}")
    status = index_state(first, command)
    if status != "complete" and not (
        status == "partial" and not strict and name.endswith(("-removed", "-read"))
    ):
        raise RuntimeError(f"unexpected original member {command}: {status} (strict={strict})")

    # Verify the partitioning strategy's prediction with actual primary reads
    # on each JVM after the cache's transfer history is complete.
    for member, bit in zip(members, "10"):
        expected = [f"k{i:02}" for i, owner in enumerate(mask) if owner == bit]
        local = member.request("local " + name, "LOCAL").split()
        if not expected or sorted(local) != expected:
            raise RuntimeError(f"{name} {member.role} primary keys {local}, expected {expected}")
    return status


def report_overlap(first, queries):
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


def run_transfer(s2, cp, test, protocol, core, strict):
    cluster = "go-transfer-" + uuid.uuid4().hex
    ports = s2.ports()
    main = "grpc.client.interop.IndexMember"
    with s2.member(cp, "proxy", cluster, *ports, main) as first, \
            s2.member(cp, "storage", cluster, *ports, main) as second:
        members = first, second
        digest, strict = transfer_policy(core, members, strict)
        if "moving" in first.request("single", "STATE"):
            raise RuntimeError("expected one owner for all partitions before setup")
        env = dict(os.environ, GO_INDEX_TRANSFER=f"{s2.HOST}:{ports[1]}", GO_POF_TEST_PROTOCOL=protocol)
        with subprocess.Popen([test, "-test.v", "-test.run=^TestIndexTransfer$", "-test.timeout=90s"],
                              text=True, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as go:
            try:
                queries = {}
                settled = None
                passed = False
                indexes = {}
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
                        settled = wait_for_balance(members, timeout=40)
                        pof, java = (store.split(":")[0] for store in settled.split())
                        masks = {"pof": pof, "java": java}
                        print(pof, java, file=go.stdin, flush=True)
                    elif line.startswith("PEER index "):
                        name = line.split()[2]
                        mask = masks[name.split("-", 1)[0]]
                        indexes[name] = verify_index(members, name, mask, strict)
                        print(indexes[name], file=go.stdin, flush=True)
                    elif line.startswith("--- PASS: TestIndexTransfer "):
                        passed = True
                if go.wait(timeout=10) or not passed or not settled or len(indexes) != 16:
                    raise RuntimeError("transfer check did not complete")
                if agreement(first, second) != settled:
                    raise RuntimeError("ownership changed after settlement")
                report_overlap(first, queries)
                print(json.dumps(dict(transfer="passed", protocol="v" + protocol,
                                      transferSha256=digest, strict=strict,
                                      ownershipSha256=hashlib.sha256(settled.encode()).hexdigest(),
                                      knownIssue244=list(indexes.values()).count("partial"))), flush=True)
            finally:
                if go.poll() is None:
                    go.kill()
