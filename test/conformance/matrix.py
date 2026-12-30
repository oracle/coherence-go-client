# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Independent S4 qualification with real Go processes and a Java storage peer."""

import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import time
import uuid

HERE = Path(__file__).resolve().parent
CONTRACT = "f893d54696944c7536bb0e99b48b4847b1804cf7ddf047d3a747e9a7666b2176"


def check(actual, expected):
    # Comparing canonical JSON also distinguishes false from zero.
    if json.dumps(actual, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise AssertionError(f"observed {actual!r}, expected {expected!r}")


def eventually(read, expected):
    until = time.monotonic() + 6
    while True:
        current = read()
        if current == expected or time.monotonic() >= until:
            check(current, expected)
            return
        time.sleep(0.01)


def receive(proc):
    until = time.monotonic() + 20
    line = bytearray()
    while not line.endswith(b"\n"):
        if not select.select([proc.stdout], [], [], max(0, until - time.monotonic()))[0]:
            raise TimeoutError("peer did not reply")
        part = os.read(proc.stdout.fileno(), 65536)
        if not part:
            raise RuntimeError(f"peer closed stdout (status {proc.poll()})")
        line.extend(part)
    return json.loads(line)


class Case:
    def __init__(self, options, members, service, wire, protocol, near, kind):
        self.storage, _, self.port = members
        self.options = options
        self.wire = wire
        self.protocol = protocol
        self.near = near
        self.cache = f"{service}-s4-{uuid.uuid4().hex}-{kind}"
        self.start = time.monotonic()
        self.counts = {}
        self.metadata = dict(cache=self.cache, service=service, format=wire, protocol=protocol,
                             scenario=kind, near=near, roles={})

    def java(self, op):
        return self.storage.request(f"peer {self.cache} {op}", "PEER")

    @contextmanager
    def peer(self, role):
        argv = [self.options.peer, "127.0.0.1", str(self.port), self.cache, self.wire, role]
        env = dict(os.environ, GO_S4_NEAR=self.near)
        with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env) as proc:
            def call(op, error=None, **args):
                self.counts[op] = self.counts.get(op, 0) + 1
                request = dict(id=str(sum(self.counts.values())), op=op, args=args)
                try:
                    proc.stdin.write(json.dumps(request).encode() + b"\n")
                    proc.stdin.flush()
                    response = receive(proc)
                    check(response["id"], request["id"])
                    if error:
                        check(response["ok"], False)
                        check(response["error"]["code"], error)
                        return
                    if not response["ok"]:
                        raise RuntimeError(response["error"])
                    return response["result"]
                except Exception as exc:
                    raise RuntimeError(f"{self.cache} {role} {request}: {exc}") from exc

            try:
                hello = call("hello", protocol=self.protocol, contractVersion=1)
                for field, value in dict(protocol=self.protocol, format=self.wire, role=role, cache=self.cache,
                                         fixture=self.options.pin, scope="").items():
                    check(hello[field], value)
                if self.protocol == "v0":
                    check(hello["protocolSelection"], "relay-v1-unimplemented")
                check(hello["capabilities"]["nearCache"], self.near != "off")
                check(hello["capabilities"]["previousPresence"], "unavailable")
                self.metadata["roles"][role] = hello["client"]
                if os.getenv("GO_S4_REVISION"):
                    check(hello["client"]["revision"], os.environ["GO_S4_REVISION"])
                yield call
                check(call("close")["closed"], True)
                check(proc.wait(timeout=15), 0)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

    def score(self, value):
        if self.wire == "json":
            return value
        return dict(root="Integer", value=value)

    def lookup(self, n):
        return dict(present=False) if n is None else dict(present=True, value=self.score(n))

    def report(self, **more):
        print(json.dumps(dict(self.metadata, operations=self.counts, ok=True,
                              ms=int(1000 * (time.monotonic()-self.start)), **more)), flush=True)


def scalars(case, read, write):
    ambiguous = dict(previous=dict(present=None, value=None), presenceSource="unavailable")
    check(write("put", key="a", value=None), ambiguous)
    check(write("remove", key="a"), ambiguous)
    check(write("put", key="a", value=None, preflightPresence=True)["previous"], dict(present=False))
    check(read("get", key="a"), dict(present=True, value=None))
    check(write("remove", key="a", preflightPresence=True)["previous"], dict(present=True, value=None))
    check(read("get", key="a"), dict(present=False))
    values = [0, False, "🥁"] if case.wire == "json" else [
        case.score(0), dict(root="Boolean", value=False), dict(root="String", value="🥁"),
        dict(root="Long", value="9007199254740993")]
    for value in values:
        check(write("put", key="a", value=value), ambiguous)
        check(read("get", key="a"), dict(present=True, value=value))
        check(write("remove", key="a")["previous"], dict(present=True, value=value))
    write("put", key="k", error="INVALID_REQUEST")
    read("unsupported", error="UNSUPPORTED")
    check(case.java("read"), "null")


def scores(case, vectors):
    with case.peer("writer") as write, case.peer("reader") as read, case.peer("subscriber") as watch:
        scalars(case, read, write)
        pred = dict(kind="greaterThan", threshold=case.score(10))
        filters = [dict(id=m, mask=m, lite=m == 20, predicate=pred) for m in (20, 41)]
        sub = dict(subscriptionId="scores")
        watch("subscribe", **sub, filters=filters[::-1], view=True, error="INVALID_REQUEST")
        check(watch("subscribe", **sub, filters=filters, view=True),
              dict(acknowledged=True, generation=1, subscriptions=["scores"], viewReady=True))
        generation, cursor, volume = 1, 0, 0

        def verify(n):
            included = n is not None and n > 10
            rows = [dict(key="k", value=case.score(n))] if included else []
            check(case.java("query"), "{k=" + str(n) + "}" if included else "{}")
            check(read("query", predicate=pred), dict(entries=rows))
            check(read("get", key="k"), case.lookup(n))
            if case.near != "off":
                eventually(lambda: watch("nearGet", key="k"), case.lookup(n))
            eventually(lambda: watch("snapshot", **sub), dict(entries=rows, state="ready", generation=generation))

        def change(old, new, java, action=None):
            nonlocal cursor, volume
            if java:
                previous = case.java("remove" if new is None else f"put {new}")
                check(previous, "null" if old is None else str(old))
            else:
                args = dict(key="k", preflightPresence=True)
                reply = write("remove", **args) if new is None else write("put", **args, value=case.score(new))
                check(reply, dict(previous=case.lookup(old), presenceSource="preflight-serialized"))
                check(case.java("read"), "null" if new is None else str(new))
            if action is None:
                action = "upsert" if new is not None and new > 10 else "remove" if old and old > 10 else "ignore"
            if action != "ignore":
                result = watch("events", **sub, generation=generation, afterSequence=cursor, waitMs=4000)
                cursor += 1
                volume += 1
                mask = 41 if action == "upsert" else 20
                event = dict(**sub, generation=generation, sequence=cursor, key="k", filterId=mask,
                             mask=mask, lite=mask == 20,
                             type="insert" if old is None else "delete" if new is None else "update")
                if mask == 41:
                    event.update(old=case.lookup(old), new=case.lookup(new))
                check(result, dict(events=[event], nextSequence=cursor))
            verify(new)

        for vector in vectors:
            old, new = vector["old"], vector["new"]
            if old is not None:
                change(None, old, False)
            change(old, new, True, vector["action"])
            # A later same-key marker bounds the ignored cases.
            change(new, 31, False)
            change(31, None, False)

        change(None, 12, True)
        for n in [13, 14, 15]:
            check(watch("interrupt", **sub), dict(generation=generation, state="interrupted", reconnectHeld=True))
            watch("snapshot", **sub, error="INTERRUPTED")
            check(write("put", key="k", value=case.score(n))["previous"], case.lookup(n-1))
            check(watch("resume", **sub), dict(generation=generation+1, state="ready",
                                                subscriptions=["scores"], viewReady=True))
            check(watch("events", **sub, generation=generation, afterSequence=cursor)["events"], [])
            generation, cursor = generation+1, 0
            verify(n)
        check(watch("events", **sub, generation=1, afterSequence=0)["events"][0]["sequence"], 1)
        change(15, 0, True)
        change(0, 31, False)
        change(31, None, True)
        check(watch("events", **sub, generation=generation, afterSequence=cursor, waitMs=10),
              dict(events=[], nextSequence=cursor))
        check(watch("unsubscribe", **sub)["acknowledged"], True)

        # No view, then interrupt and verify the restored full and lite listeners.
        check(watch("subscribe", **sub, filters=filters, view=False)["viewReady"], False)
        check(watch("interrupt", **sub)["reconnectHeld"], True)
        check(watch("resume", **sub)["viewReady"], False)
        for index, (op, mask) in enumerate([("put 31", 41), ("remove", 20)]):
            case.java(op)
            observed = watch("events", **sub, generation=2, afterSequence=index, waitMs=4000)
            check([e["mask"] for e in observed["events"]], [mask])
            volume += 1
        check(watch("unsubscribe", **sub)["acknowledged"], True)
        check(case.java("read"), "null")
    case.report(transitions=len(vectors), events=volume, recoveries=4)


def evolution(case, expected):
    def account(n):
        return dict(typeId=10002, version=2, fields=dict(owner="Ada", balance=str(n), currency="EUR"))

    with case.peer("writer") as write, case.peer("reader") as read:
        check(case.java("seed"), "null")
        check(read("get", key="a"), dict(present=True, value=account(42)))
        check(write("editAccountV1", key="a", typeId=10002, readerVersion=1, patch=dict(balance="43")),
              dict(value=dict(typeId=10002, version=1, fields=dict(owner="Ada", balance="43")), dataVersion=2))
        check(case.java("read"), "Ada 43 EUR")
        check(read("get", key="a"), dict(present=True, value=account(43)))
        if case.metadata["service"] == "pof":
            check(case.storage.request(f"observe {case.cache} a", "VALUE").lower(), expected)
        check(write("put", key="a", value=account(9007199254740993))["previous"], dict(present=True, value=account(43)))
        check(case.java("remove"), "Ada 9007199254740993 EUR")
    case.report(dataVersion=2, currency="EUR")


def restarts(opts, s2, cp):
    """Retain storage and two real Go subscriptions across two proxy JVM restarts."""
    cluster = "go-s4-" + uuid.uuid4().hex
    ports = s2.ports()
    main = "grpc.client.interop.S4Member"
    with s2.member(cp, "storage", cluster, *ports, main) as storage, ExitStack() as proxy, ExitStack() as clients:
        proxy.enter_context(s2.member(cp, "proxy", cluster, *ports, main))
        watches = []
        sub = dict(subscriptionId="restart")
        for wire, protocol in (("json", "v1"), ("pof", "v0")):
            case = Case(opts, (storage, None, ports[1]), "pof", wire, protocol, "off", "scores")
            case.metadata["scenario"] = "restart"
            watch = clients.enter_context(case.peer("subscriber"))
            pred = dict(kind="greaterThan", threshold=case.score(10))
            filters = [dict(id=m, mask=m, lite=m == 20, predicate=pred) for m in (20, 41)]
            check(case.java("put 12"), "null")
            check(watch("subscribe", **sub, filters=filters, view=True)["viewReady"], True)
            watches.append((case, watch))

        for generation in (2, 3):
            for _, watch in watches:
                check(watch("interrupt", **sub)["reconnectHeld"], True)
            proxy.close()
            for case, _ in watches:
                check(case.java("put 15"), "12")
            proxy.enter_context(s2.member(cp, "proxy", cluster, *ports, main))
            for case, watch in watches:
                check(watch("resume", **sub)["generation"], generation)
                check(watch("snapshot", **sub)["entries"], [dict(key="k", value=case.score(15))])
                check(case.java("put 12"), "15")
                row, = watch("events", **sub, generation=generation, afterSequence=0, waitMs=4000)["events"]
                check(row["new"], case.lookup(12))
                eventually(lambda: watch("snapshot", **sub)["entries"], [dict(key="k", value=case.score(12))])

        for case, watch in watches:
            check(watch("unsubscribe", **sub)["acknowledged"], True)
            check(case.java("remove"), "12")
    for case, _ in watches:
        case.report(proxyRestarts=2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("classpath", type=Path)
    parser.add_argument("peer", type=Path)
    parser.add_argument("--ce", required=True)
    opts = parser.parse_args()
    sys.path.insert(0, str(HERE.parent / "pof"))
    import interop
    opts.pin = interop.verify_fixture(opts.fixture)
    manifest = json.loads((opts.fixture.parent / "pof/manifest.json").read_bytes())
    check(len(manifest["view"]["events"]), 8)
    sys.path.insert(0, str(opts.fixture.resolve()))
    import run as s2
    deps = opts.classpath.read_text().strip()
    core, = [Path(p) for p in deps.split(os.pathsep) if Path(p).name == f"coherence-{opts.ce}.jar"]
    print(json.dumps(dict(fixture=opts.pin, contractSha256=CONTRACT, ce=opts.ce,
                          image=os.getenv("GO_CE_IMAGE"), peerSha256=hashlib.sha256(opts.peer.read_bytes()).hexdigest(),
                          coreSha256=hashlib.sha256(core.read_bytes()).hexdigest())), flush=True)
    # Invalid framing must fail before connecting or writing any response.
    bad = subprocess.run([opts.peer, "127.0.0.1", "1", "bad-input", "pof", "reader"],
                         input=b"{bad json\n", capture_output=True, timeout=10)
    if bad.returncode != 1 or bad.stdout or b"JSON" not in bad.stderr:
        raise AssertionError("malformed input did not fail cleanly")
    with tempfile.TemporaryDirectory() as temp:
        recovery = s2.MAIN / "java/grpc/client/interop/recovery"
        cp = s2.compile_fixture(deps, temp, [recovery / "InteropBarriers.java", recovery / "InteropReferenceCache.java",
                                             HERE / "S4Member.java"])
        restarts(opts, s2, cp)
        with s2.cluster(cp, "grpc.client.interop.S4Member") as members:
            for protocol in ("v1", "v0"):
                for service in ("pof", "java"):
                    for wire, near in (("pof", "off"), ("pof", "invalidate"), ("pof", "update"),
                                       ("json", "off"), ("json", "invalidate"), ("json", "update")):
                        scores(Case(opts, members, service, wire, protocol, near, "scores"), manifest["view"]["events"])
                    evolution(Case(opts, members, service, "pof", protocol, "off", "evolution"), s2.EXPECTED[43])


if __name__ == "__main__":
    try:
        main()
    except Exception as failure:
        print(json.dumps(dict(ok=False, error=str(failure))), flush=True)
        raise
