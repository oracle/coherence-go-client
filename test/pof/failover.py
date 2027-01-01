# Copyright (c) 2027 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Replace real proxies while a Go session retains its NameService target."""

from contextlib import ExitStack
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import uuid


def closed(member):
    if member.process.returncode != getattr(member, "expected_exit", 0) or member.reader.is_alive():
        raise RuntimeError(f"unclean {member.role} shutdown: {member.process.returncode}")
    try:
        os.kill(member.process.pid, 0)
    except ProcessLookupError:
        return
    raise RuntimeError(f"owned JVM {member.process.pid} still exists")


def run_failover(s2, cp, test, protocol, shutdown="graceful"):
    cluster = "go-failover-" + uuid.uuid4().hex
    cluster_port, first_port, ns_port = s2.ports()
    used = {cluster_port, first_port, ns_port}
    endpoints = []
    main = "grpc.client.interop.FailoverMember"
    members = []
    try:
        _run(s2, cp, test, protocol, cluster, cluster_port, first_port, ns_port, main, used, endpoints, members, shutdown)
    finally:
        primary = sys.exc_info()[1]
        failures = []
        for member in members:
            try:
                closed(member)
                status = "clean"
            except Exception as error:
                failures.append(str(error))
                status = str(error)
            print(json.dumps(dict(cleanup=status, role=member.role, pid=member.process.pid, exit=member.process.returncode, expectedExit=getattr(member, "expected_exit", 0))), flush=True)
        if failures:
            if primary is None:
                raise RuntimeError("; ".join(failures))
            print("cleanup failures: " + "; ".join(failures), file=sys.stderr)
    print(json.dumps(dict(failover="passed", protocol="v" + protocol, endpoints=endpoints,
                          generations=3, handles=8, shutdown=shutdown, cleanup="clean")), flush=True)


def _run(s2, cp, test, protocol, cluster, cluster_port, first_port, ns_port, main, used, endpoints, members, shutdown):
    with s2.member(cp, "storage", cluster, cluster_port, first_port, ns_port, main) as storage:
        members.append(storage)
        with ExitStack() as proxies:
            proxy = proxies.enter_context(s2.member(cp, "proxy", cluster, cluster_port, first_port, ns_port, main))
            members.append(proxy)
            endpoints.append(f"{s2.HOST}:{first_port}")
            env = dict(os.environ, GO_FAILOVER_NS=f"{s2.HOST}:{cluster_port}",
                       GO_FAILOVER_ENDPOINT=endpoints[-1], GO_POF_TEST_PROTOCOL=protocol)
            cmd = [str(test), "-test.v", "-test.run=^TestLiveEndpointFailover$", "-test.timeout=4m"]
            with subprocess.Popen(cmd, text=True, env=env, stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE) as go:
                lines = queue.Queue()

                def read():
                    for line in go.stdout:
                        lines.put(line)
                    lines.put(None)

                reader = threading.Thread(target=read, daemon=True)
                reader.start()
                passed, phases = False, []
                try:
                    while (line := lines.get(timeout=90)) is not None:
                        print(line, end="", file=sys.stderr, flush=True)
                        if line.strip() == "PEER rotate":
                            if len(endpoints) >= 3:
                                raise RuntimeError("unexpected extra proxy replacement")
                            if shutdown == "abrupt":
                                # Planned endpoint loss is distinct from cleanup escalation.
                                if proxy.process.poll() is not None:
                                    raise RuntimeError("proxy exited before the planned endpoint loss")
                                proxy.expected_exit = -signal.SIGKILL
                                proxy.process.kill()
                                proxy.process.wait(timeout=10)
                                proxy.reader.join(timeout=5)
                            proxies.close()
                            closed(proxy)
                            port = next(p for p in s2.ports() if p not in used)
                            used.add(port)
                            proxy = proxies.enter_context(s2.member(cp, "proxy", cluster, cluster_port, port, ns_port, main))
                            members.append(proxy)
                            endpoints.append(f"{s2.HOST}:{port}")
                            print(endpoints[-1], file=go.stdin, flush=True)
                        elif line.startswith("PEER put "):
                            value = storage.request(line[5:].strip(), "PUT")
                            print(value, file=go.stdin, flush=True)
                        elif line.startswith("FAILOVER "):
                            phases.append(json.loads(line[9:]))
                        elif line.startswith("--- PASS: TestLiveEndpointFailover "):
                            passed = True
                    if go.wait(timeout=10) or not passed:
                        raise RuntimeError("changed-endpoint failover did not pass")
                    if len(endpoints) != 3 or len(phases) != 3:
                        raise RuntimeError("missing endpoint generations")
                    for generation, phase in enumerate(phases):
                        if phase != dict(generation=generation, endpoint=endpoints[generation], handles=8):
                            raise RuntimeError(f"unexpected phase receipt {phase}")
                finally:
                    if go.poll() is None:
                        go.kill()
                        go.wait(timeout=10)
                    reader.join(timeout=5)
                    if reader.is_alive():
                        raise RuntimeError("Go output reader did not stop")
            proxies.close()
            closed(proxy)

