#!/usr/bin/env python3
# Copyright (c) 2027 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Run only the opt-in JSON evolution scenario with its exact test DTO."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
from urllib.parse import unquote, urlparse
from unittest.mock import patch
from xml.etree import ElementTree as ET
import zipfile

HERE = Path(__file__).resolve().parent
FIXTURE_SHA256 = "3454c9671c04ae5d0bdfbbafc305bbce0464f604a5de5f75409b4617ba4cedaf"
ALIAS = "jsonEvolution.Record"
RECORD = "grpc.client.interop.JsonEvolutionFixtures$Record"


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def configure(classes):
    """Change only generated resources; reject POF ID and alias collisions."""
    root = Path(classes)
    config = root / "grpc/client/interop/conversion/pof-config.xml"
    tree = ET.parse(config)
    types = tree.find("{*}user-type-list")
    if types is None:
        raise ValueError("No POF user-type-list")
    for item in types.findall("{*}user-type"):
        if item.findtext("{*}type-id") == "10011" or item.findtext("{*}class-name") == RECORD:
            raise ValueError("JSON evolution POF registration collision")
    aliases = root / "META-INF/type-aliases.properties"
    existing = aliases.read_text() if aliases.exists() else ""
    for line in existing.splitlines():
        if line.strip().startswith(ALIAS + "=") or line.strip().endswith("=" + RECORD):
            raise ValueError("JSON evolution alias collision")
    ns = "{http://xmlns.oracle.com/coherence/coherence-pof-config}"
    item = ET.SubElement(types, ns + "user-type")
    ET.SubElement(item, ns + "type-id").text = "10011"
    ET.SubElement(item, ns + "class-name").text = RECORD
    # Coherence's configuration lookup uses the unprefixed element names.
    ET.register_namespace("", "http://xmlns.oracle.com/coherence/coherence-pof-config")
    ET.register_namespace("xsi", "http://www.w3.org/2001/XMLSchema-instance")
    tree.write(config, encoding="utf-8")
    aliases.parent.mkdir(exist_ok=True)
    aliases.write_text(existing + "\n" + ALIAS + "=" + RECORD + "\n")


def origin_proofs(reply, cp):
    expected = {"com.tangosol.util.ExternalizableHelper", "com.oracle.coherence.io.json.JsonSerializer", RECORD}
    proofs = []
    for item in reply.split():
        name, url, digest = item.split("|")
        if name not in expected:
            raise ValueError("Unexpected or duplicate origin " + name)
        expected.remove(name)
        relative = name.replace(".", "/") + ".class"
        providers = []
        for entry in cp.split(os.pathsep):
            path = Path(entry).resolve()
            if path.is_dir() and (path / relative).is_file():
                providers.append((path, (path / relative).read_bytes()))
            elif path.is_file() and zipfile.is_zipfile(path):
                with zipfile.ZipFile(path) as jar:
                    if relative in jar.namelist():
                        providers.append((path, jar.read(relative)))
        parsed = urlparse(url)
        if parsed.scheme != "file" or len(providers) != 1:
            raise ValueError("Non-unique class provider " + name)
        source, data = providers[0]
        if source != Path(unquote(parsed.path)).resolve() or hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("Actual class origin mismatch " + name)
        proofs.append({"class": name, "source": str(source), "sha256": digest})
    if expected:
        raise ValueError("Missing actual origins")
    return proofs


def run_client(args, storage, port):
    env = dict(os.environ, GO_JSON_EVOLUTION_TEST="1", GO_POF_TEST_ADDRESS="127.0.0.1:" + port,
               GO_POF_TEST_PROTOCOL=args.protocol, GO_POF_TEST_CE=args.ce)
    command = [str(args.test_binary.resolve()), "-test.v", "-test.run", "^TestLiveJSONEvolution$", "-test.timeout", "100s"]
    passes = []
    with (args.output / "client.log").open("w") as log, subprocess.Popen(
            command, cwd=HERE, env=env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT) as client:
        expired = threading.Event()
        def terminate_client():
            expired.set()
            client.terminate()
        timer = threading.Timer(120, terminate_client)
        timer.start()
        try:
            for line in client.stdout:
                print(line, end="", flush=True)
                log.write(line)
                if line.startswith("PEER "):
                    request = line[5:].strip()
                    if not request.startswith("json-evolution "):
                        raise ValueError("Unexpected peer command")
                    reply = storage.request(request, "JSON-EVOLUTION")
                    log.write("JAVA-WITNESS " + reply + "\n")
                    client.stdin.write(reply + "\n")
                    client.stdin.flush()
                if "JSON EVOLUTION v" + args.protocol in line and " PASS:" in line:
                    passes.append(line.strip())
                if "--- SKIP:" in line:
                    raise AssertionError("Evolution scenario skipped")
            if client.wait(timeout=10) != 0 or expired.is_set() or len(passes) != 2:
                raise AssertionError("Evolution client failed or omitted a storage case")
        finally:
            timer.cancel()
            if client.poll() is None:
                client.terminate()
                client.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("classpath", type=Path)
    parser.add_argument("protocol", choices=("0", "1"))
    parser.add_argument("--test-binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--ce", default="retained-publication")
    args = parser.parse_args()
    import interop
    interop.verify_fixture(args.fixture.resolve())
    if sha(HERE / "JsonEvolutionFixtures.java") != FIXTURE_SHA256:
        raise ValueError("Peer Java fixture changed")
    args.output.mkdir(parents=True, exist_ok=False)
    deps = args.classpath.read_text().strip()
    sources = [HERE / "JsonEvolutionFixtures.java", HERE / "JsonEvolutionMember.java"]
    source = {"javaSources": {str(p): sha(p) for p in sources}, "runnerSha256": sha(__file__),
              "goTestSha256": sha(HERE / "json_evolution_live_test.go"),
              "binarySha256": sha(args.test_binary), "classpathSha256": sha(args.classpath),
              "gitCommit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=HERE, text=True).strip()}
    (args.output / "source.json").write_text(json.dumps(source, indent=2) + "\n")
    sys.path.insert(0, str(args.fixture.resolve()))
    import run as s2
    if args.protocol == "0":
        os.environ["JAVA_TOOL_OPTIONS"] = (os.environ.get("JAVA_TOOL_OPTIONS", "")
            + " -Dcom.oracle.coherence.grpc.services.proxy.v1.ProxyServiceGrpc.enabled=false").strip()
    classes = args.output / "classes"
    classes.mkdir()
    cp = s2.compile_fixture(deps, classes, sources)
    configure(classes)
    (args.output / "launch-classpath.txt").write_text(cp + "\n")
    owned, origins = [], []
    original_popen = subprocess.Popen
    def start_process(command, *positional, **keywords):
        process = original_popen(command, *positional, **keywords)
        if Path(command[0]).name == "java":
            role = next(arg.split("=", 1)[1] for arg in command if arg.startswith("-Dfixture.role="))
            owned.append((role, process, command))
            # Persist before waiting for READY so startup failures have PID proof too.
            (args.output / "launched.json").write_text(json.dumps([
                {"role": role, "pid": child.pid, "command": cmd} for role, child, cmd in owned
            ], indent=2) + "\n")
        return process
    failure = None
    try:
        with patch.object(s2.subprocess, "Popen", start_process), s2.cluster(cp, "grpc.client.interop.JsonEvolutionMember") as active:
            storage, proxy, port = active
            for member in (storage, proxy):
                proof = origin_proofs(member.request("json-evolution-origins", "JSON-EVOLUTION-ORIGINS"), cp)
                origins.append({"role": member.role, "pid": member.process.pid, "classes": proof})
            (args.output / "origins.json").write_text(json.dumps(origins, indent=2) + "\n")
            run_client(args, storage, port)
    except Exception as error:
        failure = error
    cleanup = []
    for role, process, _ in owned:
        pid, code = process.pid, process.poll()
        try:
            os.kill(pid, 0)
            absent = False
        except ProcessLookupError:
            absent = True
        cleanup.append({"role": role, "pid": pid, "exit": code, "pidAbsent": absent})
    (args.output / "cleanup.json").write_text(json.dumps(cleanup, indent=2) + "\n")
    if failure is not None:
        raise failure
    if len(cleanup) != 2 or any(x["exit"] != 0 or not x["pidAbsent"] for x in cleanup):
        raise AssertionError("Unclean member exit")
    result = {"jsonEvolution": "passed", "protocol": "v" + args.protocol, "ce": args.ce,
              "cases": 2, "rawReads": 10, "javaWitnesses": 10, "origins": origins,
              "cleanup": cleanup, "source": source}
    (args.output / "results.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
