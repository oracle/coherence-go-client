# Copyright (c) 2027 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Qualify installed consumers on pinned native and dual-proxy deployments."""

import argparse
from contextlib import contextmanager
import errno
import hashlib
import json
import os
from pathlib import Path
import random
import re
import shutil
import signal
import socket
import subprocess
import time
import uuid
from urllib.parse import unquote, urlparse

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "testdata"
PROFILES = FIXTURE / "transport"
MODULE = "github.com/oracle/coherence-go-client/v2"
LOOPBACK = "127.0.0.1"


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build(out, receipt):
    # Use only the graph resolved by the external consumer. Never look in
    # the caller's workspace, the public proxy or its normal module cache.
    env = dict(os.environ, GOENV="off", GOFLAGS="", GOWORK="off", GOTOOLCHAIN="local",
               GOMODCACHE=str(out / "module-cache" / receipt["commit"]), GOPROXY="off")
    consumer = out / "consumer"
    subprocess.run(["go", "mod", "verify"], env=env, cwd=consumer, check=True, timeout=60)
    result = {}
    for profile in ("default", "native", "mixed"):
        src = consumer / profile
        src.mkdir()
        shutil.copy(PROFILES / "check.go", src)
        for source in (PROFILES / profile).glob("*.go"):
            shutil.copy(source, src)
        binary = out / profile
        subprocess.run(["go", "build", "-mod=readonly", "-race", "-o", binary, "."],
                       cwd=src, env=env, check=True, timeout=300)
        info = json.loads(subprocess.check_output(["go", "version", "-m", "-json", binary], env=env))
        dependencies = info["Deps"]
        require(not any("Replace" in d for d in dependencies), "unexpected replacement")
        selected = [d for d in dependencies if d["Path"] == MODULE]
        require(selected == [{"Path": MODULE, "Version": receipt["version"], "Sum": receipt["moduleSum"]}],
                f"{profile}: unexpected dependency {selected}")
        flags = {s["Key"]: s.get("Value", "") for s in info["Settings"]}
        require(flags.get("-race") == "true", "race detector missing")
        result[profile] = {"sha256": sha(binary), "build": info}
        print(f"{profile}: {info['GoVersion']} -race {selected[0]}", flush=True)
    return result


def classpath(out):
    cp_file = out / "classpath.txt"
    subprocess.run(["mvn", "-B", "-ntp", "-f", FIXTURE / "pom.xml",
                    "org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath",
                    f"-Dmdep.outputFile={cp_file}"], check=True, timeout=240)
    jars = [Path(p) for p in cp_file.read_text().strip().split(os.pathsep)]
    require(all(p.is_absolute() and p.is_file() for p in jars), "expected absolute JAR paths")
    actual = [f"{sha(jar)}  {jar.name}" for jar in jars]
    expected = [row for row in (PROFILES / "ce26.10.sha256").read_text().splitlines()
                if row and not row.startswith("#")]
    require(actual == expected, f"unexpected Java classpath: {actual}")
    # Pass only fixture-owned paths to the Java tools. Keep the pinned
    # order and resolve these links when checking loaded class origins.
    lib = out / "lib"
    lib.mkdir()
    entries = [lib / f"{i}.jar" for i in range(len(expected))]
    for link, jar in zip(entries, jars):
        link.symlink_to(jar)
    print(f"CE 26.10: verified {len(jars)} classpath entries", flush=True)
    return os.pathsep.join(map(str, entries)), actual


def server(out, head, version):
    cp, actual = classpath(out)
    module = out / "module-cache" / head / f"{MODULE}@{version}"
    require(json.loads((out / "module.json").read_text())["Dir"] == str(module), "unexpected module directory")
    data = module / "coherence/internal/extend/testdata"
    classes = out / "classes"
    classes.mkdir()
    model = ["Asset", "Tracked", "Parcel", "Destination", "Peer"]
    sources = [data / f"{name}.java" for name in model] + [FIXTURE / "ConsumerPeer.java"]
    subprocess.run(["javac", "-encoding", "UTF-8", "-proc:none", "-cp", cp, "-d", classes, *sources],
                   check=True, timeout=60)
    subprocess.run(["java", "-cp", cp, "com.tangosol.io.pof.generator.PortableTypeGenerator", classes],
                   check=True, timeout=60)
    return os.pathsep.join([str(classes), str(data), cp]), actual


def ports():
    # Stay below the usual Linux and macOS ephemeral ranges so an outbound
    # connection is less likely to take a port while Java starts. The
    # cluster needs UDP and TCP on the same port.
    for _ in range(20):
        with socket.socket() as cluster, socket.socket(type=socket.SOCK_DGRAM) as udp, \
                socket.socket() as grpc, socket.socket() as extend:
            ports = random.sample(range(15000, 32000), 3)
            try:
                for sock, port in zip((cluster, grpc, extend), ports):
                    sock.bind((LOOPBACK, port))
                udp.bind(cluster.getsockname())
            except OSError as exc:
                if exc.errno != errno.EADDRINUSE:
                    raise
                continue
            return ports
    raise RuntimeError("cannot reserve a TCP/UDP cluster port")


def origins(out, cp, version):
    # The classpath hashes establish which artifacts are available.
    # Check which providers actually handled this deployment, too.
    classes, _, *jars = cp.split(os.pathsep)
    resolved = [Path(jar).resolve() for jar in jars]
    files = {p.name: p for p in resolved}
    core = files["coherence-26.10.jar"]
    expected = {
        "com.tangosol.coherence.component.util.daemon.queueProcessor.service.grid.partitionedService.PartitionedCache": core,
        "com.tangosol.io.pof.ConfigurablePofContext": core,
        "com.tangosol.coherence.component.net.extend.messageFactory.NamedCacheFactory": core,
        "com.oracle.coherence.io.json.JsonSerializer": files["coherence-json-26.10.jar"],
        "com.oracle.coherence.grpc.proxy.NettyNamedCacheService": files["coherence-grpc-proxy-26.10.jar"],
        "sample.Parcel": Path(classes).resolve(),
    }
    route = ("cache.NamedCacheProxyProtocol" if version == "v1" else "v0.NamedCacheService")
    expected["com.oracle.coherence.grpc.proxy.common." + route] = files["coherence-grpc-proxy-common-26.10.jar"]
    return loaded_providers(out / f"{version}-classes.log", expected)


def loaded_providers(path, expected):
    loaded = {}
    with path.open() as log:
        for line in log:
            match = re.search(r"\[class,load\] (\S+) source: (.+)", line)
            if match and match[1] in expected:
                key, uri = match.groups()
                provider = Path(unquote(urlparse(uri).path)).resolve()
                require(uri.startswith("file:") and provider == expected[key], f"wrong provider for {key}: {uri}")
                loaded[key] = provider.name
    require(loaded.keys() == expected.keys(), f"missing providers: {expected.keys() - loaded.keys()}")
    return loaded


def application(out, profile, args):
    # Capture only successful, reaped processes in the qualification receipt.
    with subprocess.Popen([out / profile, *args], cwd=out) as app:
        try:
            require(app.wait(90) == 0, f"{profile} failed")
        finally:
            stop(app)
    return {"pid": app.pid, "exitCode": app.returncode}


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(10)


def wait_for(java, log, marker):
    end = time.monotonic() + 60
    while marker not in log.read_text().splitlines():
        require(java.poll() is None and time.monotonic() < end, f"missing Java signal {marker}")
        time.sleep(0.1)


@contextmanager
def peer(cmd, log, ready):
    with log.open("w") as output, subprocess.Popen(
            cmd, cwd=log.parent, stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT) as java:
        try:
            wait_for(java, log, ready)
            yield java
            java.stdin.close()
            require(java.wait(30) == 0 and "VERIFIED" in log.read_text().splitlines(),
                    "Java storage verification failed")
        except BaseException:
            stop(java)
            print(log.read_text()[-4000:], flush=True)
            raise


def exercise(out, cp, version):
    cluster, grpc, extend = ports()
    name = "go-consumer-" + uuid.uuid4().hex
    protocol = 1 if version == "v1" else 0
    log = out / f"{version}-server.log"
    cmd = ["java", "-Xmx512m", f"-Xlog:class+load=info:file={version}-classes.log",
           "-Djava.net.preferIPv4Stack=true", f"-Dcoherence.cluster={name}",
           f"-Dcoherence.wka={LOOPBACK}", f"-Dcoherence.localhost={LOOPBACK}",
           f"-Dcoherence.clusterport={cluster}", f"-Dproof.port={extend}",
           "-Dcoherence.serializer=pof", "-Dcoherence.cacheconfig=server.xml",
           "-Dcoherence.pof.config=pof.xml", "-Dcoherence.grpc.enabled=true",
           f"-Dcoherence.grpc.server.address={LOOPBACK}", f"-Dcoherence.grpc.server.port={grpc}",
           f"-Dcom.oracle.coherence.grpc.services.proxy.v1.ProxyServiceGrpc.enabled={str(version=='v1').lower()}",
           "-cp", cp, "sample.ConsumerPeer"]
    classic = os.getenv("EXTEND_DOTNET_PEER")
    if classic:
        cmd.append("classic")
    ga, xa = f"{LOOPBACK}:{grpc}", f"{LOOPBACK}:{extend}"
    consumers = {}
    with peer(cmd, log, "READY 26.10 com.tangosol.io.pof.ConfigurablePofContext") as java:
        for profile, args in (("default", [ga, str(protocol)]), ("native", [xa]),
                              ("mixed", [ga, xa, str(protocol)])):
            print(f"{version}: {profile}", flush=True)
            consumers[profile] = application(out, profile, args)
        if classic:
            data = Path(cp.split(os.pathsep)[1])
            subprocess.run(["dotnet", Path(classic).resolve(), str(extend)], cwd=data.parent,
                           check=True, timeout=30)
            print(f"{version}: classic .NET read the Go bulk and edited the parcel", flush=True)
        java.stdin.write(b"messaging\n")
        java.stdin.flush()
        wait_for(java, log, "MESSAGING")
        consumers["messaging"] = application(out, "native", [xa, "messaging"])
        java.stdin.write(b"verify\n")
    require("Oracle Coherence Version 26.10 Build 123790" in log.read_text(), "unexpected server build")
    providers = origins(out, cp, version)
    print(f"{version}: independent Java readback passed, {len(providers)} providers, PID {java.pid} exited 0", flush=True)
    return {"cluster": name, "ports": [cluster, grpc, extend], "pid": java.pid, "exitCode": java.returncode,
            "consumers": consumers, "cacheProtocol": protocol, "providers": providers, "logSHA256": sha(log),
            "classicPeerSHA256": sha(Path(classic)) if classic else None}


# The readiness fixtures use only the core, with no gRPC or JSON jars.
# Mirror the immutable core inputs of TestJavaReadiness in build.yaml.
OLDER_CORES = {
    10: ("14.1.1-0-29", "a8fd356687c41e3654edf6b549badbe1e93a6bc4d251d74438a731a71a6efa9a"),
    11: ("14.1.2-0-10", "4353be734cad788209355a5f369e5551d5bbb43ec9d02d731791e0258063b403"),
    12: ("15.1.1-0-6", "a74e7c68e78350076a94713cac6751409fb093e4ea03140fd6b73806260a1fc9"),
}


def older_core(out, version):
    release, digest = OLDER_CORES[version]
    target = out / "lib" / f"coherence-{release}.jar"
    source = os.getenv(f"EXTEND_COHERENCE_V{version}_JAR")
    if source:
        target.symlink_to(Path(source).resolve(strict=True))
    else:
        url = "https://repo.maven.apache.org/maven2/com/oracle/coherence/ce/coherence"
        subprocess.run(["curl", "--fail", "--silent", "--show-error", "--retry", "3",
                        "--max-time", "60", "--proto", "=https", "--output", target,
                        f"{url}/{release}/{target.name}"], check=True, timeout=260)
    require(sha(target) == digest, f"wrong Coherence CE core for {release}")
    return target


def native_profile(out, data, core, version):
    label = f"native-{version}"
    classes = out / label
    classes.mkdir()
    subprocess.run(["javac", "-proc:none", "-cp", core, "-d", classes, data / "ReadyPeer.java"],
                   check=True, timeout=60)
    cp = os.pathsep.join(map(str, [classes, data, core]))
    cluster, _, extend = ports()
    name = "go-ready-" + uuid.uuid4().hex
    log = out / f"{label}-server.log"
    cmd = ["java", "-Xmx384m", f"-Xlog:class+load=info:file={label}-classes.log",
           "-Djava.net.preferIPv4Stack=true", f"-Dcoherence.cluster={name}",
           f"-Dcoherence.wka={LOOPBACK}", f"-Dcoherence.localhost={LOOPBACK}",
           f"-Dcoherence.clusterport={cluster}", f"-Dproof.port={extend}",
           "-Dcoherence.serializer=pof", "-Dcoherence.cacheconfig=readiness.xml",
           "-Dcoherence.pof.config=coherence-pof-config.xml", "-cp", cp, "sample.ReadyPeer"]
    with peer(cmd, log, "READY") as java:
        consumer = application(out, "native", [f"{LOOPBACK}:{extend}", str(version)])
        java.stdin.write(b"verify-membership\n")
    providers = loaded_providers(out / f"{label}-classes.log", {
        "sample.ReadyPeer": classes.resolve(),
        "com.tangosol.coherence.component.net.extend.messageFactory.NamedCacheFactory": core.resolve(),
        "com.tangosol.io.pof.ConfigurablePofContext": core.resolve(),
    })
    print(f"{label}: Java verified storage, PID {java.pid} exited 0", flush=True)
    return {"cluster": name, "ports": [cluster, extend], "pid": java.pid, "exitCode": java.returncode,
            "consumer": consumer, "core": core.resolve().name, "coreSHA256": sha(core),
            "providers": providers, "logSHA256": sha(log)}


def run(out, head, version, java_version):
    receipt = json.loads((out / "receipt.json").read_text())
    require(receipt["status"] == "PASS" and not receipt["published"] and receipt["commit"] == head
            and receipt["version"] == version,
            "invalid installation")
    builds = build(out, receipt)
    cp, jars = server(out, head, version)
    _, data, core, *_ = cp.split(os.pathsep)
    profiles = {v: native_profile(out, Path(data), older_core(out, v), v) for v in OLDER_CORES}
    profiles[13] = native_profile(out, Path(data), Path(core), 13)
    runs = {v: exercise(out, cp, v) for v in ("v1", "v0")}
    result = {"candidate": receipt, "builds": builds, "java": java_version, "classpath": jars,
              "profiles": profiles, "runs": runs}
    (out / "transport.json").write_text(json.dumps(result, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="new directory outside the checkout")
    out = parser.parse_args().out.resolve()
    require(os.pathsep not in str(out), "output path contains a classpath separator")
    root = HERE.parent.parent
    require(not out.is_relative_to(root), "use an external output directory")
    java_version = subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT, text=True)
    require(re.search(r'version "21[."]', java_version), "use JDK 21")
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=HERE, text=True).strip()
    dirty = subprocess.check_output(["git", "status", "--porcelain", "--", "tools/releasecheck"], cwd=root)
    require(not dirty, "commit the transport fixtures before qualification")
    version = f"v2.0.0-transportcheck.g{head[:12]}"
    subprocess.run(["go", "run", "-mod=readonly", ".", "-version", version,
                    "-ref", head, "-out", out], cwd=HERE, check=True, timeout=480,
                   env=dict(os.environ, GOWORK="off", GOTOOLCHAIN="local"))
    run(out, head, version, java_version)


if __name__ == "__main__":
    def terminate(*_):
        raise SystemExit(1)

    signal.signal(signal.SIGTERM, terminate)
    main()
