# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Run Go tests against the shared Java split-member conversion fixture."""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path, help="grpc-client-tck/fixtures/live directory")
    parser.add_argument("classpath", type=Path, help="Maven dependency classpath file")
    parser.add_argument("protocol", choices=["0", "1"])
    args = parser.parse_args()
    sys.path.insert(0, str(args.fixture.resolve()))
    import run as s2

    if args.protocol == "0":
        os.environ["JAVA_TOOL_OPTIONS"] = (
            os.getenv("JAVA_TOOL_OPTIONS", "")
            + " -Dcom.oracle.coherence.grpc.services.proxy.v1.ProxyServiceGrpc.enabled=false"
        )
    here = Path(__file__).resolve().parent
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        test = root / "pof.test"
        subprocess.run(["go", "test", "-race", "-c", "-o", test, "."], cwd=here, check=True)
        cp = s2.compile_fixture(args.classpath.read_text().strip(), temp, [
            s2.MAIN / "java/grpc/client/interop/PortableFixtures.java", here / "KeyPeer.java",
        ])
        # Supplement S2 with only S1's key. Keep the instrumented Account.
        config = root / "grpc/client/interop/conversion/pof-config.xml"
        mapping = ET.parse(config)
        types = mapping.find("{*}user-type-list")
        key = ET.parse(s2.MAIN / "resources/grpc/client/interop/pof-config-v2.xml").find(
            ".//{*}user-type[{*}type-id='10001']"
        )
        if types is None or key is None:
            raise ValueError("Missing S1 composite key or S2 type registry")
        types.append(key)
        ET.register_namespace("", "http://xmlns.oracle.com/coherence/coherence-pof-config")
        ET.register_namespace("xsi", "http://www.w3.org/2001/XMLSchema-instance")
        config.chmod(0o600)  # The temporary copy can inherit a read-only checkout mode.
        mapping.write(config, encoding="utf-8")
        with s2.cluster(cp, "grpc.client.interop.KeyPeer") as (storage, _, port):
            env = dict(os.environ, GO_POF_TEST_ADDRESS=f"{s2.HOST}:{port}",
                       GO_POF_TEST_PROTOCOL=args.protocol, GO_POF_TEST_PEER="1")
            cmd = [test, "-test.v", "-test.timeout=2m", "-test.run=^(TestLive|TestJavaKeyExchange)"]
            with subprocess.Popen(cmd, env=env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
                try:
                    for line in process.stdout:
                        print(line, end="", flush=True)
                        if line.startswith("PEER exchange "):
                            reply = storage.request(line[5:].strip(), "KEY")
                            print(reply, file=process.stdin, flush=True)
                    if process.wait(timeout=10):
                        raise RuntimeError("Go interoperability tests failed")
                finally:
                    if process.poll() is None:
                        process.kill()


if __name__ == "__main__":
    main()
