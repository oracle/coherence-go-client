# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Exchange typed messages with a native storage-side Java peer."""

import os
import subprocess
import sys


def run_messaging(s2, cp, test, ce):
    # This peer uses the shipped cache and topic configuration, so give it a
    # separate cluster. Leave the cache-only S2 services and counters alone.
    with s2.cluster(cp, "grpc.client.interop.PortableMessagingPeer") as (storage, _, port):
        env = dict(os.environ, GO_POF_MESSAGING=f"{s2.HOST}:{port}", GO_POF_TEST_CE=ce)
        cmd = [test, "-test.v", "-test.timeout=2m", "-test.run=^TestPortableMessaging$"]
        with subprocess.Popen(cmd, env=env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
            passed = False
            try:
                for line in process.stdout:
                    if line.startswith("MESSAGE "):
                        response = storage.request(line[len("MESSAGE "):].strip(), "OK")
                        print(response, file=process.stdin, flush=True)
                    else:
                        print(line, end="", file=sys.stderr, flush=True)
                        passed |= line.startswith("--- PASS: TestPortableMessaging ")
            finally:
                if process.poll() is None and not process.stdout.closed:
                    process.stdin.close()
            if process.wait(timeout=10) or not passed:
                raise RuntimeError("Go and Java portable messaging exchange failed")
