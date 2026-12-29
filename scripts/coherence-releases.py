#!/usr/bin/env python3
# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

import argparse
import json
import re
import sys
import xml.etree.ElementTree as ET


RELEASE_LINES = (
    ("14.1.1.0.x", r"14\.1\.1-0-([0-9]+)", "17", "javax", False),
    ("15.1.1.0.x", r"15\.1\.1-0-([0-9]+)", "17", "jakarta", True),
    ("14.1.2.0.x", r"14\.1\.2-0-([0-9]+)", "17", "javax", True),
    ("26.1.0.0.x", r"26\.1\.0-0-([0-9]+)", "21", "jakarta", True),
    ("26.10", r"26\.10(?:\.([0-9]+))?", "21", "jakarta", True),
)
SNAPSHOT = "27.01-SNAPSHOT"
IMAGE = "phx.ocir.io/odx-stateservice/coherence-ce"


def release(line, version, jdk, profile, grpc):
    return {
        "line": line,
        "version": version,
        "image": f"{IMAGE}:{version}",
        "jdk": jdk,
        "profiles": ",-jakarta,javax" if profile == "javax" else ",jakarta,-javax",
        "base_image": "gcr.io/distroless/java" + ("21-debian13" if jdk == "21" else "17-debian12"),
        "grpc": grpc,
    }


def resolve(metadata):
    versions = [node.text.strip() for node in metadata.findall("./versioning/versions/version") if node.text]
    releases = []
    for line, pattern, jdk, profile, grpc in RELEASE_LINES:
        candidates = []
        for version in versions:
            match = re.fullmatch(pattern, version)
            if match:
                patch = int(match[1]) if match[1] else -1
                candidates.append((patch, version))
        if not candidates:
            raise ValueError(f"Maven Central metadata has no release for Coherence CE {line}")
        _, version = max(candidates)
        releases.append(release(line, version, jdk, profile, grpc))
    releases.append(release(SNAPSHOT, SNAPSHOT, "21", "jakarta", True))
    return releases


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Resolve supported Coherence CE releases from Maven metadata.")
    parser.add_argument("--metadata-file", help="Maven metadata XML file. Defaults to standard input.")
    args = parser.parse_args()
    try:
        releases = resolve(ET.parse(args.metadata_file or sys.stdin))
    except (OSError, ET.ParseError, ValueError) as error:
        sys.exit(str(error))
    matrices = {
        "startup_only": [entry for entry in releases if not entry["grpc"]],
        "grpc": [entry for entry in releases if entry["grpc"]],
        "dapr": [entry for entry in releases if entry["jdk"] == "21"],
        "topics": [entry for entry in releases if entry["grpc"] and entry["line"] != "14.1.2.0.x"],
        "perf": [entry for entry in releases if entry["line"] in {"14.1.2.0.x", "26.10"}],
    }
    for name, entries in matrices.items():
        print(f"{name}={json.dumps(entries, separators=(',', ':'))}")
    print(f"Selected Coherence CE versions: {', '.join(entry['version'] for entry in releases)}", file=sys.stderr)
