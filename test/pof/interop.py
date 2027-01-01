# Copyright (c) 2026, 2027 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Run Go tests against the shared Java split-member conversion fixture."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid
import zipfile
import xml.etree.ElementTree as ET


HERE = Path(__file__).resolve().parent
JAVA = HERE.parents[1] / "java/coherence-go-test/conformance"


# These ConverterMap classes reproduced oracle/coherence#255. Only the
# v1 multi-entry Binary writes to Java storage are excluded on them.
# Unknown classes and the standalone qualification always run strictly.
CONVERTER_MAP = "com/tangosol/util/ConverterCollections$ConverterMap.class"
AFFECTED_BINARY_PUT_ALL = {
    "fe775c9ba2bcab41ecc6e0abe73fff18559028bbceb9caebf7df7b3d8e40a68e",  # 14.1.2-0-10
    "6296708b700656d648bb17a204a3fb57032bb7aa4317d6f2212ad1d140650123",  # 15.1.1-0-6
    "197f08ba11ae711433c10fa5170d57ee5196071d4b0cb801993ab87840c8d1c3",  # 26.1, 26.10, 27.01 build 82
}


def verify_fixture(live):
    pin = json.loads((JAVA / "fixture.json").read_text())
    manifest = (live.parent / "pof/manifest.json").read_bytes()
    if hashlib.sha256(manifest).hexdigest() != pin["sha256"] or json.loads(manifest)["revision"] != pin["revision"]:
        raise ValueError("Shared Java manifest differs from the pinned Go vectors")
    revision = os.getenv("GO_TCK_COMMIT")
    if revision and revision != pin["commit"]:
        raise ValueError(f"Unexpected Java fixture revision: {revision}")
    return pin


def measure(s2, members, cp, args):
    # Use the published S2 observer, including its frame and hook assertions.
    protocol = "v" + args.protocol
    port = members[2]

    def java(cache, op):
        return s2.run_operation([
            "java", "-XX:ActiveProcessorCount=2", "-Dcoherence.log.level=1",
            f"-Dcoherence.serialization.allowed={s2.PACKAGE}Account",
            f"-Dcoherence.cluster=go-probe-{uuid.uuid4().hex}", "-cp", cp,
            s2.PACKAGE + "InteropReferenceClient", s2.HOST, port, protocol, "pof", cache, op,
        ])

    def go(cache, op):
        return s2.run_operation([str(args.driver), s2.HOST, port, cache, op])

    os.environ["GO_POF_TEST_PROTOCOL"] = args.protocol
    for client, invoke in (("java", java), ("go", go), ("go-raw", go)):
        os.environ["GO_POF_RAW"] = "1" if client == "go-raw" else "0"
        for service in ("pof", "java"):
            s2.measure(members, client, protocol, "pof", service, invoke, args.ce)
    del os.environ["GO_POF_RAW"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path, help="grpc-client-tck/fixtures/live directory")
    parser.add_argument("classpath", type=Path, help="Maven dependency classpath file")
    parser.add_argument("protocol", choices=["0", "1"])
    parser.add_argument("--test-binary", type=Path, help="prebuilt Go test executable")
    parser.add_argument("--driver", type=Path, help="also run the S2 Java, Go and raw Go measurements")
    parser.add_argument("--ce", help="expected CE version")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--binary-put-all-only", action="store_true",
                      help="strictly check Binary PutAll on both stores, including known affected builds")
    mode.add_argument("--balanced-only", action="store_true", help="exercise indexes on two settled primary owners")
    mode.add_argument("--transfer-only", action="store_true", help="exercise ordered indexes across a storage join")
    mode.add_argument("--failover-only", action="store_true", help="replace discovered proxy endpoints while retaining sessions")
    parser.add_argument("--failover-stop", choices=["graceful", "abrupt"], default="graceful",
                        help="explicit proxy shutdown path for --failover-only")
    parser.add_argument("--strict-index", action="store_true", help="require full index usage even on known #244 builds")
    args = parser.parse_args()
    if args.failover_stop != "graceful" and not args.failover_only:
        parser.error("--failover-stop requires --failover-only")
    if args.strict_index and not args.transfer_only:
        parser.error("--strict-index requires --transfer-only")
    pin = verify_fixture(args.fixture.resolve())
    deps = args.classpath.read_text().strip()
    cores = [Path(p) for p in deps.split(os.pathsep)
             if Path(p).name.startswith("coherence-") and Path(p).name[10:11].isdigit()]
    if len(cores) != 1 or args.ce and cores[0].name != f"coherence-{args.ce}.jar":
        parser.error(f"unexpected CE core for {args.ce}: {cores}")
    # Detect the actual #228 proxy fix. A version label alone cannot
    # distinguish older snapshots or maintenance builds.
    helper = "com/oracle/coherence/grpc/proxy/common/v0/SortedResultHelper.class"
    sorted_results = False
    for jar in deps.split(os.pathsep):
        if Path(jar).name.startswith("coherence-grpc-proxy-common-"):
            with zipfile.ZipFile(jar) as archive:
                sorted_results = helper in archive.namelist()
            break
    # Both protocols and unordered key pages require a proxy with #248.
    # Builds 82 and 86 have the same verified Netty class.
    netty = "com/oracle/coherence/grpc/proxy/NettyNamedCacheService.class"
    limit_pages = False
    for jar in deps.split(os.pathsep):
        if Path(jar).name.startswith("coherence-grpc-proxy-"):
            with zipfile.ZipFile(jar) as archive:
                if netty in archive.namelist():
                    digest = hashlib.sha256(archive.read(netty)).hexdigest()
                    limit_pages = sorted_results and digest == "c7c6f81c4ae5db4e6d471d14d7be767987a12578a1199d3df3941a6f04ddbe1f"
                    break
    continuous = False
    for jar in deps.split(os.pathsep):
        if Path(jar).name.startswith("coherence-grpc-"):
            with zipfile.ZipFile(jar) as archive:
                if "com/oracle/coherence/grpc/messages/cache/v1/ContinuousAggregationRequest.class" in archive.namelist():
                    continuous = True
                    break
    args.ce = args.ce or cores[0].stem[len("coherence-"):]
    with zipfile.ZipFile(cores[0]) as archive:
        double_max = hashlib.sha256(archive.read("com/tangosol/util/aggregator/DoubleMax.class")).hexdigest()
        double_min = hashlib.sha256(archive.read("com/tangosol/util/aggregator/DoubleMin.class")).hexdigest()
        aliases = archive.read("META-INF/type-aliases.properties").decode().splitlines()
        names = ("LongMin", "LongMax", "LongSum", "DoubleMin", "DoubleMax", "DoubleSum", "DoubleAverage")
        numeric_aliases = all(aliases.count(f"util.aggregator.{name}=com.tangosol.util.aggregator.{name}") == 1
                              and aliases.count(f"aggregator.{name}=util.aggregator.{name}") == 1 for name in names)
    core_sha = hashlib.sha256(cores[0].read_bytes()).hexdigest()
    print(json.dumps(dict(fixture=pin, ce=args.ce, scope="", protocol="v" + args.protocol,
                          git=os.getenv("GITHUB_SHA"), image=os.getenv("GO_CE_IMAGE"),
                          sortedResults=sorted_results, coreSha256=core_sha)), flush=True)
    sys.path.insert(0, str(args.fixture.resolve()))
    import run as s2

    if args.protocol == "0":
        os.environ["JAVA_TOOL_OPTIONS"] = (
            os.getenv("JAVA_TOOL_OPTIONS", "")
            + " -Dcom.oracle.coherence.grpc.services.proxy.v1.ProxyServiceGrpc.enabled=false"
        )
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        test = args.test_binary or root / "pof.test"
        if not args.test_binary:
            subprocess.run(["go", "test", "-race", "-c", "-o", test, "."], cwd=HERE, check=True)
        with zipfile.ZipFile(cores[0]) as jar:
            converter = hashlib.sha256(jar.read(CONVERTER_MAP)).hexdigest()
        print(f"ConverterMap SHA256 {converter}", file=sys.stderr)
        if args.binary_put_all_only:
            cp = s2.compile_fixture(deps, temp)
            with s2.cluster(cp) as (_, _, port):
                env = dict(os.environ, GO_POF_TEST_ADDRESS=f"{s2.HOST}:{port}",
                           GO_POF_TEST_PROTOCOL=args.protocol, GO_POF_KNOWN_255="0")
                result = subprocess.run([test, "-test.v", "-test.run=^TestLiveBinaryPutAll$", "-test.timeout=1m"],
                                        env=env, text=True, stdout=subprocess.PIPE, check=False)
                print(result.stdout, end="", flush=True)
                result.check_returncode()
                if "--- PASS: TestLiveBinaryPutAll " not in result.stdout or "--- SKIP:" in result.stdout:
                    raise RuntimeError("Missing strict Binary PutAll checks")
            return
        if args.failover_only:
            from failover import run_failover
            cp = s2.compile_fixture(deps, temp, [HERE / "FailoverMember.java"])
            run_failover(s2, cp, test, args.protocol, args.failover_stop)
            return
        if args.transfer_only or args.balanced_only:
            from balanced import run_balanced
            from transfer import run_transfer
            cp = s2.compile_fixture(deps, temp, [HERE / "IndexMember.java"])
            if args.balanced_only:
                run_balanced(s2, cp, test, args.protocol)
            else:
                strict = args.strict_index or os.getenv("GO_INDEX_STRICT") == "1"
                run_transfer(s2, cp, test, args.protocol, cores[0], strict)
            return
        src = s2.MAIN / "java/grpc/client/interop"
        recovery = src / "recovery"
        cp = s2.compile_fixture(deps, temp, [
            HERE / "MapDeltaFixtures.java", HERE / "ReferenceFixtures.java", HERE / "RecorderFixtures.java", HERE / "PortableMessagingPeer.java",
            src / "PortableFixtures.java", recovery / "InteropBarriers.java",
            recovery / "InteropReferenceCache.java", recovery / "RecoveryCommands.java",
            JAVA / "SnapshotBarrier.java", HERE / "KeyPeer.java", HERE / "AssociationFixtures.java",
            HERE / "HierarchyFixtures.java", HERE / "ExtendFixtures.java", HERE / "NestedEditFixtures.java",
            HERE / "AggregateResultFixtures.java", HERE / "NumericFixtures.java", HERE / "DecimalFixtures.java", HERE / "DoubleMaxChecks.java", HERE / "OpaqueFixtures.java", HERE / "QueryOptionFixtures.java",
        ])
        if args.protocol == "1":
            from messaging import run_messaging
            run_messaging(s2, cp, test, args.ce)
        controls = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.ExtendFixtures"])
        if controls != (HERE.parents[1] / "coherence/testdata/extend.hex").read_bytes():
            raise ValueError("Java event, index or priority controls changed")
        print("Verified Java event, index and priority controls", file=sys.stderr)
        frames = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.AggregateResultFixtures"])
        if frames != (HERE.parents[1] / "coherence/testdata/aggregate-results.tsv").read_bytes():
            raise ValueError("Java JSON/POF result fixtures changed")
        print("Verified Java aggregate result pairs", file=sys.stderr)
        subprocess.run(["java", "-cp", cp, "grpc.client.interop.DoubleMaxChecks", double_max], check=True, stdout=sys.stderr)
        decimal = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.DecimalFixtures"])
        if decimal != (HERE / "testdata/decimal.hex").read_bytes():
            raise ValueError("Java decimal aggregation fixtures changed")
        print("Verified Java decimal aggregation fixtures", file=sys.stderr)
        numeric = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.NumericFixtures"])
        if numeric != (HERE / "testdata/numeric.hex").read_bytes():
            raise ValueError("Java numeric aggregation fixtures changed")
        print("Verified Java numeric aggregation fixtures", file=sys.stderr)
        options = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.QueryOptionFixtures"])
        if options != (HERE / "testdata/query-options.hex").read_bytes():
            raise ValueError("Java query option fixtures changed")
        print("Verified Java query option fixtures", file=sys.stderr)
        opaque = ["java", "-cp", cp, "grpc.client.interop.OpaqueFixtures"]
        output = subprocess.check_output([test, "-test.v", "-test.run=^TestOpaqueJavaEdits$"], text=True)
        edited, = [line.split()[1:] for line in output.splitlines() if line.startswith("OPAQUE ")]
        if len(edited) != 10 or subprocess.check_output(opaque + edited) != (HERE / "testdata/opaque.hex").read_bytes():
            raise ValueError("Java opaque field fixtures changed")
        print("Java verified ten opaque field edits including nine matching typed edits", file=sys.stderr)
        edits = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.NestedEditFixtures"])
        if edits != (HERE / "testdata/nested-edit.hex").read_bytes():
            raise ValueError("Java nested edit fixtures changed")
        print("Verified Java nested edit fixtures", file=sys.stderr)
        changes = ["java", "-cp", cp, "grpc.client.interop.MapDeltaFixtures"]
        controls = subprocess.check_output(changes, text=True)
        if controls != (HERE / "testdata/map-deltas.hex").read_text():
            raise ValueError("Java map edit or delta controls changed")
        output = subprocess.check_output([test, "-test.v", "-test.run=^TestJavaMapDeltas$"], text=True)
        edits, = [line.split()[1:] for line in output.splitlines() if line.startswith("MAP-DELTAS ")]
        subprocess.run([*changes, *edits], check=True)
        print("Verified Java and Go map deltas", file=sys.stderr)
        references = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.ReferenceFixtures"])
        if references != (HERE / "testdata/references.hex").read_bytes():
            raise ValueError("Java reference fixtures changed")
        print("Verified Java reference fixtures", file=sys.stderr)
        records = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.RecorderFixtures"])
        if records != (HERE / "testdata/recorder.hex").read_bytes():
            raise ValueError("Java recorder fixtures changed")
        print("Verified Java recorder fixtures", file=sys.stderr)
        # Run the unmodified supplemental Java generator against this release.
        routes = HERE / "testdata/association-pof-config.xml"
        resource = root / "tests/fixtures/pof/association-pof-config.xml"
        resource.parent.mkdir(parents=True, exist_ok=True)
        resource.write_bytes(routes.read_bytes())
        frames = subprocess.check_output(["java", "-cp", cp, "grpc.client.interop.AssociationFixtures"], cwd=root)
        if frames != (HERE / "testdata/association.hex").read_bytes():
            raise ValueError("Java association fixtures changed")
        print("Verified Java association fixtures", file=sys.stderr)
        hierarchy = ["java", "-cp", cp, "grpc.client.interop.HierarchyFixtures"]
        if subprocess.check_output(hierarchy) != (HERE / "testdata/hierarchy.hex").read_bytes():
            raise ValueError("Java hierarchy fixtures changed")
        # Extend only the temporary copy of the S2 registry.
        config = root / "grpc/client/interop/conversion/pof-config.xml"
        mapping = ET.parse(config)
        types = mapping.find("{*}user-type-list")
        key = ET.parse(s2.MAIN / "resources/grpc/client/interop/pof-config-v2.xml").find(
            ".//{*}user-type[{*}type-id='10001']"
        )
        if types is None or key is None:
            raise ValueError("Missing S1 composite key or S2 type registry")
        types.append(key)
        types.extend(ET.parse(routes).findall(".//{*}user-type"))
        ns = "{http://xmlns.oracle.com/coherence/coherence-pof-config}"
        item = ET.SubElement(types, ns + "user-type")
        ET.SubElement(item, ns + "type-id").text = "10005"
        ET.SubElement(item, ns + "class-name").text = "grpc.client.interop.KeyPeer$Item"
        item = ET.SubElement(types, ns + "user-type")
        ET.SubElement(item, ns + "type-id").text = "10009"
        ET.SubElement(item, ns + "class-name").text = "grpc.client.interop.KeyPeer$Bean"
        ET.register_namespace("", "http://xmlns.oracle.com/coherence/coherence-pof-config")
        ET.register_namespace("xsi", "http://www.w3.org/2001/XMLSchema-instance")
        config.chmod(0o600)  # The temporary copy can inherit a read-only checkout mode.
        mapping.write(config, encoding="utf-8")
        with s2.cluster(cp, "grpc.client.interop.KeyPeer") as members:
            storage, proxy, port = members
            if args.driver:
                measure(s2, members, cp, args)
            env = dict(os.environ, GO_POF_TEST_ADDRESS=f"{s2.HOST}:{port}",
                       GO_POF_TEST_PROTOCOL=args.protocol, GO_POF_TEST_PEER="1", GO_POF_TEST_CE=args.ce,
                       GO_POF_TEST_CORE_SHA256=core_sha, GO_POF_TEST_DOUBLE_MAX=double_max,
                       GO_POF_TEST_DOUBLE_MIN=double_min, GO_POF_TEST_JSON_NUMERIC="1" if numeric_aliases else "0")
            # Test-only qualification of the actual v1 implementation, independent
            # of version labels and the UUID seen by the client. Always run the
            # default refusal tests as well, even on a qualified build.
            env.pop("GO_POF_VERIFIED_EXPIRY", None)
            if args.protocol == "1":
                member, digest = proxy.request("expiry-peer", "EXPIRY-PEER").split()
                print(f"expiry proxy {member} NamedCacheProxyProtocol SHA256 {digest}", file=sys.stderr)
                if digest in {
                    "fcae94be5a7e2ac14b00432b4df4ba3af0ef54c97e4975adead4f91648948b29",  # published 68
                    "950fbb199e28988059bf3fa1fdf4e88bb5d47fd09b3b5f84cbbc19e91de869a0",  # published 78, 82
                }:
                    env["GO_POF_VERIFIED_EXPIRY"] = member
            env["GO_POF_KNOWN_255"] = "1" if converter in AFFECTED_BINARY_PUT_ALL else "0"
            env["GO_CONTINUOUS"] = "1" if continuous else "0"
            if sorted_results:
                env["GO_POF_TEST_SORTED"] = "1"
            required = {"TestLiveLookup", "TestLiveListenerKeyOwnership", "TestLiveQueryMembership", "TestLiveScopedMetadata", "TestLiveDefaultExpiry", "TestLiveByteMembership", "TestLiveViewReplacement", "TestLiveStreamIsolation", "TestLiveEmptyProcessorMaps", "TestLiveBinaryProcessors", "TestLiveBinaryPutAll", "TestLiveBundledReads", "TestLivePOF", "TestLiveRawValues", "TestJavaSnapshotBarrier", "TestJavaKeyExchange",
                        "TestJavaAccountExample", "TestLivePOFEvolution", "TestLivePortableHierarchy", "TestLivePOFExpiry", "TestLiveCacheExpiry",
                        "TestLiveNullableRows", "TestLiveJSONNumbers", "TestLiveStructuredNumbers", "TestLiveScopedMutations", "TestLiveViewBulk", "TestLiveNullableRepair", "TestLiveViewQueries", "TestLiveLocalPredicates", "TestLiveWritableViews", "TestLiveSessionRouting", "TestLiveControls", "TestLiveQueryControls", "TestLivePathControls",
                        "TestLiveKeyIdentity", "TestLiveListenerKeyIdentity", "TestLiveReducerKeys", "TestLiveReducerSelection", "TestLiveLike", "TestLivePrimitiveTypes", "TestLiveTaggedContainers",
                        "TestLiveProcessorResults", "TestLiveCQC", "TestLiveViewOutcomes", "TestLiveLocalSelections", "TestLiveViewPredicates", "TestLiveRepairKeys", "TestLiveAssociatedQueries", "TestLiveAggregateInputs", "TestLiveEventMetadata", "TestLiveEventScope",
                        "TestLivePageFlow", "TestLiveExtractedViews", "TestLiveQueryParity", "TestLiveContinuousAggregation", "TestLiveOrderedIndexes", "TestLiveAggregators", "TestLiveNumericAggregators", "TestLiveJSONNumericBoundaries", "TestLiveDecimalAggregators", "TestLiveQueryOptions",
                        "TestLiveProcessors", "TestLiveOrderedQuery", "TestLiveConditionalOperands", "TestLiveProcessorBranches", "TestLiveArgumentOwnership", "TestLiveNestedProperties", "TestLiveNearRefresh", "TestLiveNearPOF", "TestLiveValueTypes", "TestLiveVersionedValues", "TestLiveEncodedWrites",
                        "TestLiveExtendControls", "TestLiveNearPresent", "TestLiveNullableView", "TestLiveNearReaders", "TestLiveNearFill", "TestLiveNearOwnership", "TestLiveNearInvalidate"}
            required.update({"TestLiveFinalAggregates", "TestLiveProposedWrites", "TestLiveAggregateShapes", "TestLiveProposalExpiry", "TestLiveReadOnlyView", "TestLiveGuardedExpiry"})
            required.update({"TestLiveFinalEventMasks", "TestLiveBeanPaths", "TestLiveListenerInputs", "TestLiveListenerUnion"})
            if limit_pages:
                env["GO_POF_TEST_LIMIT"] = "1"
                required.add("TestLiveQueryPager")
            required.add("TestLivePageFrames")
            required.add("TestLiveRecorderValidation")
            required.update({"TestLiveLogicalIdentities", "TestLiveComparatorDirection"})
            required.update({"TestLiveLocalGetAll", "TestLiveRequiredExtractors", "TestLiveOrderInputs", "TestLiveJSONControls"})
            if not args.ce.startswith("14.1.2-"):
                required.add("TestLiveVectors")
            required.update({"TestLiveNearSnapshot", "TestLivePropertyIndexes", "TestLiveEmptySelection", "TestLiveNestedValidation", "TestLiveMembershipOperands", "TestLiveMutationScope", "TestLiveBundledWrites", "TestLiveJSONAggregates", "TestLiveAggregateIdentity"})
            required.update({"TestLiveLocalEntryFilters", "TestLiveKeyPriming", "TestLiveNearWriteFreshness", "TestLiveOperationOperands"})
            pattern = "^(" + "|".join(sorted(required)) + ")$" if args.driver else (
                "^Test(Live|JavaKeyExchange|JavaSnapshotBarrier|JavaAccountExample)"
            )
            passed = set()
            verified_hierarchy = False
            cmd = [test, "-test.v", "-test.timeout=4m", "-test.run=" + pattern]
            with subprocess.Popen(cmd, env=env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
                try:
                    for line in process.stdout:
                        print(line, end="", file=sys.stderr, flush=True)
                        if line.startswith("--- PASS: "):
                            passed.add(line.split()[2])
                        if line.startswith("HIERARCHY "):
                            subprocess.run(hierarchy + line.split()[1:], check=True)
                            verified_hierarchy = True
                            print("Java verified three stored hierarchy edits", file=sys.stderr)
                        if line.startswith("PEER "):
                            command = line.split()[1]
                            kind = {"route": "PLAN" if line.rstrip().endswith(" plan") else "ROUTE",
                                    "exchange": "KEY", "snapshot": "SNAPSHOT", "recovery": "RECOVERY",
                                    "expiry": "EXPIRY", "observe": "VALUE", "lifetime": "LIFETIME",
                                    "account": "ACCOUNT", "arrays": "ARRAYS", "scores": "SCORES", "bean": "BEAN"}[command]
                            reply = storage.request(line[5:].strip(), kind)
                            print(reply, file=process.stdin, flush=True)
                    if process.wait(timeout=10):
                        raise RuntimeError("Go interoperability tests failed")
                    if not verified_hierarchy:
                        raise RuntimeError("Missing hierarchy edits")
                    if required - passed:
                        raise RuntimeError(f"Missing successful tests: {sorted(required - passed)}")
                    print(json.dumps(dict(passed=sorted(passed), protocol="v" + args.protocol)), flush=True)
                finally:
                    if process.poll() is None:
                        process.kill()


if __name__ == "__main__":
    main()
