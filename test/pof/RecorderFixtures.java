/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.pof.ConfigurablePofContext;
import com.tangosol.net.partition.PartitionSet;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.SimpleQueryRecord;
import com.tangosol.util.SimpleQueryRecord.PartialResult;
import com.tangosol.util.SimpleQueryRecord.PartialResult.IndexLookupRecord;
import com.tangosol.util.SimpleQueryRecord.PartialResult.Step;
import com.tangosol.util.aggregator.QueryRecorder;

import java.util.HexFormat;
import java.util.List;

import static com.tangosol.util.aggregator.QueryRecorder.RecordType.EXPLAIN;
import static com.tangosol.util.aggregator.QueryRecorder.RecordType.TRACE;

/** Fill deterministic partials, then let Coherence merge, serialize and read the actual records. */
public final class RecorderFixtures {
    static final ConfigurablePofContext POF = new ConfigurablePofContext("coherence-pof-config.xml");

    static class Index extends IndexLookupRecord {
        Index(boolean present) {
            super("balance", present ? "Simple: Footprint=128B, Size=3" : null,
                    present, 128, 3, present ? "Simple: " : null);
        }
    }

    static class Probe extends Step {
        Probe(String filter, int before, int after, boolean explain, Boolean indexed, Step... children) {
            m_sFilter = filter;
            m_nEfficiency = explain ? 101 : -1;
            m_nSizeIn = before;
            m_nSizeOut = after;
            m_cMillis = explain ? -1 : 1L << 34;
            if (indexed != null) m_setIndexLookupRecords.add(new Index(indexed));
            m_listSubSteps.addAll(List.of(children));
        }
    }

    static class Part extends PartialResult {
        Part(PartitionSet partitions, Step... steps) {
            super(partitions);
            m_listSteps.addAll(List.of(steps));
        }
    }

    static void emit(String name, Object value) {
        var bin = ExternalizableHelper.toBinary(value, POF);
        Object copy = ExternalizableHelper.fromBinary(bin, POF);
        if (value.getClass() != copy.getClass() || !bin.equals(ExternalizableHelper.toBinary(copy, POF))) {
            throw new AssertionError(name);
        }
        System.out.println(name + " " + HexFormat.of().formatHex(bin.toByteArray()));
    }

    public static void main(String[] args) {
        emit("explain", new QueryRecorder<>(EXPLAIN));
        emit("trace", new QueryRecorder<>(TRACE));
        var all = new PartitionSet(257);
        all.fill();
        var few = new PartitionSet(257);
        for (int i : new int[]{0, 63, 128, 256}) few.add(i);
        var rest = new PartitionSet(257);
        rest.fill();
        rest.remove(few);
        emit("empty", new SimpleQueryRecord(TRACE, List.of()));
        emit("explainAll", new SimpleQueryRecord(EXPLAIN, List.of(
                new Part(all, new Probe("GreaterFilter", 10, 4, true, true)))));
        emit("traceMixed", new SimpleQueryRecord(TRACE, List.of(
                new Part(few, new Probe("GreaterFilter", 3, 3, false, false),
                        new Probe("Scan", 3, 1, false, null)),
                new Part(rest, new Probe("GreaterFilter", 7, 2, false, true)))));
        emit("nested", new SimpleQueryRecord(TRACE, List.of(
                new Part(all, new Probe("AndFilter", 10, 0, false, null,
                        new Probe("GreaterFilter", 10, 4, false, true),
                        new Probe("EqualsFilter", 4, 0, false, false))))));
        emit("none", new SimpleQueryRecord(EXPLAIN, List.of(
                new Part(new PartitionSet(257), new Probe("Empty", 0, 0, true, null)))));
    }
}
