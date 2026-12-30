/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.pof.ConfigurablePofContext;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.SimpleMapEntry;
import com.tangosol.util.aggregator.*;
import com.tangosol.util.comparator.InverseComparator;
import com.tangosol.util.extractor.IdentityExtractor;

import java.util.HexFormat;
import java.util.Set;

@SuppressWarnings({"unchecked", "rawtypes"})
public class NumericFixtures {
    private static final ConfigurablePofContext POF = new ConfigurablePofContext("coherence-pof-config.xml");

    private static void emit(String name, Object value) {
        var bytes = ExternalizableHelper.toBinary(value, POF);
        var decoded = ExternalizableHelper.fromBinary(bytes, POF);
        if (!ExternalizableHelper.toBinary(decoded, POF).equals(bytes)) throw new AssertionError(name);
        System.out.println(name + " " + HexFormat.of().formatHex(bytes.toByteArray()));
    }

    public static void main(String... args) {
        var id = IdentityExtractor.INSTANCE;
        emit("longSum", new LongSum(id));
        emit("longMin", new LongMin(id));
        emit("longMax", new LongMax(id));
        emit("doubleSum", new DoubleSum(id));
        emit("doubleAverage", new DoubleAverage(id));
        emit("doubleMin", new DoubleMin(id));
        emit("doubleMax", new DoubleMax(id));
        emit("comparableMin", new ComparableMin(id, new InverseComparator()));
        emit("comparableMax", new ComparableMax(id, new InverseComparator()));

        var large = Set.of(new SimpleMapEntry<>("a", (1L << 60) + 1), new SimpleMapEntry<>("b", 1L << 60));
        emit("sumResult", new LongSum(id).aggregate(large));
        emit("overflowResult", new LongSum(id).aggregate(Set.of(
                new SimpleMapEntry<>("a", Long.MAX_VALUE), new SimpleMapEntry<>("b", 1L))));
        emit("averageResult", new DoubleAverage(id).aggregate(Set.of(
                new SimpleMapEntry<>("a", -2.5), new SimpleMapEntry<>("b", 1.0))));
    }
}
