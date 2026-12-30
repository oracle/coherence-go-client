/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.pof.ConfigurablePofContext;
import com.tangosol.net.partition.PartitionSet;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.ValueExtractor;
import com.tangosol.util.aggregator.Count;
import com.tangosol.util.aggregator.GroupAggregator;
import com.tangosol.util.aggregator.TopNAggregator;
import com.tangosol.util.comparator.EntryComparator;
import com.tangosol.util.comparator.InverseComparator;
import com.tangosol.util.extractor.ComparisonValueExtractor;
import com.tangosol.util.extractor.IdentityExtractor;
import com.tangosol.util.extractor.MultiExtractor;
import com.tangosol.util.extractor.UniversalExtractor;
import com.tangosol.util.filter.AlwaysFilter;
import com.tangosol.util.filter.PartitionedFilter;
import java.util.HexFormat;

@SuppressWarnings({"rawtypes", "unchecked"})
public class QueryOptionFixtures {
    private static final ConfigurablePofContext POF = new ConfigurablePofContext("coherence-pof-config.xml");

    private static void emit(String name, Object control) {
        var data = ExternalizableHelper.toBinary(control, POF);
        var read = ExternalizableHelper.fromBinary(data, POF);
        if (!ExternalizableHelper.toBinary(read, POF).equals(data)) throw new AssertionError(name);
        System.out.println(name + " " + HexFormat.of().formatHex(data.toByteArray()));
    }

    public static void main(String... args) {
        var reverse = new InverseComparator();
        var left = new UniversalExtractor("owner");
        var right = new UniversalExtractor("currency");
        emit("natural", new ComparisonValueExtractor(left, right));
        emit("reverse", new ComparisonValueExtractor(left, right, reverse));
        emit("keys", new EntryComparator(reverse, EntryComparator.CMP_KEY));
        emit("values", new EntryComparator(reverse, EntryComparator.CMP_VALUE));
        emit("entries", new EntryComparator(reverse, EntryComparator.CMP_ENTRY));
        emit("top", new TopNAggregator(IdentityExtractor.INSTANCE, reverse, 3));
        emit("group", GroupAggregator.createInstance(
                new MultiExtractor(new ValueExtractor[]{left, right}), new Count()));
        for (int n : new int[]{0, 3, 8, 257}) {
            var parts = new PartitionSet(257);
            for (int i = 0; i < n; i++) parts.add(i * 63 % 257);
            emit("partitions" + n, new PartitionedFilter(AlwaysFilter.INSTANCE, parts));
        }
    }
}
