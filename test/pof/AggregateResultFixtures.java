/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.oracle.coherence.io.json.JsonSerializer;
import com.tangosol.io.pof.ConfigurablePofContext;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.InvocableMap;
import com.tangosol.util.SimpleMapEntry;
import com.tangosol.util.aggregator.*;
import com.tangosol.util.extractor.IdentityExtractor;
import com.tangosol.util.extractor.KeyExtractor;
import java.math.BigInteger;
import java.util.*;

@SuppressWarnings({"rawtypes", "unchecked"})
public final class AggregateResultFixtures {
    private static final JsonSerializer JSON = new JsonSerializer();
    private static final ConfigurablePofContext POF = new ConfigurablePofContext("coherence-pof-config.xml");

    private static void show(String label, Object result) {
        var hex = HexFormat.of();
        System.out.println(label + "\t" + hex.formatHex(ExternalizableHelper.toBinary(result, JSON).toByteArray())
                + "\t" + hex.formatHex(ExternalizableHelper.toBinary(result, POF).toByteArray()));
    }

    public static void main(String... args) {
        var id = IdentityExtractor.INSTANCE;
        var sum = new BigDecimalSum(id);
        var group = GroupAggregator.createInstance(id, sum, null);
        var rows = new LinkedHashSet();
        rows.add(new SimpleMapEntry("a", 2));
        rows.add(new SimpleMapEntry("b", 3));
        show("sum", sum.aggregate(rows));
        show("groups", group.aggregate(rows));
        show("composite", new CompositeAggregator(new InvocableMap.EntryAggregator[]{new Count(), sum}).aggregate(rows));
        show("large", new ArrayList<>(List.of(9007199254740992L, 9007199254740993L)));
        var nil = new LinkedHashSet();
        nil.add(new SimpleMapEntry("c", null));
        show("null-sum", GroupAggregator.createInstance(new KeyExtractor(id), new BigDecimalSum(id), null).aggregate(nil));
        show("null-key", GroupAggregator.createInstance(id, new Count(), null).aggregate(nil));
        show("bigint", new ArrayList<>(List.of(new BigInteger("9007199254740993"), new BigInteger("2"))));
    }
}
