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
import com.tangosol.util.extractor.IdentityExtractor;

import java.math.BigDecimal;
import java.util.HexFormat;
import java.util.Set;

@SuppressWarnings({"unchecked", "rawtypes"})
public class DecimalFixtures {
    private static final ConfigurablePofContext POF = new ConfigurablePofContext("coherence-pof-config.xml");

    private static void emit(String name, Object value) {
        var bytes = ExternalizableHelper.toBinary(value, POF);
        var decoded = ExternalizableHelper.fromBinary(bytes, POF);
        if (!ExternalizableHelper.toBinary(decoded, POF).equals(bytes)) throw new AssertionError(name);
        System.out.println(name + " " + HexFormat.of().formatHex(bytes.toByteArray()));
    }

    public static void main(String... args) {
        var id = IdentityExtractor.INSTANCE;
        emit("min", new BigDecimalMin(id));
        emit("max", new BigDecimalMax(id));
        emit("sum", new BigDecimalSum(id));
        emit("average", new BigDecimalAverage(id));

        var decimal = new BigDecimal("9007199254740993.00");
        var values = Set.of(new SimpleMapEntry<>("a", decimal),
                new SimpleMapEntry<>("b", new BigDecimal("0.01")));
        var third = Set.of(new SimpleMapEntry<>("a", BigDecimal.ONE),
                new SimpleMapEntry<>("b", BigDecimal.ZERO), new SimpleMapEntry<>("c", BigDecimal.ZERO));
        emit("large", new BigDecimalMax(id).aggregate(values));
        emit("total", new BigDecimalSum(id).aggregate(values));
        emit("third", new BigDecimalAverage(id).aggregate(third));
    }
}
