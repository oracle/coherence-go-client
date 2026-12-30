/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.tangosol.util.SimpleMapEntry;
import com.tangosol.util.aggregator.DoubleMax;
import com.tangosol.util.extractor.IdentityExtractor;

import java.security.MessageDigest;
import java.util.HexFormat;

/** Check partial-result combination separately from the split-member queries. */
@SuppressWarnings({"rawtypes", "unchecked"})
public final class DoubleMaxChecks {
    private static final String HISTORICAL = "9f661802f44e00a690eeca49901399f2244e3ee7e21a38834408d423935a1d50";

    public static void main(String... args) throws Exception {
        String digest;
        try (var in = DoubleMax.class.getResourceAsStream("DoubleMax.class")) {
            digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(in.readAllBytes()));
        }
        if (!digest.equals(args[0])) throw new AssertionError("Unexpected DoubleMax class " + digest);
        boolean historical = digest.equals(HISTORICAL);
        for (double[] pair : new double[][] {
                {-7, -2.5}, {-0.0, -0.0}, {-0.0, +0.0}, {+0.0, -0.0},
                {Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY},
                {Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY},
                {Double.NaN, 1}, {1, Double.NaN}}) {
            var aggregator = new DoubleMax(IdentityExtractor.INSTANCE);
            var root = aggregator.supply();
            for (double value : pair) {
                var partial = aggregator.supply();
                partial.accumulate(new SimpleMapEntry<>("key", value));
                root.combine(partial.getPartialResult());
            }
            double expected = Math.max(pair[0], pair[1]);
            if (historical) expected = Math.max(Double.MIN_VALUE, expected);
            if (!Double.valueOf(expected).equals(root.finalizeResult())) {
                throw new AssertionError("DoubleMax partials " + pair[0] + " and " + pair[1]);
            }
        }
        System.out.println("Verified DoubleMax partials " + digest);
    }
}
