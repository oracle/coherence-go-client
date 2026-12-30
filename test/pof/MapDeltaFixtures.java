/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.tangosol.io.BinaryDeltaCompressor;
import com.tangosol.io.pof.ConfigurablePofContext;
import com.tangosol.util.Binary;
import com.tangosol.util.ExternalizableHelper;

import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

public final class MapDeltaFixtures {
    private static final ConfigurablePofContext POF = new ConfigurablePofContext("coherence-pof-config.xml");
    private static final BinaryDeltaCompressor DELTA = new BinaryDeltaCompressor();
    private static final HexFormat HEX = HexFormat.of();

    private static void verify(Binary base, String delta, Binary target) {
        var result = DELTA.applyDelta(base, new Binary(HEX.parseHex(delta))).toBinary();
        if (!result.equals(target)) throw new AssertionError("changed map bytes");
        Map<?, ?> decoded = ExternalizableHelper.fromBinary(result, POF);
        if (!decoded.containsKey("extra") || decoded.get("extra") != null) throw new AssertionError("mapped null");
    }

    public static void main(String... args) {
        var values = new LinkedHashMap<String, Object>();
        values.put("first", "unrelated".repeat(20));
        values.put("second", 42L);
        var before = ExternalizableHelper.toBinary(values, POF);
        values.put("extra", null);
        var added = ExternalizableHelper.toBinary(values, POF);
        values.put("second", 43L);
        var changed = ExternalizableHelper.toBinary(values, POF);
        values.remove("second");
        var removed = ExternalizableHelper.toBinary(values, POF);
        if (args.length == 0) {
            for (var frame : new Binary[] {before, added, changed, removed,
                    DELTA.extractDelta(before, added).toBinary(), DELTA.extractDelta(added, changed).toBinary(),
                    DELTA.extractDelta(changed, removed).toBinary()}) {
                System.out.println(HEX.formatHex(frame.toByteArray()));
            }
        } else {
            verify(before, args[0], added);
            verify(added, args[1], changed);
            verify(changed, args[2], removed);
        }
    }
}
