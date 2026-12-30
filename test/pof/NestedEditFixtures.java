/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.pof.PofReader;
import com.tangosol.io.pof.PofWriter;
import com.tangosol.io.pof.PortableObject;
import com.tangosol.io.pof.PortableObjectSerializer;
import com.tangosol.io.pof.SimplePofContext;
import com.tangosol.util.Binary;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.LongArray;
import com.tangosol.util.SparseArray;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

/** Independent before and after images for local edits without a Go schema. */
public class NestedEditFixtures {
    public static class Row implements PortableObject {
        long[] amounts;
        LongArray<String> notes;
        String currency;

        public Row() {}

        Row(boolean edited) {
            amounts = new long[]{-1L, edited ? 9007199254740993L : 42L};
            notes = new SparseArray<>();
            notes.set(edited ? 7 : 2, edited ? "updated" : "original");
            notes.set(17, "last");
            currency = "EUR";
        }

        public void readExternal(PofReader in) throws IOException {
            amounts = in.readLongArray(1);
            notes = in.readLongArray(2, new SparseArray<>());
            currency = in.readString(9);
        }

        public void writeExternal(PofWriter out) throws IOException {
            out.writeLongArray(1, amounts);
            out.writeLongArray(2, notes, String.class);
            out.writeString(9, currency);
        }
    }

    public static void main(String[] args) {
        var ctx = new SimplePofContext();
        ctx.registerUserType(10021, Row.class, new PortableObjectSerializer(10021));
        for (boolean edited : new boolean[]{false, true}) {
            var row = new Row(edited);
            var data = List.of("prefix", new Object[]{edited ? "label" : null, row}, "suffix");
            Binary frame = ExternalizableHelper.toBinary(data, ctx);
            List<?> copy = ExternalizableHelper.fromBinary(frame, ctx);
            var items = (Object[]) copy.get(1);
            var result = (Row) items[1];
            if (!Arrays.equals(result.amounts, row.amounts) || !result.notes.equals(row.notes)
                    || !"EUR".equals(result.currency)
                    || !frame.equals(ExternalizableHelper.toBinary(copy, ctx))) {
                throw new AssertionError("nested edit readback");
            }
            System.out.println((edited ? "after " : "before ") + HexFormat.of().formatHex(frame.toByteArray()));
        }
    }
}
