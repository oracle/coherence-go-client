/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.pof.*;
import com.tangosol.util.Binary;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.SparseArray;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/** Property 3 is unknown to the older reader. Only the label may change. */
@SuppressWarnings({"rawtypes", "unchecked"})
public class OpaqueFixtures {
    public static class Item implements PortableObject {
        String value;

        public Item() {}
        Item(String value) { this.value = value; }

        public void writeExternal(PofWriter out) throws IOException { out.writeString(0, value); }
        public void readExternal(PofReader in) throws IOException { value = in.readString(0); }
    }

    public static class Holder implements PortableObject {
        String label;
        String kind;
        Object tail;

        public Holder() {}
        Holder(String label, String kind) {
            this.label = label;
            this.kind = kind;
        }

        public void writeExternal(PofWriter out) throws IOException {
            out.writeString(0, label);
            var rows = List.of(new Item("A"), new Item("B"));
            var amounts = List.of(new BigDecimal("1.25"), new BigDecimal("-3.50"));
            var quad = new RawQuad(new Binary(HexFormat.of().parseHex("3fff0000000000000000000000000000")));
            switch (kind) {
                case "uniform-record" -> out.writeCollection(3, rows, Item.class);
                case "tagged-record" -> out.writeCollection(3, rows);
                case "uniform-decimal" -> out.writeCollection(3, amounts, BigDecimal.class);
                case "tagged-decimal" -> out.writeCollection(3, amounts);
                case "uniform-long" -> out.writeCollection(3, List.of(1L, 2L), Long.class);
                case "quad" -> out.writeRawQuad(3, quad);
                case "array" -> out.writeObjectArray(3, rows.toArray(Item[]::new), Item.class);
                case "amounts" -> out.writeObjectArray(3, amounts.toArray(BigDecimal[]::new), BigDecimal.class);
                case "sparse" -> {
                    var array = new SparseArray<Item>();
                    array.set(4, rows.get(0));
                    array.set(10, rows.get(1));
                    out.writeLongArray(3, array, Item.class);
                }
                case "mapping" -> out.writeMap(3, Map.of(rows.get(1), amounts.get(0)), Item.class, BigDecimal.class);
                default -> throw new AssertionError(kind);
            }
        }

        public void readExternal(PofReader in) throws IOException {
            label = in.readString(0);
            tail = in.readObject(3);
        }
    }

    public static void main(String... args) {
        var ctx = new SimplePofContext();
        ctx.registerUserType(10012, Item.class, new PortableObjectSerializer(10012));
        ctx.registerUserType(10013, Holder.class, new PortableObjectSerializer(10013));
        var cases = List.of("uniform-long", "tagged-record", "tagged-decimal", "uniform-record",
                "uniform-decimal", "quad", "array", "amounts", "sparse", "mapping");
        if (args.length != 0 && args.length != cases.size()) throw new IllegalArgumentException("edit count");
        for (int i = 0; i < cases.size(); i++) {
            var kind = cases.get(i);
            var before = ExternalizableHelper.toBinary(new Holder(kind, kind), ctx);
            var after = ExternalizableHelper.toBinary(new Holder("edited", kind), ctx);
            if (args.length != 0 && !Arrays.equals(after.toByteArray(), HexFormat.of().parseHex(args[i]))) {
                throw new AssertionError(kind + " changed future data");
            }
            Holder original = ExternalizableHelper.fromBinary(before, ctx);
            Holder edited = ExternalizableHelper.fromBinary(after, ctx);
            if (!kind.equals(original.label) || !"edited".equals(edited.label)
                    || original.tail == null || edited.tail == null) {
                throw new AssertionError(kind);
            }
            System.out.println(kind + " " + HexFormat.of().formatHex(before.toByteArray()));
        }
    }
}
