/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.oracle.coherence.io.json.JsonObject;
import com.oracle.coherence.io.json.JsonSerializer;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.io.pof.PortableObject;
import com.tangosol.io.pof.PofReader;
import com.tangosol.io.pof.PofWriter;
import com.tangosol.net.ConfigurableCacheFactory;
import com.tangosol.net.NamedCache;
import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Objects;

/** Independent newer writer and reader for the opt-in JSON value contract. */
public final class JsonEvolutionFixtures {
    public static class Record implements PortableObject, Serializable {
        public String name;
        public Record child;
        public JsonObject future;
        public String _unknown;
        public Record() {}
        public void readExternal(PofReader in) throws IOException {
            name = in.readString(0);
            child = in.readObject(1);
            future = in.readObject(2);
            _unknown = in.readString(3);
        }
        public void writeExternal(PofWriter out) throws IOException {
            out.writeString(0, name);
            out.writeObject(1, child);
            out.writeObject(2, future);
            out.writeString(3, _unknown);
        }
    }

    private static Record value(String name) {
        Record value = new Record();
        value.name = name;
        value._unknown = "underscore survives";
        value.future = new JsonObject();
        value.future.setVersion(7);
        value.future.put("wide", 9007199254740993L);
        value.future.put("huge", new BigInteger("123456789012345678901234567890"));
        value.future.put("decimal", new BigDecimal("123456789.12345678901234567890"));
        value.future.put("nullable", null);
        value.future.put("string", "é");
        value.future.put("character", Character.valueOf('a'));
        JsonObject nested = new JsonObject();
        nested.put("null", null);
        nested.put("empty", "");
        value.future.put("nested", Arrays.<Object>asList(nested, 9007199254740993L, false, null));
        return value;
    }

    private static void check(Record actual, String name, boolean projected) {
        Record expected = value(name);
        if (projected) {
            // Default Java JSON omits null object members before the client sees them.
            // Compare the emitted JSON view, never pretend the client recovered omitted data.
            JsonSerializer json = new JsonSerializer();
            expected = ExternalizableHelper.fromBinary(ExternalizableHelper.toBinary(expected, json), json);
        }
        if (!Objects.equals(actual.name, name) || !Objects.equals(actual._unknown, expected._unknown)
                || !actual.future.equals(expected.future) || actual.future.getVersion() != 7
                || !(actual.future.get("wide") instanceof Long)
                || !(actual.future.get("huge") instanceof BigInteger)
                || !(actual.future.get("decimal") instanceof BigDecimal)
                || !(actual.future.get("character") instanceof Character)
                || !(actual.future.get("string") instanceof String)
                || actual.future.containsKey("nullable") == projected || actual.future.containsKey("missing")) {
            throw new AssertionError("JSON evolution newer-reader mismatch: " + actual.future);
        }
    }

    public static String exchange(ConfigurableCacheFactory factory, String[] args) {
        if (args.length != 4 || !args[1].matches("(pof|java)-json-evolution-[a-f0-9]+")) {
            throw new IllegalArgumentException("Invalid JSON evolution fixture request");
        }
        NamedCache<String, Record> cache = factory.ensureCache(args[1], JsonEvolutionFixtures.class.getClassLoader());
        if ("seed".equals(args[2])) {
            Record root = value("before");
            root.child = value("child-before");
            cache.put(args[3], root);
        }
        Record root = cache.get(args[3]);
        boolean edited = "check".equals(args[2]);
        check(root, edited ? "after" : "before", edited);
        check(root.child, edited ? "child-after" : "child-before", edited);
        return "INTEROP JSON-EVOLUTION " + args[2] + " " + args[3] + " exact";
    }
}
