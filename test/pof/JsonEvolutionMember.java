/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.oracle.coherence.io.json.JsonSerializer;
import com.tangosol.util.ExternalizableHelper;
import grpc.client.interop.conversion.LiveMemberFixture;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Scoped registration and independent newer-model witness for JSON evolution. */
public final class JsonEvolutionMember {
    public static void main(String[] args) throws Exception {
        String allowed = System.getProperty("coherence.serialization.allowed", "");
        System.setProperty("coherence.serialization.allowed", allowed
                + ";grpc.client.interop.JsonEvolutionFixtures$Record");
        LiveMemberFixture.run((factory, line) -> {
            if (line.equals("json-evolution-origins")) {
                return "INTEROP JSON-EVOLUTION-ORIGINS " + origin(ExternalizableHelper.class)
                        + " " + origin(JsonSerializer.class) + " " + origin(JsonEvolutionFixtures.Record.class);
            }
            return JsonEvolutionFixtures.exchange(factory, line.split(" "));
        });
    }

    private static String origin(Class<?> type) {
        try (var in = type.getResourceAsStream("/" + type.getName().replace('.', '/') + ".class")) {
            if (in == null) {
                throw new IllegalStateException("Missing class resource " + type.getName());
            }
            String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(in.readAllBytes()));
            return type.getName() + "|" + type.getProtectionDomain().getCodeSource().getLocation().toExternalForm()
                    + "|" + digest;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
