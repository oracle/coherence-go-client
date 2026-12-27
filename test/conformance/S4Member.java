/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.tangosol.net.NamedCache;
import grpc.client.interop.conversion.Account;
import grpc.client.interop.conversion.LiveMemberFixture;
import grpc.client.interop.recovery.InteropBarriers;
import grpc.client.interop.recovery.InteropReferenceCache;

import java.util.TreeMap;

/** Local storage-side writer and reader for independent Go qualification. */
public final class S4Member {
    public static void main(String[] args) throws Exception {
        LiveMemberFixture.run((factory, command) -> {
            String[] parts = command.split(" ");
            if (parts.length < 3 || !parts[0].equals("peer")
                    || !parts[1].matches("(pof|java)-s4-[a-f0-9]+-(scores|evolution)")) {
                throw new IllegalArgumentException(command);
            }
            String name = parts[1];
            var loader = S4Member.class.getClassLoader();
            if (name.endsWith("-evolution")) {
                NamedCache<String, Account> accounts = factory.ensureCache(name, loader);
                Account value = switch (parts[2]) {
                    case "seed" -> accounts.put("a", new Account("Ada", 42L, "EUR"));
                    case "read" -> accounts.get("a");
                    case "remove" -> accounts.remove("a");
                    default -> throw new IllegalArgumentException(command);
                };
                return "INTEROP PEER " + (value == null ? "null" :
                        value.getOwner() + " " + value.getBalance() + " " + value.getCurrency());
            }
            NamedCache<String, Integer> scores = factory.ensureCache(name, loader);
            var reference = new InteropReferenceCache(scores, new InteropBarriers());
            Object answer = switch (parts[2]) {
                case "put" -> reference.put("k", Integer.parseInt(parts[3]));
                case "remove" -> reference.remove("k");
                case "read" -> scores.get("k");
                case "query" -> new TreeMap<>(reference.queryGreaterThan(10));
                default -> throw new IllegalArgumentException(command);
            };
            return "INTEROP PEER " + answer;
        });
    }
}
