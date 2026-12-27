/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.oracle.coherence.grpc.BinaryHelper;
import com.tangosol.io.Serializer;
import com.tangosol.net.NamedCache;
import com.tangosol.net.PartitionedService;
import com.tangosol.net.cache.KeyAssociation;
import com.tangosol.net.partition.KeyPartitioningStrategy.PartitionAwareKey;
import com.tangosol.util.Binary;
import com.tangosol.util.ExternalizableHelper;
import grpc.client.interop.conversion.Account;
import grpc.client.interop.conversion.LiveMemberFixture;
import grpc.client.interop.recovery.RecoveryCommands;

import java.util.HexFormat;
import java.util.Objects;

/** S2 test peer using the same four keys as the Python client's TypedMember. */
public final class KeyPeer {
    public static void main(String[] args) throws Exception {
        var barrier = new SnapshotBarrier();
        LiveMemberFixture.run((factory, line) -> {
            String[] fields = line.split(" ");
            if ("snapshot".equals(fields[0])) {
                return barrier.command(factory, fields);
            }
            if ("recovery".equals(fields[0])) {
                return "INTEROP RECOVERY " + new RecoveryCommands(factory).execute(line);
            }
            if (fields.length != 5 || !fields[0].equals("exchange") || !fields[1].startsWith("pof-")) {
                throw new IllegalArgumentException(line);
            }
            NamedCache<Object, Account> cache = factory.ensureCache(fields[1], KeyPeer.class.getClassLoader());
            Object key = switch (fields[2]) {
                case "integer" -> Integer.valueOf(1);
                case "long" -> Long.valueOf(1);
                case "boolean" -> Boolean.TRUE;
                case "composite" -> PortableFixtures.key();
                default -> throw new IllegalArgumentException(fields[2]);
            };
            var service = (PartitionedService) cache.getCacheService();
            Binary frame = ExternalizableHelper.toBinary(key, service.getSerializer());
            int partition = service.getKeyPartitioningStrategy().getKeyPartition(key);
            Binary internal = (Binary) cache.getCacheService().getBackingMapManager().getContext()
                    .getKeyToInternalConverter().convert(key);
            boolean decorated = ExternalizableHelper.isIntDecorated(internal);
            if (partition != frame.calculateNaturalPartition(service.getPartitionCount())
                    || !frame.equals(decorated ? ExternalizableHelper.removeIntDecoration(internal) : internal)) {
                throw new AssertionError("Unexpected key routing for " + key);
            }
            Account expected = fields[3].equals("-") ? null : account(fields[3]);
            Account previous = switch (fields[4]) {
                case "get" -> cache.get(key);
                case "remove" -> cache.remove(key);
                default -> cache.put(key, account(fields[4]));
            };
            if (!Objects.equals(expected, previous)) {
                throw new AssertionError(line + " returned " + previous + " instead of " + expected);
            }
            String result = "INTEROP KEY " + HexFormat.of().formatHex(frame.toByteArray()) + " "
                    + partition + "/" + service.getPartitionCount() + " decorated=" + decorated;
            if (fields[2].equals("composite") && fields[4].equals("42")) {
                // Compare the same logical key with the two client-side routing
                // forms Java can request when association checks aren't deferred.
                Serializer serializer = service.getSerializer();
                int associated = ExternalizableHelper.toBinary("west", serializer).calculateNaturalPartition(0);
                result += " " + route(frame, (KeyAssociation<String>) () -> "west", serializer, associated)
                        + " " + route(frame, (PartitionAwareKey) () -> 42, serializer, 42);
            }
            return result;
        });
    }

    private static String route(Binary frame, Object key, Serializer serializer, int expected) {
        var routed = new Binary(BinaryHelper.toKeyByteString(frame, key, serializer).toByteArray());
        if (!ExternalizableHelper.isIntDecorated(routed)
                || ExternalizableHelper.extractIntDecoration(routed) != expected
                || !frame.equals(ExternalizableHelper.removeIntDecoration(routed))) {
            throw new AssertionError("Unexpected partition decoration");
        }
        return HexFormat.of().formatHex(routed.toByteArray());
    }

    private static Account account(String value) {
        return new Account("Ada", Long.parseLong(value), "EUR");
    }
}
