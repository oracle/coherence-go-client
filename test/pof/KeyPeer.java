/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.oracle.coherence.grpc.BinaryHelper;
import com.tangosol.io.Serializer;
import com.tangosol.net.CacheFactory;
import com.tangosol.net.ConfigurableCacheFactory;
import com.tangosol.net.NamedCache;
import com.tangosol.net.PartitionedService;
import com.tangosol.net.cache.ConfigurableCacheMap;
import com.tangosol.net.cache.KeyAssociation;
import com.tangosol.net.partition.KeyPartitioningStrategy.PartitionAwareKey;
import com.tangosol.net.partition.PartitionSet;
import com.tangosol.util.Binary;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.extractor.UniversalExtractor;
import com.tangosol.util.filter.AlwaysFilter;
import com.tangosol.util.filter.GreaterFilter;
import com.tangosol.util.filter.PartitionedFilter;
import grpc.client.interop.conversion.Account;
import grpc.client.interop.conversion.LiveMemberFixture;
import grpc.client.interop.recovery.RecoveryCommands;

import java.util.HexFormat;
import java.util.Objects;

/** S2 test peer using the same four keys as the Python client's TypedMember. */
public final class KeyPeer {
    // Same 10005 binding as ProcessorFixtures.Item. The version property
    // is updated by VersionedPut independently of the POF schema version.
    public static final class Item implements com.tangosol.io.pof.PortableObject,
            com.tangosol.util.Versionable<Integer> {
        private int score;
        private int version;

        public int getScore() { return score; }
        public void setScore(int value) { score = value; }
        public Integer getVersionIndicator() { return version; }
        public void incrementVersion() { version++; }

        public void readExternal(com.tangosol.io.pof.PofReader reader) throws java.io.IOException {
            score = reader.readInt(0);
            version = reader.readInt(1);
        }

        public void writeExternal(com.tangosol.io.pof.PofWriter writer) throws java.io.IOException {
            writer.writeInt(0, score);
            writer.writeInt(1, version);
        }
    }

    /** Local test model. Distinct values at each depth expose writes to a wrong parent. */
    public static final class Bean implements com.tangosol.io.pof.PortableObject {
        private int score;
        private Bean child;

        public Bean() {}
        Bean(int score, Bean child) { this.score = score; this.child = child; }
        public Bean getChild() { return child; }
        public int getScore() { return score; }
        public int isScore() { return score + 10; }
        public void setScore(int value) { score = value; }

        public void readExternal(com.tangosol.io.pof.PofReader reader) throws java.io.IOException {
            score = reader.readInt(0);
            child = reader.readObject(1);
        }

        public void writeExternal(com.tangosol.io.pof.PofWriter writer) throws java.io.IOException {
            writer.writeInt(0, score);
            writer.writeObject(1, child);
        }
    }

    public static void main(String[] args) throws Exception {
        var barrier = new SnapshotBarrier();
        LiveMemberFixture.run((factory, line) -> {
            String[] fields = line.split(" ");
            if ("expiry-peer".equals(line)) {
                // Identify the running proxy independently of the client's handshake.
                try {
                    var type = Class.forName("com.oracle.coherence.grpc.proxy.common.cache.NamedCacheProxyProtocol");
                    var uuid = CacheFactory.getCluster().getLocalMember().getUuid().toByteArray();
                    try (var bytes = type.getResourceAsStream("NamedCacheProxyProtocol.class")) {
                        var digest = java.security.MessageDigest.getInstance("SHA-256").digest(bytes.readAllBytes());
                        return "INTEROP EXPIRY-PEER " + HexFormat.of().formatHex(uuid) + " "
                                + HexFormat.of().formatHex(digest);
                    }
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
            if ("lifetime".equals(fields[0]) && fields.length == 3
                    && fields[1].matches("(pof|java)-ttl-[a-f0-9-]+")) {
                NamedCache<?, ?> cache = factory.ensureCache(fields[1], KeyPeer.class.getClassLoader());
                var ctx = cache.getCacheService().getBackingMapManager().getContext();
                var map = (ConfigurableCacheMap) ctx.getBackingMapContext(fields[1]).getBackingMap();
                var entry = map.getCacheEntry(ctx.getKeyToInternalConverter().convert(fields[2]));
                return "INTEROP LIFETIME " + (entry == null ? -2L : entry.getExpiryMillis());
            }
            if ("expiry".equals(fields[0]) && fields.length == 2
                    && fields[1].matches("(pof|java)-ttl-[a-f0-9-]+")) {
                NamedCache<?, ?> cache = factory.ensureCache(fields[1], KeyPeer.class.getClassLoader());
                Serializer serializer = cache.getCacheService().getSerializer();
                StringBuilder expected = new StringBuilder("INTEROP EXPIRY");
                for (Object value : new Object[]{null, 42, 43, account("42"), account("43")}) {
                    Binary frame = ExternalizableHelper.toBinary(value, serializer);
                    expected.append(' ').append(HexFormat.of().formatHex(frame.toByteArray()));
                }
                return expected.toString();
            }
            if ("route".equals(fields[0]) && fields.length == 4
                    && fields[1].matches("(pof|java)-assoc-[a-f0-9-]+")) {
                return route(factory.ensureCache(fields[1], KeyPeer.class.getClassLoader()), fields);
            }
            if ("bean".equals(fields[0]) && fields.length == 3
                    && fields[1].matches("(pof|java)-bean-[a-f0-9-]+")) {
                if (fields[1].startsWith("java-")) {
                    // The S2 Java serializer does not register the test-only portable bean.
                    NamedCache<String, java.util.Map.Entry<Integer, java.util.Map.Entry<Integer, Integer>>> cache =
                            factory.ensureCache(fields[1], KeyPeer.class.getClassLoader());
                    if ("seed".equals(fields[2])) {
                        cache.put("a", new java.util.AbstractMap.SimpleEntry<>(4, new java.util.AbstractMap.SimpleEntry<>(2, 3)));
                    }
                    var entry = cache.get("a");
                    return "INTEROP BEAN " + entry.getKey() + " " + entry.getValue().getKey() + " " + entry.getValue().getValue();
                }
                NamedCache<String, Bean> cache = factory.ensureCache(fields[1], KeyPeer.class.getClassLoader());
                if ("seed".equals(fields[2])) {
                    cache.put("a", new Bean(4, new Bean(2, new Bean(3, null))));
                }
                Bean bean = cache.get("a");
                return "INTEROP BEAN " + bean.score + " " + bean.child.score + " " + bean.child.child.score;
            }
            if ("scores".equals(fields[0]) && fields.length == 2
                    && fields[1].matches("(pof|java)-processors-[a-f0-9-]+")) {
                NamedCache<String, Object> cache = factory.ensureCache(fields[1], KeyPeer.class.getClassLoader());
                var scores = new java.util.HashMap<String, Object>();
                scores.put("score", 7);
                var nested = new java.util.HashMap<String, Object>();
                nested.put("score", 10);
                scores.put("nested", nested);
                cache.put("map", scores);
                return "INTEROP SCORES 1";
            }
            if ("arrays".equals(fields[0]) && fields.length == 2
                    && fields[1].matches("(pof|java)-query-[a-f0-9-]+")) {
                // Exercise actual Object[] separately from Go's POF collections.
                NamedCache<String, Object> cache = factory.ensureCache(fields[1], KeyPeer.class.getClassLoader());
                cache.put("both", new Object[]{0, 1L, null});
                cache.put("one", new Object[]{1L});
                cache.put("int", new Object[]{1});
                cache.put("empty", new Object[0]);
                return "INTEROP ARRAYS " + cache.size();
            }
            if ("account".equals(fields[0])) {
                return accountExample(factory, fields[1], fields[2]);
            }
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

    private static String route(NamedCache<Object, Integer> cache, String[] args) {
        var service = (PartitionedService) cache.getCacheService();
        var strategy = service.getKeyPartitioningStrategy();
        int count = service.getPartitionCount();
        Object key = switch (args[2]) {
            case "child" -> new AssociationFixtures.Child("anchor", 9007199254740993L);
            case "routed" -> new AssociationFixtures.Routed(17, 9007199254740993L);
            case "integer" -> Integer.valueOf(1);
            case "long" -> Long.valueOf(1);
            case "string" -> "anchor";
            default -> throw new IllegalArgumentException(args[2]);
        };
        int part = strategy.getKeyPartition(key);
        if (args[3].equals("plan")) {
            StringBuilder result = new StringBuilder("INTEROP PLAN " + part);
            for (int i = 0, n = 0; n < 3 && i < 100000; i++) {
                String candidate = "k" + i;
                if (strategy.getKeyPartition(candidate) == part) {
                    result.append(" ").append(candidate);
                    n++;
                }
            }
            for (int i = 0; i < 100000; i++) {
                String candidate = "other" + i;
                if (strategy.getKeyPartition(candidate) != part) {
                    return result + " " + candidate;
                }
            }
            throw new IllegalStateException("No other partition");
        }
        var binary = ExternalizableHelper.toBinary(key, service.getSerializer());
        int natural = binary.calculateNaturalPartition(count);
        if (args[3].equals("put")) {
            cache.put(key, 31);
        }
        if (args[3].equals("remove")) {
            cache.remove(key);
        }
        // Query each partition independently. A successful get alone would miss
        // incorrect placement if the same routing mistake were made on both sides.
        var expected = new PartitionedFilter<>(AlwaysFilter.INSTANCE(), new PartitionSet(count, part));
        var other = new PartitionedFilter<>(AlwaysFilter.INSTANCE(), new PartitionSet(count, natural));
        return "INTEROP ROUTE " + HexFormat.of().formatHex(binary.toByteArray()) + " " + part + " " + natural
                + " " + cache.get(key) + " " + cache.keySet(expected).contains(key) + " " + cache.keySet(other).contains(key);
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

    // Paired with TestJavaAccountExample. The Go listener sees the credit,
    // then Java verifies the result of a second edit made in Go.
    private static String accountExample(ConfigurableCacheFactory factory, String name, String operation) {
        if (!name.startsWith("pof-accounts-") && !name.startsWith("java-accounts-")) {
            throw new IllegalArgumentException(name);
        }
        NamedCache<String, Account> cache = factory.ensureCache(name, KeyPeer.class.getClassLoader());
        switch (operation) {
            case "seed" -> {
                if (cache.put("a", account("42")) != null) {
                    throw new AssertionError("Expected an empty cache");
                }
            }
            case "credit" -> {
                if (!account("42").equals(cache.put("a", account("43")))) {
                    throw new AssertionError("Unexpected previous Account");
                }
            }
            case "verify" -> {
                var filter = new GreaterFilter<>(new UniversalExtractor<Account, Long>("balance"), 43L);
                var matches = cache.entrySet(filter);
                if (matches.size() != 1 || !matches.contains(java.util.Map.entry("a", account("44")))) {
                    throw new AssertionError("Go edit missing from Java query: " + matches);
                }
            }
            default -> throw new IllegalArgumentException(operation);
        }
        return "INTEROP ACCOUNT " + cache.get("a").getBalance();
    }

    private static Account account(String value) {
        return new Account("Ada", Long.parseLong(value), "EUR");
    }
}
