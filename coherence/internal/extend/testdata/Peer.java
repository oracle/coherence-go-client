/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.io.pof.PofReader;
import com.tangosol.io.pof.PofWriter;
import com.tangosol.io.pof.PortableObject;
import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import com.tangosol.net.NamedCache;
import com.tangosol.net.PartitionedService;
import com.tangosol.net.cache.KeyAssociation;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.IOException;
import java.util.Objects;

public final class Peer {
    public static class Key implements PortableObject {
        String tenant;
        private long id;

        public Key() {}
        Key(String tenant, long id) { this.tenant = tenant; this.id = id; }

        public void readExternal(PofReader in) throws IOException {
            tenant = in.readString(0);
            id = in.readLong(1);
        }

        public void writeExternal(PofWriter out) throws IOException {
            out.writeString(0, tenant);
            out.writeLong(1, id);
        }

        public int hashCode() { return Objects.hash(tenant, id); }
        public boolean equals(Object obj) {
            return obj instanceof Key other && id == other.id && Objects.equals(tenant, other.tenant);
        }
    }

    public static final class Associated extends Key implements KeyAssociation<String> {
        public Associated() {}
        Associated(String tenant, long id) { super(tenant, id); }
        public String getAssociatedKey() { return tenant; }
    }

    // Put one 4 KiB entry in each partition so even the first, randomly
    // selected partition gives the proxy a nonzero size estimate.
    private static void seedPages() {
        NamedCache<Integer, String> pages = CacheFactory.getCache("pages");
        var service = (PartitionedService) pages.getCacheService();
        var strategy = service.getKeyPartitioningStrategy();
        var partitions = new java.util.HashSet<Integer>();
        var rows = new java.util.HashMap<Integer, String>();
        for (int key = 100; key < 50000 && partitions.size() < 257; key++) {
            if (partitions.add(strategy.getKeyPartition(key))) {
                rows.put(key, key + "-" + "x".repeat(4096));
            }
        }
        if (partitions.size() != 257) {
            throw new AssertionError("Incomplete page fixture");
        }
        pages.putAll(rows);

        // A separate set of large keys forces even a keys-only traversal
        // across multiple responses.
        NamedCache<String, Integer> largeKeys = CacheFactory.getCache("large-keys");
        var keys = new java.util.HashMap<String, Integer>();
        String suffix = "-" + "y".repeat(4096);
        partitions.clear();
        for (int i = 100; i < 50000 && partitions.size() < 257; i++) {
            String key = i + suffix;
            if (partitions.add(strategy.getKeyPartition(key))) {
                keys.put(key, i);
            }
        }
        if (partitions.size() != 257) {
            throw new AssertionError("Incomplete large-key fixture");
        }
        largeKeys.putAll(keys);
    }

    public static void main(String[] args) throws Exception {
        try {
            new DefaultCacheServer(CacheFactory.getConfigurableCacheFactory()).startServices();
            NamedCache<Object, Object> cache = CacheFactory.getCache("parcels");
            var key = new Key("shipment", 9000000001L);
            var parcel = new Parcel();
            parcel.name = "original";
            parcel.number = 9000000001L;
            parcel.department = "engineering";
            parcel.tracking = "AB-42";
            parcel.weight = 12;
            parcel.insured = true;
            parcel.destination = new Destination("Zürich");
            cache.put(key, parcel);
            cache.put("nullable", null);
            cache.put("zero", 0);
            seedPages();
            NamedCache<Associated, Long> related = CacheFactory.getCache("associated");
            related.put(new Associated("north", 100L), 71L);
            System.out.println("READY");
            var commands = new BufferedReader(new InputStreamReader(System.in));
            String expected = commands.readLine();
            if (!"updated".equals(expected) && !"classic".equals(expected)) {
                throw new AssertionError("No verification request");
            }
            var result = (Parcel) cache.get(key);
            if ("classic".equals(expected)
                    && !Long.valueOf(9007199254740997L).equals(CacheFactory.getCache("shared-ops").get("wide"))) {
                throw new AssertionError("Classic .NET exchange failed");
            }
            if (related.size() != 2 || !Long.valueOf(73L).equals(related.get(new Associated("north", 100L)))
                    || !Long.valueOf(79L).equals(related.get(new Associated("north", 200L)))
                    || !Integer.valueOf(42).equals(CacheFactory.getCache("expiry").get("forever"))
                    || !CacheFactory.getCache("operations").isEmpty()) {
                throw new AssertionError("Independent cache operation readback failed");
            }
            if (!expected.equals(result.name) || result.weight != 29
                    || result.number != parcel.number || !result.insured
                    || !"engineering".equals(result.department) || !"AB-42".equals(result.tracking)
                    || !parcel.destination.equals(result.destination) || cache.size() != 4
                    || cache.containsKey("nullable") || !Integer.valueOf(0).equals(cache.get("zero"))
                    || !cache.containsKey("go-null") || cache.get("go-null") != null
                    || !"survived".equals(cache.get("written"))) {
                throw new AssertionError("Independent storage readback failed");
            }
            System.out.println("VERIFIED");
        } finally {
            CacheFactory.shutdown();
        }
    }
}
