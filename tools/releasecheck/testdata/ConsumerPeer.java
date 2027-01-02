/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.io.pof.PofContext;
import com.tangosol.net.CacheFactory;
import com.tangosol.net.Coherence;
import com.tangosol.net.NamedCache;
import com.tangosol.net.PartitionedService;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.concurrent.TimeUnit;

// The storage member checks the effects independently of both Go transports.
public final class ConsumerPeer {
    private static void require(boolean value, String message) {
        if (!value) {
            throw new AssertionError(message);
        }
    }

    public static void main(String[] args) throws Exception {
        try (Coherence server = Coherence.clusterMember()) {
            server.start().get(45, TimeUnit.SECONDS);
            NamedCache<String, Object> shared = CacheFactory.getCache("shared");
            var service = (PartitionedService) shared.getCacheService();
            require(service.getSerializer() instanceof PofContext, "storage must be POF");
            require(service.getOwnershipEnabledMembers().size() == 1, "expected one storage member");
            require(CacheFactory.getCluster().getMemberSet().size() == 1, "unexpected member");
            shared.put("nullable", null);
            shared.put("zero", 0);
            shared.put("hello", "java");

            var key = new Peer.Key("shipment", 9000000001L);
            var value = new Parcel();
            value.name = "original";
            value.number = 9000000001L;
            value.department = "engineering";
            value.tracking = "AB-42";
            value.weight = 12;
            value.insured = true;
            value.destination = new Destination("Zürich");
            NamedCache<Peer.Key, Parcel> parcels = CacheFactory.getCache("parcels");
            parcels.put(key, value);
            NamedCache<Peer.Associated, Long> related = CacheFactory.getCache("related");
            related.put(new Peer.Associated("north", 100L), 71L);
            System.out.println("READY " + CacheFactory.VERSION + " " + service.getSerializer().getClass().getName());
            var reader = new BufferedReader(new InputStreamReader(System.in));
            require("verify".equals(reader.readLine()), "missing verification");
            require("mixed".equals(shared.get("hello")) && Integer.valueOf(0).equals(shared.get("zero"))
                    && shared.containsKey("nullable") && shared.get("nullable") == null
                    && !shared.containsKey("missing"), "default, null or zero");
            boolean classic = args.length > 0 && args[0].equals("classic");
            var bulk = CacheFactory.getCache("shared-ops");
            long wide = classic ? 9007199254740995L : 9007199254740993L;
            require(bulk.size() == 2 && Long.valueOf(wide).equals(bulk.get("wide"))
                    && bulk.containsKey("null") && bulk.get("null") == null, "bulk readback");
            var edited = parcels.get(key);
            require(parcels.size() == 1 && (classic ? "classic" : "updated").equals(edited.name) && edited.weight == 29
                    && edited.insured && edited.number == value.number && value.department.equals(edited.department)
                    && value.tracking.equals(edited.tracking) && value.destination.equals(edited.destination),
                    "unknown hierarchy levels or fields changed");
            require(related.size() == 2 && Long.valueOf(73).equals(related.get(new Peer.Associated("north", 100L)))
                    && Long.valueOf(79).equals(related.get(new Peer.Associated("north", 200L))), "association");
            for (String name : new String[]{"from-grpc", "from-extend"}) {
                var rows = CacheFactory.getCache(name);
                require(rows.size() == 2 && Long.valueOf(9007199254740993L).equals(rows.get("wide"))
                        && Long.valueOf(2).equals(rows.get("two")), name);
                require(CacheFactory.getCache(name + "-temporary").isEmpty(), "destroy " + name);
            }
            for (String name : new String[]{"ownership-grpc", "ownership-extend"}) {
                var rows = CacheFactory.getCache(name);
                require(rows.size() == 1 && Integer.valueOf(43).equals(rows.get("value")), name);
            }
            for (String name : new String[]{"unconfirmed-grpc", "unconfirmed-extend", "bundled-grpc", "bundled-extend"}) {
                var rows = CacheFactory.getCache(name);
                require(rows.size() == 1 && Integer.valueOf(78).equals(rows.get("key"))
                        && !rows.containsKey("absent"), name);
            }
            var widths = CacheFactory.getCache("widths");
            require(widths.size() == 2 && "int".equals(widths.get(42)) && "long".equals(widths.get(42L)), "widths");
            System.out.println("VERIFIED");
        } finally {
            CacheFactory.shutdown();
        }
    }
}
