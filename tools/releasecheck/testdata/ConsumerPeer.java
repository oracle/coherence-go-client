/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.internal.net.queue.SimpleNamedMapQueue;
import com.tangosol.internal.net.queue.model.QueueKey;
import com.tangosol.io.pof.PofContext;
import com.tangosol.net.CacheFactory;
import com.tangosol.net.Coherence;
import com.tangosol.net.NamedCache;
import com.tangosol.net.PartitionedService;
import com.tangosol.net.topic.NamedTopic;
import com.tangosol.net.topic.Publisher;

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

    private static void verifyTransfer(String source) {
        NamedCache<Integer, String> cache = CacheFactory.getCache("transfer-" + source);
        require(cache.size() == 257, "wrong transfer size for " + source);
        for (int i = 0; i < 257; i++) {
            String prefix = source + "/" + i + "/";
            String expected = prefix + "x".repeat(4096 - prefix.length());
            require(expected.equals(cache.get(i)), "wrong transfer row " + prefix);
        }
    }

    // Start the topic after the cache fault tests have closed their sockets.
    private static void messaging(BufferedReader reader) throws Exception {
        var factory = CacheFactory.getConfigurableCacheFactory();
        NamedCache<QueueKey, Long> backing = factory.ensureCache("installed-fifo", null);
        var fifo = new SimpleNamedMapQueue<Long>("installed-fifo", backing);
        long value = 9007199254740993L;
        require(fifo.append(value) == 0, "initial queue index");
        NamedTopic<Long> topic = factory.ensureTopic("installed-topic");
        topic.ensureSubscriberGroup("go");
        try (Publisher<Long> publisher = topic.createPublisher(Publisher.OrderBy.id(1))) {
            publisher.publish(value).get(10, TimeUnit.SECONDS);
        }
        require(topic.getRemainingMessages("go") == 1, "initial backlog");
        System.out.println("MESSAGING");
        require("verify".equals(reader.readLine()), "missing verification");
        require(topic.getRemainingMessages("go") == 0, "uncommitted topic delivery");
        require(Long.valueOf(value + 2).equals(fifo.poll()) && fifo.isEmpty(), "queue order");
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
            require("messaging".equals(reader.readLine()), "missing messaging phase");
            messaging(reader);
            verifyTransfer("grpc");
            verifyTransfer("extend");
            var guarded = CacheFactory.getCache("guarded");
            require(guarded.size() == 1 && "ok".equals(guarded.get("ordinary")), "guarded refusals");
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
