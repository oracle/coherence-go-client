/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.tangosol.net.CacheService;
import com.tangosol.net.Coherence;
import com.tangosol.net.Member;
import com.tangosol.net.PartitionedService;
import com.tangosol.net.partition.PartitionEvent;
import com.tangosol.util.extractor.UniversalExtractor;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

/** Two storage members using S2 mappings. Only the original member hosts gRPC. */
public final class IndexMember {
    public static void main(String[] args) throws Exception {
        System.setProperty("coherence.distributed.localstorage", "true");
        try (Coherence member = Coherence.clusterMember();
             var reader = new BufferedReader(new InputStreamReader(System.in))) {
            member.start().get(45, TimeUnit.SECONDS);
            var pof = new ConcurrentLinkedQueue<Long>();
            var java = new ConcurrentLinkedQueue<Long>();
            if (Boolean.getBoolean("coherence.grpc.enabled")) {
                watch(service(member, "pof"), pof);
                watch(service(member, "java"), java);
            }
            System.out.println("INTEROP READY");
            String line;
            while ((line = reader.readLine()) != null && !line.equals("stop")) {
                if (line.equals("join")) {
                    // Let Go issue queries as this member joins the two services.
                    System.out.println("INTEROP JOIN");
                    service(member, "pof");
                    service(member, "java");
                } else if (line.startsWith("index ")) {
                    String cache = line.substring(6);
                    var svc = service(member, cache.split("-")[0]);
                    var ctx = ((CacheService) svc).getBackingMapManager().getContext().getBackingMapContext(cache);
                    var owned = svc.getOwnedPartitions(svc.getCluster().getLocalMember());
                    var extractor = new UniversalExtractor<>("balance");
                    // Do not call getIndexMap(int). It can allocate an empty
                    // map and introduce the very problem under investigation.
                    var local = ctx.getIndexMap(owned).get(extractor);
                    var all = ctx.getIndexMap().get(extractor);
                    if (local == null || local.isPartial() || all == null) {
                        System.out.println("INTEROP INDEX building");
                    } else if (!local.isOrdered() || !all.isOrdered()) {
                        throw new AssertionError("Unordered index on " + cache);
                    } else {
                        System.out.println("INTEROP INDEX " + (all.isPartial() ? "partial" : "complete"));
                    }
                } else if (line.equals("commits")) {
                    System.out.println("INTEROP COMMITS {\"pof\":" + pof + ",\"java\":" + java + "}");
                } else if (line.equals("single") || line.equals("pair")) {
                    boolean single = line.equals("single");
                    System.out.println("INTEROP STATE " + snapshot(service(member, "pof"), single)
                            + " " + snapshot(service(member, "java"), single));
                } else {
                    throw new IllegalArgumentException(line);
                }
            }
        }
    }

    private static void watch(PartitionedService service, ConcurrentLinkedQueue<Long> times) {
        service.addPartitionListener(event -> {
            if (event.getId() == PartitionEvent.PARTITION_TRANSMIT_COMMIT) {
                Instant now = Instant.now();
                times.add(now.getEpochSecond() * 1_000_000 + now.getNano() / 1_000);
            }
        });
    }

    private static PartitionedService service(Coherence member, String store) {
        return (PartitionedService) member.getSession().getCache(store + "-gate").getCacheService();
    }

    private static String snapshot(PartitionedService service, boolean single) {
        int count = service.getPartitionCount();
        var owners = service.getOwnershipEnabledMembers();
        if (count != 257 || owners.size() != (single ? 1 : 2)) {
            return "moving";
        }
        Member first = service.getCluster().getOldestMember();
        int original = 0;
        var partitions = new StringBuilder();
        for (int i = 0; i < count; i++) {
            Member primary = service.getPartitionOwner(i);
            Member backup = service.getBackupOwner(i, 1);
            if (primary == null || !owners.contains(primary) || (!single &&
                    (backup == null || !owners.contains(backup) || primary.equals(backup)))) {
                return "moving";
            }
            if (first.equals(primary)) {
                original++;
            }
            partitions.append(primary.getId()).append('/').append(backup == null ? 0 : backup.getId())
                    .append('/').append(service.getOwnershipVersion(i)).append(',');
        }
        if (single ? original != count : Math.abs(count - 2 * original) > 1) {
            return "moving";
        }
        var mask = new StringBuilder();
        for (int i = 0; i < 32; i++) {
            String key = String.format(Locale.ROOT, "k%02d", i);
            int part = service.getKeyPartitioningStrategy().getKeyPartition(key);
            mask.append(first.equals(service.getPartitionOwner(part)) ? '1' : '0');
        }
        return mask + ":" + partitions;
    }
}
