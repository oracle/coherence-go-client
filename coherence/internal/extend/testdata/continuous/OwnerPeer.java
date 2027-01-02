/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package sample;

import com.tangosol.coherence.component.util.SafeService;
import com.tangosol.coherence.component.util.daemon.queueProcessor.service.grid.partitionedService.PartitionedCache;
import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import com.tangosol.net.Member;
import com.tangosol.net.PartitionedService;

import java.io.BufferedReader;
import java.io.InputStreamReader;

// A separate modern proxy verifies actual primary ownership and the member
// capability for the same service used by the Extend cache.
public final class OwnerPeer {
    public static void main(String[] args) throws Exception {
        try {
            boolean storage = Boolean.getBoolean("coherence.distributed.localstorage");
            var factory = CacheFactory.getConfigurableCacheFactory();
            if (!storage) {
                new DefaultCacheServer(factory).startServices();
            }
            var cache = factory.ensureCache("available", null);
            if (storage) {
                cache.put("owner", 42);
            } else {
                check((PartitionedService) cache.getCacheService(), Boolean.parseBoolean(args[0]));
            }
            System.out.println("READY");
            var reader = new BufferedReader(new InputStreamReader(System.in));
            while (reader.readLine() != null) {
                if (!Integer.valueOf(43).equals(cache.get("owner"))) {
                    throw new AssertionError("ordinary write missing");
                }
                if (!storage) {
                    check((PartitionedService) cache.getCacheService(), Boolean.parseBoolean(args[0]));
                }
                System.out.println("OK");
            }
        } finally {
            CacheFactory.shutdown();
        }
    }

    private static void check(PartitionedService service, boolean supported) {
        var owners = service.getOwnershipEnabledMembers();
        Member owner = service.getKeyOwner("owner");
        var proxy = CacheFactory.getCluster().getLocalMember();
        var running = (PartitionedCache) ((SafeService) service).getRunningService();
        if (owners.size() != 1 || !owners.contains(owner) || owners.contains(proxy)
                || service.getOwnedPartitions(owner).cardinality() != service.getPartitionCount()
                || service.getOwnedPartitions(proxy).cardinality() != 0
                || running.isContinuousAggregationCompatible((com.tangosol.coherence.component.net.Member) owner) != supported) {
            throw new AssertionError("unexpected ownership or service capability " + owners);
        }
    }
}
