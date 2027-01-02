/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import com.tangosol.net.NamedCache;
import com.tangosol.net.PartitionedService;

import java.io.BufferedReader;
import java.io.InputStreamReader;

// Keep this peer usable on releases predating NamedCache.isReady and Topics.
public final class ReadyPeer {
    public static void main(String[] args) throws Exception {
        try {
            var factory = CacheFactory.getConfigurableCacheFactory();
            new DefaultCacheServer(factory).startServices();
            NamedCache<String, Integer> cache = factory.ensureCache("available", null);
            NamedCache<String, Integer> empty = factory.ensureCache("no-storage", null);
            if (!((PartitionedService) empty.getCacheService()).getOwnershipEnabledMembers().isEmpty()) {
                throw new AssertionError("unexpected storage owner");
            }
            cache.put("key", 42);
            System.out.println("READY");
            String command = new BufferedReader(new InputStreamReader(System.in)).readLine();
            if ("verify-membership".equals(command)) {
                var strategy = ((PartitionedService) cache.getCacheService()).getKeyPartitioningStrategy();
                if (strategy.getKeyPartition("nullable") != strategy.getKeyPartition("absent-355")
                        || !cache.containsKey("nullable") || cache.get("nullable") != null
                        || cache.containsKey("absent-355")) {
                    throw new AssertionError("expected mapped null and absent key in one partition");
                }
            } else if (!"verify".equals(command)) {
                throw new AssertionError("unexpected command");
            }
            if (!Integer.valueOf(43).equals(cache.get("key"))) {
                throw new AssertionError("missing client write");
            }
            System.out.println("VERIFIED");
        } finally {
            CacheFactory.shutdown();
        }
    }
}
