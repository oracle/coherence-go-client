/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import com.tangosol.net.Member;
import com.tangosol.net.proxy.DefaultProxyServiceLoadBalancer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

// Give the newest member priority for both NameService and direct TCP.
// The proxy, TLS stack, discovery service and storage are all stock CE.
public final class Routing extends DefaultProxyServiceLoadBalancer {
    @Override
    public List<Member> getMemberList(Member client) {
        return members().stream().sorted(Comparator.comparingInt(Member::getId).reversed()).toList();
    }

    private static List<Member> members() {
        return List.copyOf(CacheFactory.getCluster().getService("tenant:SecureProxy")
                .getInfo().getServiceMembers());
    }

    public static void main(String[] args) throws Exception {
        try {
            new DefaultCacheServer(CacheFactory.getConfigurableCacheFactory()).startServices();
            var cache = CacheFactory.getCache("routes");
            if (Boolean.getBoolean("coherence.distributed.localstorage")) {
                var token = new com.tangosol.io.ByteArrayWriteBuffer(256);
                new com.tangosol.io.pof.ConfigurablePofContext().serialize(
                        token.getBufferOutput(), new javax.security.auth.Subject());
                java.nio.file.Files.write(java.nio.file.Path.of("subject.pof"), token.toByteArray());
            }
            var reader = new BufferedReader(new InputStreamReader(System.in));
            System.out.println("READY");
            for (String command; (command = reader.readLine()) != null; ) {
                if (command.equals("verify")) {
                    if (!Integer.valueOf(42).equals(cache.get("key"))) {
                        throw new AssertionError("storage readback failed");
                    }
                } else {
                    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (members().size() != Integer.parseInt(command)) {
                        if (System.nanoTime() > end) {
                            throw new AssertionError("proxy membership " + members());
                        }
                        Thread.sleep(50);
                    }
                }
                System.out.println("OK");
            }
        } finally {
            CacheFactory.shutdown();
        }
    }
}
