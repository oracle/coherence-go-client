/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.tangosol.io.pof.PofContext;
import com.tangosol.net.Coherence;
import com.tangosol.net.NamedCache;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.concurrent.TimeUnit;

/** A real storage writer, or a replaceable storage-disabled gRPC proxy. */
public final class FailoverMember {
    public static void main(String[] args) throws Exception {
        try (Coherence member = Coherence.clusterMember();
             var reader = new BufferedReader(new InputStreamReader(System.in))) {
            member.start().get(45, TimeUnit.SECONDS);
            System.out.println("INTEROP READY");
            String line;
            while ((line = reader.readLine()) != null && !line.equals("stop")) {
                String[] parts = line.split(" ");
                if (parts.length != 4 || !parts[0].equals("put")
                        || !parts[1].matches("(java|pof)-failover-[a-z-]+")
                        || !parts[2].equals("a")
                        || !Boolean.getBoolean("coherence.distributed.localstorage")) {
                    throw new IllegalArgumentException(line);
                }
                NamedCache<String, Integer> cache = member.getSession().getCache(parts[1]);
                if ((cache.getCacheService().getSerializer() instanceof PofContext)
                        != parts[1].startsWith("pof-")) {
                    throw new AssertionError("wrong storage serializer: " + parts[1]);
                }
                int value = Integer.parseInt(parts[3]);
                cache.put(parts[2], value);
                if (!Integer.valueOf(value).equals(cache.get(parts[2]))) {
                    throw new AssertionError("storage write did not persist");
                }
                System.out.println("INTEROP PUT " + value);
            }
        }
    }
}
