/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package grpc.client.interop;

import com.tangosol.net.ConfigurableCacheFactory;
import com.tangosol.net.NamedCache;
import grpc.client.interop.recovery.InteropBarriers;
import grpc.client.interop.recovery.InteropReferenceCache;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static grpc.client.interop.recovery.InteropBarriers.Point.SNAPSHOT_BEFORE_PUBLISH;

/** Bridge the synchronous S3 checkpoint to two bounded storage commands. */
final class SnapshotBarrier {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private final InteropBarriers gates = new InteropBarriers();
    private FutureTask<Map<String, Integer>> pending;
    private String cacheName;

    String command(ConfigurableCacheFactory factory, String[] args) {
        if (args.length != 3 || !args[1].startsWith("pof-recovery-")) {
            throw new IllegalArgumentException("Expected snapshot CACHE hold|release");
        }
        try {
            if ("hold".equals(args[2]) && pending == null) {
                cacheName = args[1];
                NamedCache<String, Integer> cache = factory.ensureCache(cacheName, null);
                var reference = new InteropReferenceCache(cache, gates);
                gates.arm(SNAPSHOT_BEFORE_PUBLISH);
                pending = new FutureTask<>(() -> reference.queryGreaterThan(10, TIMEOUT));
                Thread worker = new Thread(pending, "go-reference-query");
                worker.setDaemon(true);
                worker.start();
                gates.awaitReached(SNAPSHOT_BEFORE_PUBLISH, TIMEOUT);
                return "INTEROP SNAPSHOT held";
            }
            if ("release".equals(args[2]) && pending != null && cacheName.equals(args[1])) {
                gates.release(SNAPSHOT_BEFORE_PUBLISH);
                var rows = pending.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                pending = null;
                return "INTEROP SNAPSHOT " + rows;
            }
            throw new IllegalStateException("Unexpected snapshot command for " + args[1]);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(gates.lastObservedState(), e);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException(gates.lastObservedState(), e);
        }
    }
}
