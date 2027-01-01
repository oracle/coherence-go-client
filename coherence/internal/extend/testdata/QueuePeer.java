/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.internal.net.queue.SimpleNamedMapDeque;
import com.tangosol.internal.net.queue.SimpleNamedMapQueue;
import com.tangosol.internal.net.queue.model.QueueKey;
import com.tangosol.internal.net.queue.paged.PagedNamedQueue;
import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import com.tangosol.net.NamedCache;
import com.tangosol.net.PartitionedService;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Objects;

// Stock Java processors create the indexes and read the same entries as Go.
// No extra processor, alias, user type or permission is installed.
public final class QueuePeer {
    private static void require(boolean ok) {
        if (!ok) {
            throw new AssertionError("Unexpected queue state");
        }
    }

    private static void verifyEntry(NamedCache<QueueKey, Long> cache, long id, long value) {
        int hash = QueueKey.calculateQueueHash(cache.getCacheName());
        QueueKey key = new QueueKey(hash, id);
        var strategy = ((PartitionedService) cache.getCacheService()).getKeyPartitioningStrategy();
        require(strategy.getKeyPartition(key) == strategy.getKeyPartition(hash));
        require(Objects.equals(cache.get(key), value));
    }

    private static void awaitExpiry(NamedCache<QueueKey, Long> cache, long id) throws Exception {
        QueueKey key = new QueueKey(QueueKey.calculateQueueHash(cache.getCacheName()), id);
        long end = System.nanoTime() + 10_000_000_000L;
        while (cache.get(key) != null) {
            require(System.nanoTime() < end);
            Thread.sleep(25);
        }
    }

    public static void main(String[] args) throws Exception {
        try {
            var factory = CacheFactory.getConfigurableCacheFactory();
            new DefaultCacheServer(factory).startServices();
            NamedCache<QueueKey, Long> fifoCache = factory.ensureCache("fifo", null);
            NamedCache<QueueKey, Long> dequeCache = factory.ensureCache("δ-billing", null);
            var fifo = new SimpleNamedMapQueue<Long>("fifo", fifoCache);
            var deque = new SimpleNamedMapDeque<Long>("δ-billing", dequeCache);
            NamedCache<QueueKey, Long> expiryCache = factory.ensureCache("expiry", null);
            var expiry = new SimpleNamedMapQueue<Long>("expiry", expiryCache);
            var held = new SimpleNamedMapQueue<Long>("held", factory.ensureCache("held", null));
            var lifecycle = new SimpleNamedMapQueue<Long>("lifecycle", factory.ensureCache("lifecycle", null));
            var paged = new PagedNamedQueue<Long>("paged", factory.ensureCache("paged", null));
            NamedCache<String, String> ordinary = factory.ensureCache("ordinary", null);
            ordinary.put("ordinary", "untouched");
            require(fifo.append(9007199254740993L) == 0);
            require(deque.append(42L) == 0);
            require(paged.offer(101L));
            System.out.println("READY");
            var commands = new BufferedReader(new InputStreamReader(System.in));
            String command;
            while ((command = commands.readLine()) != null) {
                switch (command) {
                    case "ordered":
                        require(fifo.size() == 2 && deque.size() == 3);
                        verifyEntry(fifoCache, 0, 9007199254740993L);
                        verifyEntry(fifoCache, 1, 9007199254740995L);
                        verifyEntry(dequeCache, -1, 9007199254740997L);
                        verifyEntry(dequeCache, 0, 42L);
                        verifyEntry(dequeCache, 1, 9007199254740999L);
                        require(fifo.poll() == 9007199254740993L && fifo.peek() == 9007199254740995L);
                        require(deque.peekFirst() == 9007199254740997L && deque.pollLast() == 9007199254740999L);
                        require(deque.prepend(71L) != Long.MIN_VALUE);
                        break;
                    case "shortExpired":
                        awaitExpiry(expiryCache, 0);
                        verifyEntry(expiryCache, 1, 88L);
                        verifyEntry(expiryCache, 2, 87L);
                        require(expiry.size() == 2 && expiry.peek() == 88L);
                        break;
                    case "expired":
                        awaitExpiry(expiryCache, 1);
                        verifyEntry(expiryCache, 2, 87L);
                        require(expiry.size() == 1 && expiry.peek() == 87L);
                        break;
                    case "truncate":
                        lifecycle.getNamedMap().truncate();
                        break;
                    case "held":
                        require(held.size() == 1 && held.peek() == 77L);
                        break;
                    case "polled":
                        require(held.isEmpty());
                        break;
                    case "finish":
                        require(fifo.isEmpty() && deque.isEmpty() && held.isEmpty());
                        require(Objects.equals(ordinary.get("ordinary"), "untouched"));
                        require(paged.size() == 1 && paged.poll() == 101L);
                        System.out.println("VERIFIED");
                        return;
                    default:
                        throw new AssertionError(command);
                }
                System.out.println("OK");
            }
            throw new AssertionError("Missing verification");
        } finally {
            CacheFactory.shutdown();
        }
    }
}
