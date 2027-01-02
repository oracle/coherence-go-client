/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import com.tangosol.net.topic.NamedTopic;
import com.tangosol.net.topic.Publisher;
import com.tangosol.net.topic.Subscriber;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.concurrent.TimeUnit;

// Observe the actual stored values independently of the Extend adapter.
public final class TopicPeer {
    public static void main(String[] args) throws Exception {
        try {
            var factory = CacheFactory.getConfigurableCacheFactory();
            new DefaultCacheServer(factory).startServices();
            NamedTopic<Long> input = factory.ensureTopic("from-java");
            input.ensureSubscriberGroup("go");
            try (Publisher<Long> publisher = input.createPublisher(Publisher.OrderBy.id(1))) {
                publisher.publish(9007199254740997L).get(10, TimeUnit.SECONDS);
            }
            NamedTopic<Long> output = factory.ensureTopic("from-go");
            output.ensureSubscriberGroup("java");
            System.out.println("READY");
            var commands = new BufferedReader(new InputStreamReader(System.in));
            if (!"subscribe".equals(commands.readLine()) || input.getRemainingMessages("go") != 0
                    || output.getRemainingMessages("java") != 2) {
                throw new AssertionError("Unexpected durable positions");
            }
            try (Subscriber<Long> sub = output.createSubscriber(Subscriber.inGroup("java"))) {
                System.out.println("OK");
                if (!"topics".equals(commands.readLine()) || input.getRemainingMessages("go") != 0
                        || output.getRemainingMessages("java") != 2) {
                    throw new AssertionError("Durable positions changed during disconnects");
                }
                for (long expected : new long[]{9007199254740993L, 9007199254740995L}) {
                    var row = sub.receive().get(10, TimeUnit.SECONDS);
                    if (row.getChannel() != 1 || !Long.valueOf(expected).equals(row.getValue())
                            || !row.commit().isSuccess()) {
                        throw new AssertionError("Unexpected Go publication or commit");
                    }
                }
            }
            if (output.getRemainingMessages("java") != 0) {
                throw new AssertionError("Java commit did not advance the group");
            }
            System.out.println("VERIFIED");
        } finally {
            CacheFactory.shutdown();
        }
    }
}
