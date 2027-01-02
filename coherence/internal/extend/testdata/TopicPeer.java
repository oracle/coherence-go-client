/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import com.tangosol.net.MemberEvent;
import com.tangosol.net.MemberListener;
import com.tangosol.net.topic.NamedTopic;
import com.tangosol.net.topic.Publisher;
import com.tangosol.net.topic.Subscriber;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

// Observe the actual stored values independently of the Extend adapter.
public final class TopicPeer {
    // This stock single-member fixture delivers one null-member departure
    // on ProofTopics for each Extend connection close, even for cache peers.
    private static final Semaphore DEPARTED = new Semaphore(0);

    private static void awaitDepartures(BufferedReader input, String command, int count) throws Exception {
        if (!command.equals(input.readLine()) || !DEPARTED.tryAcquire(count, 10, TimeUnit.SECONDS)) {
            throw new AssertionError("Expected " + count + " departures at " + command
                    + ", observed " + DEPARTED.availablePermits());
        }
    }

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
            input.getTopicService().addMemberListener(new MemberListener() {
                public void memberJoined(MemberEvent e) {}
                public void memberLeaving(MemberEvent e) {}
                public void memberLeft(MemberEvent e) {
                    if (e.getMember() == null) {
                        DEPARTED.release();
                    }
                }
            });
            System.out.println("READY");
            var commands = new BufferedReader(new InputStreamReader(System.in));
            // No other sockets close during the three from-java subscriptions.
            for (int i = 0; i < 3; i++) {
                awaitDepartures(commands, "closed", 1);
                System.out.println("OK");
            }
            if (!"read".equals(commands.readLine()) || input.getRemainingMessages("go") != 0
                    || output.getRemainingMessages("java") != 2) {
                throw new AssertionError("Unexpected durable positions");
            }
            try (Subscriber<Long> sub = output.createSubscriber(Subscriber.inGroup("java"))) {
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
            System.out.println("OK");
            // Wait for the publisher close before the group changes ownership.
            awaitDepartures(commands, "closed", 1);
            System.out.println("OK");
            // Transfer group (two subscribers and topic), anonymous test
            // (two topics, subscriber, publisher), held offer (group admin,
            // subscriber, publisher, relay cache) and both cache sessions.
            awaitDepartures(commands, "topics", 3 + 4 + 4 + 2);
            if (input.getRemainingMessages("go") != 0
                    || output.getRemainingMessages("java") != 0) {
                throw new AssertionError("Durable positions changed during disconnects");
            }
            System.out.println("VERIFIED");
        } finally {
            CacheFactory.shutdown();
        }
    }
}
