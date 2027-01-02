/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.internal.net.topic.impl.paged.PagedTopicCaches;
import com.tangosol.internal.net.topic.impl.paged.model.SubscriberGroupId;
import com.tangosol.net.CacheFactory;
import com.tangosol.net.PagedTopicService;
import com.tangosol.net.Coherence;
import com.tangosol.net.MemberEvent;
import com.tangosol.net.MemberListener;
import com.tangosol.net.topic.NamedTopic;
import com.tangosol.net.topic.Position;
import com.tangosol.net.topic.Publisher;
import com.tangosol.net.topic.Subscriber;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

// Keep every message retained. No publication can wake the reader after a seek.
public class SeekPeer {
    private static final Semaphore DEPARTED = new Semaphore(0);
    private static final BufferedReader COMMANDS = new BufferedReader(new InputStreamReader(System.in));

    private static final Path REPORT = Path.of(System.getenv("SEEK_PEER_REPORT"));
    private static final Position[] POSITIONS = new Position[5];
    private static PagedTopicCaches storage;

    private static void check(NamedTopic<Long> topic, String expected, int committed) throws Exception {
        String command = COMMANDS.readLine();
        if (!expected.equals(command)) {
            throw new AssertionError("Expected " + expected + ", got " + command);
        }
        // Read the per-channel storage watermark independently of the Go subscriber.
        // A remaining-count index can retain a high-water mark across a rewind.
        var actual = storage.getLastCommitted(SubscriberGroupId.withName("move"));
        var required = committed == 0 ? Map.of() : Map.of(1, POSITIONS[committed - 1]);
        int count = topic.getRemainingMessages("move");
        Files.writeString(REPORT, command + " committed=" + actual + " remaining=" + count + "\n",
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        if (!actual.equals(required)) {
            throw new AssertionError("Expected " + required + " at " + command + ", got " + actual);
        }
        if (("commit".equals(command) || "partial".equals(command) || "third".equals(command))
                && count != POSITIONS.length - committed) {
            throw new AssertionError("Unexpected count at " + command + ": " + count);
        }
        System.out.println("OK");
    }

    private static void departure(boolean grpc) throws Exception {
        if (!grpc && !DEPARTED.tryAcquire(10, TimeUnit.SECONDS)) {
            throw new AssertionError("Expected Extend peer departure");
        }
    }

    public static void main(String[] args) throws Exception {
        String grpc = System.getenv("SEEK_PEER_GRPC_PORT");
        if (grpc != null) {
            System.setProperty("coherence.grpc.enabled", "true");
            System.setProperty("coherence.grpc.server.address", "127.0.0.1");
            System.setProperty("coherence.grpc.server.port", grpc);
        }
        try (Coherence server = Coherence.clusterMember()) {
            server.start().get(30, TimeUnit.SECONDS);
            var factory = CacheFactory.getConfigurableCacheFactory();
            NamedTopic<Long> input = factory.ensureTopic("navigate");
            input.ensureSubscriberGroup("move");
            input.ensureSubscriberGroup("retained");
            storage = new PagedTopicCaches("navigate", (PagedTopicService) input.getTopicService(), false);
            try (Publisher<Long> publisher = input.createPublisher(Publisher.OrderBy.id(1))) {
                for (int i = 0; i < POSITIONS.length; ++i) {
                    POSITIONS[i] = publisher.publish(i + 1L).get(10, TimeUnit.SECONDS).getPosition();
                }
            }
            input.getTopicService().addMemberListener(new MemberListener() {
                public void memberJoined(MemberEvent e) {}
                public void memberLeaving(MemberEvent e) {}
                public void memberLeft(MemberEvent e) {
                    if (e.getMember() == null) DEPARTED.release();
                }
            });
            System.out.println("READY");
            check(input, "commit", 1);
            check(input, "partial", 1);
            check(input, "rewind", 0);
            if (grpc == null) {
                check(input, "third", 3);
                check(input, "held", 2);
            }
            departure(grpc != null);
            check(input, "closed", 2);
            departure(grpc != null);
            if (!"restart".equals(COMMANDS.readLine())) throw new AssertionError("Expected restart");
            try (Subscriber<Long> sub = input.createSubscriber(Subscriber.inGroup("move"))) {
                for (int i = 2; i < POSITIONS.length; ++i) {
                    var row = sub.receive().get(10, TimeUnit.SECONDS);
                    if (row.getChannel() != 1 || !POSITIONS[i].equals(row.getPosition())
                            || row.getValue() != i + 1L || !row.commit().isSuccess()) {
                        throw new AssertionError("Unexpected row at index " + i);
                    }
                }
            }
            if (input.getRemainingMessages("move") != 0 || input.getRemainingMessages("retained") != 5) {
                throw new AssertionError("Unexpected durable progress");
            }
            System.out.println("VERIFIED");
        } finally {
            CacheFactory.shutdown();
        }
    }
}
