/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.internal.net.queue.SimpleNamedMapDeque;
import com.tangosol.internal.net.queue.SimpleNamedMapQueue;
import com.tangosol.internal.net.queue.paged.PagedNamedQueue;
import com.tangosol.internal.net.topic.impl.paged.model.PagedPosition;
import com.tangosol.net.Coherence;
import com.tangosol.net.NamedQueue;
import com.tangosol.net.Session;
import com.tangosol.net.topic.NamedTopic;
import com.tangosol.net.topic.Publisher;
import com.tangosol.net.topic.Subscriber;
import grpc.client.interop.conversion.Account;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;

/** Native v2 observer for a Python v1 reader editing unmodified S2 Account records. */
public final class PortableMessagingPeer {
    private static final long BALANCE = 9007199254740993L;

    public static void main(String[] args) throws Exception {
        System.setProperty("coherence.cacheconfig", "coherence-cache-config.xml");
        try (Coherence coherence = Coherence.clusterMember()) {
            coherence.start().get(45, TimeUnit.SECONDS);
            var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            System.out.println("INTEROP READY");
            String line;
            while ((line = input.readLine()) != null && !line.equals("stop")) {
                String[] fields = line.split(" ");
                System.out.println("INTEROP OK " + execute(coherence.getSession(), fields[0], fields[1]));
            }
        }
    }

    private static String execute(Session session, String op, String name) throws Exception {
        String[] parts = op.split("-");
        if (parts[0].equals("topic")) {
            return topic(session.getTopic(name), parts[1]);
        }
        NamedQueue<Object> queue = switch (parts[0]) {
            case "Queue" -> new SimpleNamedMapQueue<>(name, session.getCache(name));
            case "PagedQueue" -> new PagedNamedQueue<>(name, session.getCache(name));
            case "Deque" -> new SimpleNamedMapDeque<>(name, session.getCache(name));
            default -> throw new IllegalArgumentException(op);
        };
        boolean send = parts[1].equals("send");
        for (Object expected : values(send)) {
            if (send) {
                check(queue.offer(expected));
            } else {
                check(expected.equals(queue.poll()));
            }
        }
        check(send || queue.isEmpty());
        return "checked";
    }

    private static Object[] values(boolean original) {
        return new Object[]{1, 1L, false, "", new Account("Ada", BALANCE + (original ? 0 : 1), "EUR")};
    }

    private static String topic(NamedTopic<Object> topic, String op) throws Exception {
        StringJoiner positions = new StringJoiner(" ");
        if (op.equals("send")) {
            try (Publisher<Object> publisher = topic.createPublisher(Publisher.OrderBy.id(0))) {
                for (Object value : values(true)) {
                    var status = publisher.publish(value).get(15, TimeUnit.SECONDS);
                    check(status.getChannel() == 0);
                    positions.add(position((PagedPosition) status.getPosition()));
                }
            }
        } else {
            try (Subscriber<Object> subscriber = topic.createSubscriber(Subscriber.inGroup("java"))) {
                for (Object value : values(false)) {
                    var row = subscriber.receive().get(15, TimeUnit.SECONDS);
                    check(row.getChannel() == 0 && value.equals(row.getValue()));
                    positions.add(position((PagedPosition) row.getPosition()));
                    check(row.commitAsync().get(15, TimeUnit.SECONDS).isSuccess());
                }
            }
        }
        return positions.toString();
    }

    private static String position(PagedPosition value) {
        return value.getPage() + "/" + value.getOffset();
    }

    private static void check(boolean condition) {
        if (!condition) {
            throw new AssertionError("Unexpected portable value or position");
        }
    }
}
