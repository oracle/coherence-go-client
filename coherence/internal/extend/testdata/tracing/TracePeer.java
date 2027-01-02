/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import io.opentelemetry.sdk.autoconfigure.spi.ConfigProperties;
import io.opentelemetry.sdk.autoconfigure.spi.traces.ConfigurableSpanExporterProvider;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentLinkedQueue;

// The actual Java Extend receiver exports spans in memory. No collector.
public final class TracePeer implements ConfigurableSpanExporterProvider {
    private static final ConcurrentLinkedQueue<SpanData> SPANS = new ConcurrentLinkedQueue<>();

    public String getName() { return "go-test"; }

    public SpanExporter createExporter(ConfigProperties unused) {
        return new SpanExporter() {
            public CompletableResultCode export(Collection<SpanData> batch) {
                SPANS.addAll(batch);
                return CompletableResultCode.ofSuccess();
            }
            public CompletableResultCode flush() { return CompletableResultCode.ofSuccess(); }
            public CompletableResultCode shutdown() { return CompletableResultCode.ofSuccess(); }
        };
    }

    public static void main(String[] args) throws Exception {
        System.setProperty("coherence.tracing.ratio", "1");
        System.setProperty("otel.traces.exporter", "go-test");
        System.setProperty("otel.metrics.exporter", "none");
        System.setProperty("otel.logs.exporter", "none");
        System.setProperty("otel.bsp.schedule.delay", "50");
        System.setProperty("otel.traces.sampler", "always_on");
        try {
            new DefaultCacheServer(CacheFactory.getConfigurableCacheFactory()).startServices();
            CacheFactory.getCache("trace-proof").size();
            System.out.println("READY");
            String event = new BufferedReader(new InputStreamReader(System.in)).readLine();
            verify(event);
            System.out.println("VERIFIED");
        } finally {
            CacheFactory.shutdown();
        }
    }

    private static void verify(String event) throws Exception {
        String trace = "4bf92f3577b34da6a3ce929d0e0e4736";
        Set<String> expected = Set.of("EnsureCache:1", "ListenerKey:1", "Put:2", "GetAll:3",
                "ListenerKey:4", "DestroyCache:5", "ListenerFilter:6", "ListenerFilter:7",
                "PutAll:8", "GetAll:9");
        long start = System.nanoTime();
        while (true) {
            Map<String, SpanData> spans = new HashMap<>();
            Set<String> seen = new HashSet<>();
            boolean untraced = false;
            for (SpanData s : SPANS) {
                String name = s.getName();
                if (!trace.equals(s.getTraceId())) {
                    if (name.equals("extend.Put.process") && !s.getParentSpanContext().isValid()) {
                        untraced = true;
                    }
                    continue;
                }
                spans.put(s.getSpanId(), s);
                if (name.startsWith("extend.") && name.endsWith(".process")) {
                    String key = name.substring(7, name.length() - 8) + ":" + Long.parseUnsignedLong(s.getParentSpanId(), 16);
                    if (!s.getParentSpanContext().isRemote() ||
                            !"proof".equals(s.getParentSpanContext().getTraceState().get("go")) || !seen.add(key)) {
                        throw new AssertionError("unexpected parent for " + key);
                    }
                }
            }
            // Follow the exact MapEvent span received by Go back through storage to the Go Put.
            SpanData span = spans.get(event);
            boolean posted = span != null && "extend.MapEvent.post".equals(span.getName());
            boolean storage = false;
            while (span != null && !span.getName().equals("extend.Put.process")) {
                storage |= span.getName().equals("Put.process");
                span = spans.get(span.getParentSpanId());
            }
            if (untraced && expected.equals(seen) && posted && storage && span != null &&
                    span.getParentSpanId().equals("0000000000000002")) {
                return;
            }
            if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(10)) {
                throw new AssertionError("parents " + seen + ", untraced " + untraced
                        + ", event " + posted + ", storage " + storage + ", put " + (span != null));
            }
            Thread.sleep(20);
        }
    }
}
