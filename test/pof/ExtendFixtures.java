/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.pof.ConfigurablePofContext;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.extractor.ConditionalExtractor;
import com.tangosol.util.extractor.IdentityExtractor;
import com.tangosol.util.extractor.UniversalExtractor;
import com.tangosol.util.filter.AlwaysFilter;
import com.tangosol.util.filter.CacheEventFilter;
import com.tangosol.util.filter.GreaterFilter;
import com.tangosol.util.filter.MapEventFilter;
import com.tangosol.util.filter.MapEventTransformerFilter;
import com.tangosol.util.filter.PriorityFilter;
import com.tangosol.util.filter.ValueChangeEventFilter;
import com.tangosol.util.processor.ExtractorProcessor;
import com.tangosol.util.processor.PriorityProcessor;
import com.tangosol.util.transformer.SemiLiteEventTransformer;

import java.util.HexFormat;

@SuppressWarnings({"unchecked", "rawtypes"})
public class ExtendFixtures {
    private static final ConfigurablePofContext POF = new ConfigurablePofContext("coherence-pof-config.xml");

    private static void emit(String name, Object obj) {
        var bytes = ExternalizableHelper.toBinary(obj, POF);
        var decoded = ExternalizableHelper.fromBinary(bytes, POF);
        if (!ExternalizableHelper.toBinary(decoded, POF).equals(bytes)) throw new AssertionError(name);
        System.out.println(name + " " + HexFormat.of().formatHex(bytes.toByteArray()));
    }

    public static void main(String... args) {
        var id = IdentityExtractor.INSTANCE;
        var gt = new GreaterFilter(id, 10);
        var event = new MapEventFilter(7, AlwaysFilter.INSTANCE);
        emit("change", new ValueChangeEventFilter(id));
        emit("length", new ValueChangeEventFilter(new UniversalExtractor("length()")));
        emit("natural", new CacheEventFilter(7, AlwaysFilter.INSTANCE, CacheEventFilter.E_NATURAL));
        emit("synthetic", new CacheEventFilter(4, gt, CacheEventFilter.E_SYNTHETIC));
        emit("semi", new MapEventTransformerFilter(event, SemiLiteEventTransformer.INSTANCE));
        for (boolean f : new boolean[]{false, true}) {
            emit("conditional-" + f, new ConditionalExtractor(gt, id, f));
        }
        var filter = new PriorityFilter(gt);
        var processor = new PriorityProcessor(new ExtractorProcessor(id));
        emit("filter", filter);
        emit("processor", processor);
        for (var task : new com.tangosol.net.AbstractPriorityTask[]{filter, processor}) {
            task.setSchedulingPriority(1);
            task.setRequestTimeoutMillis(2000);
            task.setExecutionTimeoutMillis(-1);
        }
        emit("scheduled-filter", filter);
        emit("scheduled-processor", processor);
    }
}
