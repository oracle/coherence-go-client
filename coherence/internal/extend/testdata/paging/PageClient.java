/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.net.CacheFactory;
import com.tangosol.net.CacheService;
import com.tangosol.net.NamedCache;
import com.tangosol.util.comparator.InverseComparator;
import com.tangosol.util.comparator.SafeComparator;
import com.tangosol.util.filter.AlwaysFilter;
import com.tangosol.util.filter.LimitFilter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

// An independent Java Extend client against the same proxy and data as Go.
public final class PageClient {
    public static void main(String[] args) {
        try {
            NamedCache<String, Integer> cache = CacheFactory.getCache("pager");
            if (!CacheService.TYPE_REMOTE.equals(cache.getCacheService().getInfo().getServiceType())) {
                throw new AssertionError("expected a remote cache");
            }
            var keys = new HashSet<String>();
            var limit = new LimitFilter<Integer>(AlwaysFilter.INSTANCE, 2);
            for (int i = 0; i < 4; ++i) {
                var page = cache.keySet(limit);
                if (page.size() != 2 || !(limit.getCookie() instanceof Object[])
                        || limit.getTopAnchor() != null || limit.getBottomAnchor() != null) {
                    throw new AssertionError("key page " + i + ": " + page);
                }
                keys.addAll(page);
                limit.nextPage();
            }
            if (!keys.equals(Set.of("a", "b", "c", "d", "e", "one", "last", "null"))) {
                throw new AssertionError(keys);
            }
            ordered(cache, new SafeComparator<>(), Arrays.asList(null, 1, 2, 2, 2, 3, 4, 43));
            ordered(cache, new InverseComparator<>(), Arrays.asList(43, 4, 3, 2, 2, 2, 1, null));
            System.out.println("VERIFIED RemoteCache keys, filter cookie and both rank directions");
        } finally {
            CacheFactory.shutdown();
        }
    }

    private static void ordered(NamedCache<String, Integer> cache, Comparator<Integer> order,
                                List<Integer> expected) {
        var limit = new LimitFilter<Integer>(AlwaysFilter.INSTANCE, 3);
        for (int i = 0; i < 3; ++i) {
            var values = new ArrayList<Integer>();
            for (var entry : cache.entrySet(limit, order)) {
                values.add(entry.getValue());
            }
            if (!values.equals(expected.subList(3 * i, Math.min(3 * (i + 1), 8)))) {
                throw new AssertionError("ordered page " + i + ": " + values);
            }
            limit.nextPage();
        }
    }
}
