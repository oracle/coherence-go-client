/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.io.pof.PofReader;
import com.tangosol.io.pof.PofWriter;
import com.tangosol.io.pof.PortableObject;
import com.tangosol.net.CacheFactory;
import com.tangosol.net.DefaultCacheServer;
import com.tangosol.net.NamedCache;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.IOException;
import java.util.Objects;

public final class Peer {
    public static final class Key implements PortableObject {
        private String tenant;
        private long id;

        public Key() {}
        Key(String tenant, long id) { this.tenant = tenant; this.id = id; }

        public void readExternal(PofReader in) throws IOException {
            tenant = in.readString(0);
            id = in.readLong(1);
        }

        public void writeExternal(PofWriter out) throws IOException {
            out.writeString(0, tenant);
            out.writeLong(1, id);
        }

        public int hashCode() { return Objects.hash(tenant, id); }
        public boolean equals(Object obj) {
            return obj instanceof Key other && id == other.id && Objects.equals(tenant, other.tenant);
        }
    }

    public static void main(String[] args) throws Exception {
        try {
            new DefaultCacheServer(CacheFactory.getConfigurableCacheFactory()).startServices();
            NamedCache<Object, Object> cache = CacheFactory.getCache("parcels");
            var key = new Key("shipment", 9000000001L);
            var parcel = new Parcel();
            parcel.name = "original";
            parcel.number = 9000000001L;
            parcel.department = "engineering";
            parcel.tracking = "AB-42";
            parcel.weight = 12;
            parcel.insured = true;
            parcel.destination = new Destination("Zürich");
            cache.put(key, parcel);
            cache.put("nullable", null);
            cache.put("zero", 0);
            System.out.println("READY");
            var commands = new BufferedReader(new InputStreamReader(System.in));
            String expected = commands.readLine();
            if (!"updated".equals(expected) && !"classic".equals(expected)) {
                throw new AssertionError("No verification request");
            }
            var result = (Parcel) cache.get(key);
            if (!expected.equals(result.name) || result.weight != 29
                    || result.number != parcel.number || !result.insured
                    || !"engineering".equals(result.department) || !"AB-42".equals(result.tracking)
                    || !parcel.destination.equals(result.destination) || cache.size() != 4
                    || cache.containsKey("nullable") || !Integer.valueOf(0).equals(cache.get("zero"))
                    || !cache.containsKey("go-null") || cache.get("go-null") != null
                    || !"survived".equals(cache.get("written"))) {
                throw new AssertionError("Independent storage readback failed");
            }
            System.out.println("VERIFIED");
        } finally {
            CacheFactory.shutdown();
        }
    }
}
