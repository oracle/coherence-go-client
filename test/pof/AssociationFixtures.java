/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.pof.ConfigurablePofContext;
import com.tangosol.io.pof.PofReader;
import com.tangosol.io.pof.PofWriter;
import com.tangosol.io.pof.PortableObject;
import com.tangosol.net.cache.KeyAssociation;
import com.tangosol.net.partition.KeyPartitioningStrategy.PartitionAwareKey;
import com.tangosol.util.ExternalizableHelper;
import com.tangosol.util.extractor.IdentityExtractor;
import com.tangosol.util.filter.AlwaysFilter;
import com.tangosol.util.filter.GreaterFilter;
import com.tangosol.util.filter.KeyAssociatedFilter;

import java.io.IOException;
import java.util.HexFormat;
import java.util.Objects;

/** Generate outermost query controls with boxed and portable anchors. */
@SuppressWarnings({"unchecked", "rawtypes"})
public final class AssociationFixtures {
    public static final class Child implements PortableObject, KeyAssociation<String> {
        private String parent;
        private long id;

        public Child() {}
        public Child(String parent, long id) { this.parent = parent; this.id = id; }
        public String getAssociatedKey() { return parent; }
        public void readExternal(PofReader in) throws IOException {
            parent = in.readString(0);
            id = in.readLong(1);
        }
        public void writeExternal(PofWriter out) throws IOException {
            out.writeString(0, parent);
            out.writeLong(1, id);
        }
        public boolean equals(Object o) {
            return o instanceof Child other && id == other.id && parent.equals(other.parent);
        }
        public int hashCode() { return Objects.hash(parent, id); }
    }

    public static final class Routed implements PortableObject, PartitionAwareKey {
        private int partition;
        private long id;

        public Routed() {}
        public Routed(int partition, long id) { this.partition = partition; this.id = id; }
        public int getPartitionId() { return partition; }
        public void readExternal(PofReader in) throws IOException {
            partition = in.readInt(0);
            id = in.readLong(1);
        }
        public void writeExternal(PofWriter out) throws IOException {
            out.writeInt(0, partition);
            out.writeLong(1, id);
        }
        public boolean equals(Object o) {
            return o instanceof Routed other && id == other.id && partition == other.partition;
        }
        public int hashCode() { return Objects.hash(partition, id); }
    }

    public static void main(String[] args) {
        var pof = new ConfigurablePofContext("tests/fixtures/pof/association-pof-config.xml");
        for (Object key : new Object[]{"anchor", false, 0, 1, 1L, new Child("anchor", 9007199254740993L),
                                      new Routed(17, 9007199254740993L)}) {
            var filter = new KeyAssociatedFilter(new GreaterFilter(IdentityExtractor.INSTANCE, 10), key);
            var binary = ExternalizableHelper.toBinary(filter, pof);
            KeyAssociatedFilter copy = ExternalizableHelper.fromBinary(binary, pof);
            if (!copy.getHostKey().equals(key) || !copy.getFilter().equals(filter.getFilter())
                    || !binary.equals(ExternalizableHelper.toBinary(copy, pof))) {
                throw new AssertionError(key);
            }
            String name = key.getClass().getSimpleName() + (key instanceof Integer ? key : "");
            System.out.println(name + " " + HexFormat.of().formatHex(binary.toByteArray()));
        }
    }
}
