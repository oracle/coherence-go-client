/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.pof.PofReader;
import com.tangosol.io.pof.PofWriter;
import com.tangosol.io.pof.PortableObject;
import com.tangosol.io.pof.PortableObjectSerializer;
import com.tangosol.io.pof.SimplePofContext;
import com.tangosol.util.Binary;
import com.tangosol.util.ExternalizableHelper;
import java.io.IOException;
import java.util.HexFormat;

/** Verify aliasing and cycles independently of any client registry. */
public class ReferenceFixtures {
    public static class Node implements PortableObject {
        String name;
        Node left;
        Node right;

        public Node() {}
        Node(String name) { this.name = name; }

        public void readExternal(PofReader in) throws IOException {
            name = in.readString(0);
            left = in.readObject(1);
            right = in.readObject(2);
        }

        public void writeExternal(PofWriter out) throws IOException {
            out.writeString(0, name);
            out.writeObject(1, left);
            out.writeObject(2, right);
        }
    }

    public static void main(String[] args) {
        var ctx = new SimplePofContext();
        ctx.setReferenceEnabled(true);
        ctx.registerUserType(10020, Node.class, new PortableObjectSerializer(10020));
        for (String kind : new String[]{"shared", "distinct", "self", "back"}) {
            var root = new Node("root");
            root.left = new Node("child");
            root.right = root.left;
            if (kind.equals("distinct")) root.right = new Node("child");
            if (kind.equals("self")) root.left = root;
            if (kind.equals("back")) root.left.right = root;
            Binary frame = ExternalizableHelper.toBinary(root, ctx);
            Node copy = ExternalizableHelper.fromBinary(frame, ctx);
            if (copy.left == null || copy.right == null
                    || (copy.left == copy.right) != (root.left == root.right)
                    || (copy.left == copy) != (root.left == root)
                    || (copy.left.right == copy) != (root.left.right == root)
                    || !frame.equals(ExternalizableHelper.toBinary(copy, ctx))) {
                throw new AssertionError(kind);
            }
            System.out.println(kind + " " + HexFormat.of().formatHex(frame.toByteArray()));
        }
    }
}
