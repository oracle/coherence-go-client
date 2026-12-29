/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package grpc.client.interop;

import com.tangosol.io.Evolvable;
import com.tangosol.io.SimpleEvolvable;
import com.tangosol.io.pof.EvolvableHolder;
import com.tangosol.io.pof.EvolvableObject;
import com.tangosol.io.pof.PofReader;
import com.tangosol.io.pof.PofWriter;
import com.tangosol.io.pof.PortableTypeSerializer;
import com.tangosol.io.pof.SimplePofContext;
import com.tangosol.util.Binary;
import com.tangosol.util.ExternalizableHelper;

import java.io.IOException;
import java.util.HexFormat;
import java.util.Objects;

/** Two independent Java schemas. Type ID order deliberately differs from inheritance order. */
public final class HierarchyFixtures {
    static final int PERSON = 10110, REGION = 10105, EMPLOYEE = 10101;

    public static class OldPerson implements EvolvableObject {
        final Evolvable base = new SimpleEvolvable(1);
        final EvolvableHolder holder = new EvolvableHolder();
        String name;

        public EvolvableHolder getEvolvableHolder() { return holder; }
        public Evolvable getEvolvable(int id) { return id == PERSON ? base : holder.get(id); }

        public void writeExternal(PofWriter out) throws IOException {
            if (out.getUserTypeId() == PERSON) out.writeString(0, name);
        }

        public void readExternal(PofReader in) throws IOException {
            if (in.getUserTypeId() == PERSON) name = in.readString(0);
        }
    }

    public static final class OldEmployee extends OldPerson {
        final Evolvable leaf = new SimpleEvolvable(2);
        long balance;

        public Evolvable getEvolvable(int id) { return id == EMPLOYEE ? leaf : super.getEvolvable(id); }

        public void writeExternal(PofWriter out) throws IOException {
            if (out.getUserTypeId() == EMPLOYEE) out.writeLong(0, balance);
            else super.writeExternal(out);
        }

        public void readExternal(PofReader in) throws IOException {
            if (in.getUserTypeId() == EMPLOYEE) balance = in.readLong(0);
            else super.readExternal(in);
        }
    }

    public static class Person implements EvolvableObject {
        final Evolvable base = new SimpleEvolvable(3);
        final EvolvableHolder holder = new EvolvableHolder();
        String name;
        boolean active;

        public EvolvableHolder getEvolvableHolder() { return holder; }
        public Evolvable getEvolvable(int id) { return id == PERSON ? base : holder.get(id); }

        public void writeExternal(PofWriter out) throws IOException {
            if (out.getUserTypeId() == PERSON) {
                out.writeString(0, name);
                out.writeBoolean(4, active);
            }
        }

        public void readExternal(PofReader in) throws IOException {
            if (in.getUserTypeId() == PERSON) {
                name = in.readString(0);
                active = in.readBoolean(4);
            }
        }
    }

    public static class Region extends Person {
        final Evolvable middle = new SimpleEvolvable(1);
        String city;

        public Evolvable getEvolvable(int id) { return id == REGION ? middle : super.getEvolvable(id); }

        public void writeExternal(PofWriter out) throws IOException {
            if (out.getUserTypeId() == REGION) out.writeString(0, city);
            else super.writeExternal(out);
        }

        public void readExternal(PofReader in) throws IOException {
            if (in.getUserTypeId() == REGION) city = in.readString(0);
            else super.readExternal(in);
        }
    }

    public static final class Employee extends Region {
        final Evolvable leaf = new SimpleEvolvable(5);
        long balance;
        Long bonus;

        public Evolvable getEvolvable(int id) { return id == EMPLOYEE ? leaf : super.getEvolvable(id); }

        public void writeExternal(PofWriter out) throws IOException {
            if (out.getUserTypeId() == EMPLOYEE) {
                out.writeLong(0, balance);
                out.writeObject(2, bonus);
            } else super.writeExternal(out);
        }

        public void readExternal(PofReader in) throws IOException {
            if (in.getUserTypeId() == EMPLOYEE) {
                balance = in.readLong(0);
                bonus = in.readObject(2);
            } else super.readExternal(in);
        }
    }

    static <T> void bind(SimplePofContext context, int id, Class<T> cls) {
        context.registerUserType(id, cls, new PortableTypeSerializer<>(id, cls));
    }

    static void check(boolean ok) {
        if (!ok) throw new AssertionError("Unexpected inherited POF data");
    }

    public static void main(String[] edits) {
        var old = new SimplePofContext();
        bind(old, PERSON, OldPerson.class);
        bind(old, EMPLOYEE, OldEmployee.class);
        var current = new SimplePofContext();
        bind(current, PERSON, Person.class);
        bind(current, REGION, Region.class);
        bind(current, EMPLOYEE, Employee.class);
        var hex = HexFormat.of();
        if (edits.length != 0) {
            check(edits.length == 3);
            // Python old reader edited both known levels of a new record.
            var first = new Binary(hex.parseHex(edits[0]));
            Employee back = ExternalizableHelper.fromBinary(first, current);
            check("Grace".equals(back.name) && back.active && back.balance == 43 && back.bonus == 1L
                    && "London".equals(back.city) && back.leaf.getDataVersion() == 5
                    && back.middle.getDataVersion() == 1 && back.base.getDataVersion() == 3);
            // Python new reader upgraded an old record. Edit again as an old Java reader.
            var second = new Binary(hex.parseHex(edits[1]));
            OldEmployee prior = ExternalizableHelper.fromBinary(second, old);
            check("Lin".equals(prior.name) && prior.balance == 0 && prior.leaf.getDataVersion() == 5
                    && prior.base.getDataVersion() == 3 && prior.holder.get(REGION).getDataVersion() == 1);
            prior.balance = 7;
            var third = ExternalizableHelper.toBinary(prior, old);
            check(third.equals(new Binary(hex.parseHex(edits[2]))));
            Employee upgraded = ExternalizableHelper.fromBinary(third, current);
            check("Paris".equals(upgraded.city) && upgraded.active && upgraded.balance == 7
                    && Objects.equals(0L, upgraded.bonus));
            return;
        }

        var original = new OldEmployee();
        original.name = "Ada";
        original.balance = 1;
        var employee = new Employee();
        employee.name = "Ada";
        employee.active = true;
        employee.city = "London";
        employee.balance = 42;
        employee.bonus = 1L;
        emit("base", new Person(), current);
        emit("old", original, old);
        emit("new", employee, current);
        emit("defaults", new Employee(), current);
        OldEmployee prior = ExternalizableHelper.fromBinary(ExternalizableHelper.toBinary(employee, current), old);
        prior.name = "Grace";
        prior.balance = 43;
        emit("oldEdit", prior, old);
        Employee upgrade = ExternalizableHelper.fromBinary(ExternalizableHelper.toBinary(original, old), current);
        upgrade.name = "Lin";
        upgrade.balance = 0;
        upgrade.bonus = 0L;
        upgrade.city = "Paris";
        upgrade.active = true;
        emit("upgrade", upgrade, current);
        upgrade.balance = 7;
        emit("secondEdit", upgrade, current);
    }

    static void emit(String name, Object value, SimplePofContext context) {
        var bin = ExternalizableHelper.toBinary(value, context);
        Object back = ExternalizableHelper.fromBinary(bin, context);
        check(bin.equals(ExternalizableHelper.toBinary(back, context)));
        System.out.println(name + " " + HexFormat.of().formatHex(bin.toByteArray()));
    }
}
