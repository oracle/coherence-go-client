/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.io.pof.schema.annotation.Portable;
import com.tangosol.io.pof.schema.annotation.PortableType;

@PortableType(id = 8103, version = 5)
public class Parcel extends Tracked {
    @Portable(since = 2) public int weight;
    @Portable public boolean insured;
    @Portable(since = 5) public Destination destination;
}
