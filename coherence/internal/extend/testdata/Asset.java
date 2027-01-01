/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package sample;

import com.tangosol.io.pof.schema.annotation.Portable;
import com.tangosol.io.pof.schema.annotation.PortableType;

@PortableType(id = 8101, version = 3)
public class Asset {
    @Portable(since = 1) public String name;
    @Portable public long number;
    @Portable(since = 3) public String department;
}
