/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

using Tangosol.IO.Pof;
using Tangosol.Net;
using Tangosol.Run.Xml;

// Use the classic API with the older generated .NET model. The Java peer
// performs the final independent read of the fields unknown to both clients.
var port = ushort.Parse(args.Single());
using var config = new StringReader($"""
    <cache-config xmlns="http://schemas.tangosol.com/cache">
      <caching-scheme-mapping>
        <cache-mapping><cache-name>*</cache-name><scheme-name>remote</scheme-name></cache-mapping>
      </caching-scheme-mapping>
      <caching-schemes>
        <remote-cache-scheme>
          <scheme-name>remote</scheme-name>
          <service-name>Extend</service-name>
          <initiator-config>
            <tcp-initiator>
              <remote-addresses>
                <socket-address><address>127.0.0.1</address><port>{port}</port></socket-address>
              </remote-addresses>
            </tcp-initiator>
            <connect-timeout>5s</connect-timeout>
          </initiator-config>
        </remote-cache-scheme>
      </caching-schemes>
    </cache-config>
    """);
using var pof = File.OpenText("testdata/classic/pof.xml");
ConfigurablePofContext.DefaultPofConfig = XmlHelper.LoadXml(pof);
CacheFactory.Configure(XmlHelper.LoadXml(config), null);
try
{
    using (var cache = CacheFactory.GetCache("shared-ops"))
    {
        var rows = cache.GetAll(new[] { "wide", "null", "missing" });
        if (rows.Count != 2 || rows["wide"] is not 9007199254740993L
                || !rows.Contains("null") || rows["null"] != null || rows.Contains("missing"))
            throw new InvalidDataException("Unexpected bulk membership, numeric width or null");
        cache["wide"] = 9007199254740995L;
    }
    var key = new Key { Tenant = "shipment", Id = 9000000001L };
    using (var cache = CacheFactory.GetCache("parcels"))
    {
        if (cache[key] is not Model.Parcel { Name: "updated", Weight: 29, Insured: true } parcel)
            throw new InvalidDataException("Missing Go edit");
        parcel.Name = "classic";
        cache[key] = parcel;
    }
    using var reopened = CacheFactory.GetCache("parcels");
    if (reopened[key] is not Model.Parcel { Name: "classic", Weight: 29 })
        throw new InvalidDataException("Release lost the classic edit");
}
finally
{
    CacheFactory.Shutdown();
}

public sealed class Key : IPortableObject
{
    public string Tenant { get; set; } = "";
    public long Id { get; set; }
    public void WriteExternal(IPofWriter writer)
    {
        writer.WriteString(0, Tenant);
        writer.WriteInt64(1, Id);
    }
    public void ReadExternal(IPofReader reader)
    {
        Tenant = reader.ReadString(0);
        Id = reader.ReadInt64(1);
    }
}
