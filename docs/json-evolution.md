# Opt-in JSON value evolution

`coherence/jsonvalue` helps an application value retain JSON members that its
current Go schema does not read. It works through explicit `MarshalJSON` and
`UnmarshalJSON` hooks. Ordinary session serialization, JSON controls, aggregate
results and cache-key identity rules retain their existing behavior.

The value carries a `jsonvalue.State` field tagged `json:"-"`. Its read hook calls
`CaptureObject` with the original JSON and the complete set of member names owned
by that schema, then decodes a method-free shadow type. Install the decoded value
and state only after both operations succeed. The write hook encodes the shadow
type once and passes those final bytes to `MergeForMarshal`. The helpers do not call
application hooks themselves.

```go
type Person struct {
    Name   string          `json:"name"`
    Note   *string         `json:"note,omitempty"`
    Future jsonvalue.State `json:"-"`
}

func personFields() []string { return []string{"name", "note"} }

func (p *Person) UnmarshalJSON(raw []byte) error {
    state, err := jsonvalue.CaptureObject(raw, personFields(), jsonvalue.Limits{})
    if err != nil { return err }
    type plain Person
    var next plain
    if err := json.Unmarshal(raw, &next); err != nil { return err }
    next.Future = state
    *p = Person(next)
    return nil
}

func (p Person) MarshalJSON() ([]byte, error) {
    type plain Person
    known, err := json.Marshal(plain(p))
    if err != nil { return nil, err }
    return jsonvalue.MergeForMarshal(known, personFields(), p.Future, jsonvalue.Limits{})
}
```

The [executable example](../coherence/jsonvalue/example_test.go) also includes
nested opted-in values. A value read through `NamedMap[string, Person]` keeps its
state when copied and edited. A newly constructed value has zero state. Replacing
an old value with a fresh struct deliberately discards its unread fields.

## Ownership and nulls

Declare every owned member, including ones absent from a particular response or
omitted by `omitempty`. An omitted owned member is removed from the rewrite; the
helper does not resurrect its old value. An explicitly emitted null stays null.
An unread absent member remains absent; an unread null remains present-null.
Ordinary pointer fields still cannot distinguish an absent known member from a
known null. Use an application presence-aware type when that distinction matters.

State is bound to the exact set of owned names, independent of declaration order.
Using it with a changed schema fails with `ErrSchema`. Decode the original value
again with the new schema instead. Final encoder output containing undeclared
members also fails. Empty ownership is supported; the encoder then supplies `{}`.

Duplicate decoded member names are rejected at every object depth, including
escaped equivalents. Unpaired UTF-16 surrogate escapes in member names are
rejected at every depth: replacing them with U+FFFD would lose name identity.
Valid surrogate pairs and literal or escaped U+FFFD remain valid names. Owned
names must be distinct under Unicode simple folding,
consistent with `encoding/json` case matching. An incoming case variant of an
owned name is rejected rather than retained as a second spelling. Unrelated,
unowned names that differ by case remain distinct. Inputs must be UTF-8 JSON
objects, not scalars, arrays or null.

## Nested data, numbers and metadata

An unread subtree is retained as raw JSON. A known nested object or known array
element needs its own opt-in state and hooks to retain its unread members. A
parent's state cannot repair data already discarded by a plain child decoder.
State travels with each nested value when array elements are reordered.

`CaptureObject` and `MergeObject` operate on raw JSON. Unread tokens retain integer precision, decimal spelling, exponents and
escaped characters without conversion to `float64`. Known members follow the
application's encoder and decoder; use concrete numeric fields or a decoder with
`UseNumber` where appropriate. `WithJSONNumbers` alone is not field retention.

The helpers do not interpret aliases, versions, arithmetic wrappers or controls.
They preserve original outer member positions: owned members are replaced in
place or removed, unread members retain their positions, and newly introduced
owned members append in encoder order. Raw member names and unread values remain
unchanged, including escaped character tokens and leading `@class`/`@version`
members. Whitespace around the outer members is normalized; complete byte identity
is not promised. No Java alias or server capability is registered by these helpers.

Use `MergeForMarshal`, not raw `MergeObject`, inside a `MarshalJSON` hook. The
enclosing `encoding/json.Marshal` can normalize whitespace and escapes even in
the bytes returned by a hook. In particular, it rewrites literal `<`, `>` and
`&`, and U+2028/U+2029, as Unicode escapes. Java's untyped JSON reader can treat
a single Unicode-escaped character as a `Character` rather than a `String`.
`MergeForMarshal` therefore rejects retained value-string tokens containing
exactly one of these literal characters with an error matching `ErrEncoding`.
It checks nested unread arrays and objects too, before a session can dispatch
the value. Already Unicode-escaped character tokens, multi-character strings,
member names and application-owned values keep their existing behavior. It
does not interpret aliases or change the ordinary serializer. Raw `MergeObject`
continues to retain these tokens for callers that own the enclosing encoding.

The existing session JSON decoder handles a root null before invoking application
hooks and unwraps root `math.BigInt`/`math.BigDec` results. This helper targets
application objects, not those root scalar envelopes. Cache `Lookup` keeps missing
entries distinct from mapped null values independently of object evolution.

Retention starts with the bytes received. A server or application decoder may
already have omitted or normalized fields. In particular, stock Java JSON can
omit object members whose value is null while retaining array nulls. The helper
cannot reconstruct those missing members. Raw explicit-null retention and Java
storage round-tripping are separate assertions; this API makes no new promise
about conversion between JSON and POF or about unqualified aliases.

## Resource limits and ownership

`Limits{}` selects `DefaultLimits()`: 1 MiB, 64 nested container levels (the root
object counts as one), and 65,536 total object members plus array elements. Each
zero field uses its default; a negative field fails. `MaxBytes` bounds each raw
input, the encoded ownership schema and the merged output. `MaxItems` bounds the
ownership set and the cumulative JSON item count. Limits apply across all depths,
not independently to each nested object. The final merge charges both current
known data and retained unknown data, and accepts tighter limits only if that
result fits.

Capture validates the entire object and ownership schema before copying retained
data. State stores detached raw keys, unknown values and original member positions;
old owned values are not retained. Its internal immutable storage is not exposed.
Copying state does not let one record mutate another. Merge returns newly owned
bytes. As with other Go byte/slice APIs, callers must not mutate arguments
concurrently with a call. Errors can be checked with `errors.Is` against
`ErrInvalid`, `ErrLimit` and `ErrSchema`.

This is a value helper. It does not relax the client's existing key comparability,
round-trip identity, numeric precision, membership or duplicate checks. Do not
infer key compatibility from a successful value round-trip.

## Interoperability regression

The conformance job runs `test/pof/json_evolution.py` separately for both
protocols, with JSON clients and both Java and POF storage. Its scoped Java DTO
has an exact test alias and POF ID; the shared storage/proxy fixture is unchanged.
The old Go model edits only its name and child name. Independent raw v0 reads
compare every received future field, and Java reads the newer model and checks
its exact wide integer, decimal and Character types. Copied state is also used
for bulk writes. Initial Java object-null omission is witnessed, not repaired.
The enclosing-encoder incompatibility and invalid member-name cases are local
regressions, rejected before a public write dispatch.
