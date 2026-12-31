# JSON control validation

The cache client checks serialized controls before dispatch. A non-nil Go
object can marshal to JSON null. A required selector, extractor or processor
step must still be a control object with a nonempty `@class`. The client
validates known nested positions, including priority and composite children,
up to 64 levels and 65,536 controls. Custom classes keep their own fields.

Application operands are data. A conditional put can still store a null,
zero, false or empty value. An intentionally omitted read predicate still
matches all entries. To select every entry for a mutation use
`filters.Always()`. A response error after dispatch does not guarantee that
an earlier step was rolled back. Never replay a failed mutation automatically.

Numeric processors require a JSON number or an object with a nonempty `@class`
for the increment or multiplier. Zero and tagged numeric values retain their
exact JSON representation. The server determines whether a registered alias
is numeric; the client does not inspect its application fields. An omitted or
null manipulator still selects the whole numeric value.

`CompositeUpdater` requires an extractor and an updater and can serve as an
updater or numeric manipulator. It cannot serve as an extractor. A JavaBean
`PropertyManipulator` is a manipulator only. These children use the same
validation depth and count budget as the enclosing processor. An omitted or
null `UpdaterProcessor` updater still replaces the whole entry; its value may
be null. Method invocation requires a nonempty method name. Arguments may be
omitted, null or an array, and individual arguments remain application data.
Server method-access policy still applies; these JSON checks do not enable
method invocation on a deployment that refuses it or add POF support.

The live operation controls compare numeric zero and literal-property updates
with independent raw v0 reads on both storage formats. JSON whole-entry
updater controls retain omitted/null updaters and mapped null values, including
an absent target. Malformed controls and method argument shapes stay in
scripted no-dispatch tests; the live suite sends only supported valid controls.
