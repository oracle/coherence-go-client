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
