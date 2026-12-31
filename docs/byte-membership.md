# Byte operands in membership predicates

Use `filters.In(extractors.Identity[byte](), []byte{0, 255})` for a JSON
integer in that set. In, ContainsAny and ContainsAll always send a list of
operands. An empty list stays empty. To compare individual binary values,
use a slice of binary values such as `[][]byte{{0, 255}}`. The inner slices
keep their ordinary JSON binary representation.

For POF, match the Java value type. For example, use int32 for Java Integer.
The JSON list rule does not introduce a POF binding for unsigned byte.
