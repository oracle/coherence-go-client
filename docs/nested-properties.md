# Updating a named property

Use `processors.Increment("child.n", int32(1))` to read and update the
nested field n on child. Multiply and Update use the same dotted path
syntax. Each parent must already exist and be accessible to the server.
An empty segment is invalid. The client never creates missing parents or
retries a failed processor. A true final arithmetic argument requests the
previous value. An empty name on Increment or Multiply still addresses
the entire numeric entry.

For a map with a single key named `child.n`, use IncrementLiteral,
MultiplyLiteral or UpdateLiteral. For example, if the nested value is 2
and the literal value is 8, Increment on the path produces 3 and leaves
8 untouched. IncrementLiteral produces 9 and leaves the nested field
untouched. Use a nonempty property name without parentheses or commas.

Earlier JSON arithmetic could read the nested value and write a literal
dotted key. Earlier JSON Update could also write a literal dotted key.
Review callers and any existing maps before migrating. Use UpdateLiteral
to retain that single-name behavior. Indexed POF updates still use
NewPofUpdater. Server-side property access requires a suitable object or
map and serializer on the service.

## JavaBean manipulators

For a Java class with getChild(), getScore() and setScore(), use
`processors.IncrementWith(processors.PropertyManipulator{Name: "Child.Score"}, int32(1))`.
The same path works with MultiplyWith. The processor follows getChild()
and updates Score on that child. UseIsPrefix changes only the final getter
to isScore(). A true post-operation flag requests the earlier value.

Use property suffixes without whitespace, parentheses or commas. Empty
names and empty segments are invalid. Each parent must exist and the
service must permit the selected accessors. For a map key containing a
dot use the literal helpers above.
