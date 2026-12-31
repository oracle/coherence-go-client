# Reading composite processor results

For a built-in chain created with AndThen, each executed child contributes
one result in order. A nested chain contributes its own array. Priority
preserves that shape. A skipped condition may return null and individual
steps can return null as well. A bulk call can omit a key altogether.

The client checks each reported composite before returning it, even when
the destination is an interface, a fixed Go array or a raw POF value.
A scalar, missing array or wrong number of results fails the call.
Custom processors retain their own result conventions.

On streamed calls, earlier valid rows can precede the error. The key and
value for the failing row are withheld. A processor may already have changed
storage. Reconcile the affected entries before deciding how to proceed.
The client does not replay the operation.
