# Aggregate reply validation

A composite has one position per child in request order. A nullable result
such as an empty minimum still occupies one position. Priority preserves
the wrapped contract. GroupBy applies it to each group. GroupByMulti
requires one label component per extractor and permits null components.
TopValues and TopValuesBy may return fewer rows than requested.

Group and reducer replies require a map, including an explicit entries array
in JSON. An empty array is valid. A JSON row can omit a nullable label or
value. Reducers may omit missing keys from a selection. Malformed replies
fail the entire aggregate and leave the session usable.
