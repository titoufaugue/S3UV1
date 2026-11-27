# Lab Hop - Bronze to silver

Run locally with Docker (Hop Web 2.19.0), DATA_ROOT = ${PROJECT_HOME}/data.

## Why does `Unique rows` need a `Sort rows` before it? What does Spark do instead?
`Unique rows` streams the rows and only compares each row with the previous one, so duplicates are
removed only when they are adjacent: the input must be sorted on `order_id`. The secondary sort on
`ordered_at` descending makes the first row of each key the most recent one, which is the row kept.
Spark shuffles instead: `Window.partitionBy("order_id")` moves all the rows of a key to the same
partition, then `row_number()` ranks them inside each group, with no global sort.

## Compare the users pipeline with the `stg_users` DataFrame of the Spark lab
Same rules: trim, upper `sex`, lower email, rename `uuid`/`mail`, split the address.
- Hop is visual and declarative (one configured transform per step); Spark is code, easier to review
  and unit test, while the Hop `.hpl` is XML.
- Hop splits the address with one regex with an optional group, so the city is NULL for military
  addresses; Spark needs `split` + several `regexp_extract` and a fix for the empty string returned on
  no match.
- Hop routes invalid rows to a quarantine file (`Filter rows` false branch); the Spark notebook did not.
- Hop runs on one local engine, streaming row by row; Spark distributes the work on a cluster.
