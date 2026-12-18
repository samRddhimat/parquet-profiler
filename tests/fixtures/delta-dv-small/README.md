A tiny Delta Lake table with a deletion vector, written by Databricks Runtime (Spark):
10 rows (`value` 0..9), then `DELETE WHERE value IN (0, 9)` stored as a deletion vector.

Copied unchanged from the delta-rs project
(https://github.com/delta-io/delta-rs, `crates/test/tests/data/table-with-dv-small`),
Apache License 2.0. Used only by the tests.
