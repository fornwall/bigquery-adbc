//! The `CREATE OR REPLACE TABLE` DDL an atomic replace renders.

use super::*;

/// The atomic replace renders every schema property the ingest's schema conversion can produce,
/// in the GoogleSQL spellings BigQuery reports back. A dropped property would make every later
/// run replace the table again; a wrong one is DDL BigQuery refuses.
#[test]
fn replace_ddl_renders_every_schema_property() {
    let schema = table_schema([
        field_mode("id", "INTEGER", "REQUIRED"),
        field_mode("name", "STRING", "NULLABLE"),
        TableFieldSchema {
            max_length: 64,
            ..field_mode("label", "STRING", "NULLABLE")
        },
        decimal(field_mode("price", "NUMERIC", "NULLABLE"), 10, 2),
        decimal(field_mode("huge", "BIGNUMERIC", "REQUIRED"), 75, 38),
        // The conversion leaves the parameters off the widest BIGNUMERIC, which is the only
        // spelling whose column accepts every `i256` a BIGNUMERIC read hands back.
        field_mode("widest", "BIGNUMERIC", "REQUIRED"),
        field_mode("tags", "STRING", "REPEATED"),
        record(
            "customer",
            "RECORD",
            [
                field_mode("first", "STRING", "REQUIRED"),
                field_mode("age", "INTEGER", "NULLABLE"),
            ],
        ),
        TableFieldSchema {
            mode: "REPEATED".to_owned(),
            ..record("visits", "RECORD", [field_mode("at", "TIMESTAMP", "REQUIRED")])
        },
        TableFieldSchema {
            mode: "REPEATED".to_owned(),
            ..range("windows", "DATETIME")
        },
        // A GoogleSQL reserved word is only an identifier inside backticks.
        field_mode("select", "BOOLEAN", "NULLABLE"),
    ]);

    assert_eq!(
        create_or_replace_table_ddl("`p.d.t`", &schema),
        "CREATE OR REPLACE TABLE `p.d.t` (\
         `id` INT64 NOT NULL, \
         `name` STRING, \
         `label` STRING(64), \
         `price` NUMERIC(10, 2), \
         `huge` BIGNUMERIC(75, 38) NOT NULL, \
         `widest` BIGNUMERIC NOT NULL, \
         `tags` ARRAY<STRING>, \
         `customer` STRUCT<`first` STRING NOT NULL, `age` INT64>, \
         `visits` ARRAY<STRUCT<`at` TIMESTAMP NOT NULL>>, \
         `windows` ARRAY<RANGE<DATETIME>>, \
         `select` BOOL)"
    );
}
