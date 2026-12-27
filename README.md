# Delta Lake to Apache Iceberg v3 with Delta Kernel

Convert a local Delta Lake table to an **Apache Iceberg format v3** table using
[Delta Kernel](https://docs.delta.io/delta-kernel/) 4.5.0 and Iceberg's
[Delta lake module](https://github.com/apache/iceberg/blob/810f7d3acf6937e98ef406ea2845193fc19ca0c6/delta-lake/src/main/java/org/apache/iceberg/delta/BaseSnapshotDeltaLakeKernelTableAction.java).
The example runs on **JDK 17** with the included Gradle wrapper. It needs no Spark,
metastore, or separate Hadoop installation.

> [!NOTE]
> The Kernel action isn't in Iceberg 1.12.0. The build resolves Iceberg `1.13.0-SNAPSHOT`
> from Apache's snapshot repository and other libraries from Maven Central. The tested
> Iceberg revision is [`810f7d3`](https://github.com/apache/iceberg/commit/810f7d3acf6937e98ef406ea2845193fc19ca0c6).
> Snapshots can change, including the internal action API and fixture results.

## Try it with a sample table

```sh
./gradlew clean demo
```

The [demo](src/test/java/io/github/delta2iceberg/example/Demo.java) extracts the `snapshot-data1` fixture from
[delta-verification](https://github.com/vladislav-sidorovich/delta-verification). The fixture's
Delta log doesn't record a catalog namespace, so the demo uses its dataset path, `golden/snapshot-data1`.
The parent directory becomes the namespace (`golden`) and the last component becomes the table
name (`snapshot-data1`). Nested directories become additional namespace levels.

```text
Created Iceberg v3 table golden.snapshot-data1 at .../build/demo/warehouse/golden/snapshot-data1, imported 4 distinct Parquet files.
```

- `build/demo/snapshot-data1/` contains the Delta log and the original Parquet files.
- `build/demo/warehouse/golden/snapshot-data1/metadata/` contains the new Iceberg metadata and manifests.

The sample has two commits. The first adds 10 rows; the second appends 10 more.
The Iceberg tags `delta-version-0` and `delta-version-1` let you read each version.
`clean` removes the build directory, including both sides of this demo.

## Run it on your own table

Pass four arguments: the local Delta table directory **containing** `_delta_log`, a separate
Iceberg warehouse, the destination namespace, and the destination table name. For example,
these commands create `sales.customers` and `sales.orders` in the same warehouse:

```sh
./gradlew run --args='/data/delta/customers /data/iceberg sales customers'
./gradlew run --args='/data/delta/orders /data/iceberg sales orders'
```

The first table's metadata is under `/data/iceberg/sales/customers/metadata/`. Use dots to
separate namespace levels: `retail.sales` and `orders` map to `retail/sales/orders/`.
Each level and table name can contain letters, digits, `_`, `-`, and `+`. An existing
identifier is never overwritten. Choose another name or namespace to create a different table.

The Java API takes the same destination as an Iceberg `TableIdentifier`:

```java
DeltaToIceberg.snapshot(
        Path.of("/data/delta/customers"),
        Path.of("/data/iceberg"),
        TableIdentifier.of("sales", "customers"));
```

## How the conversion works

[DeltaToIceberg.java](src/main/java/io/github/delta2iceberg/example/DeltaToIceberg.java) uses a local `HadoopCatalog`.
Instead of the default provider, [KernelMigrationActions.java](src/main/java/org/apache/iceberg/delta/KernelMigrationActions.java)
creates `BaseSnapshotDeltaLakeKernelTableAction` directly. This small adapter lives in
Iceberg's Delta package because the action is package-private. The runtime uses
`delta-kernel-api` and `delta-kernel-defaults`, not Delta Standalone.

The action sets `format-version=3` when it creates the table. The application reloads the
committed table and checks its format version before reporting success. Version 3 is the
Iceberg **table format**, not the Delta commit number or the Iceberg library version.

> [!WARNING]
> This is a one-time snapshot, not a copy or a live sync. Both tables reference the same
> Parquet files. Moving the source, running Delta `VACUUM`, or purging data from Iceberg
> can break reads in the other table. Try this on disposable data first.

## Known limitations and unsupported features

**Schema changes during log replay are not supported.** For example, if Delta version 0
contains `id` and version 1 adds `email`, the action stops at version 1 instead of creating
an Iceberg table with both schemas. Checking only the latest schema is not enough: review
metadata changes across the Delta versions you want to migrate.

The `time-travel-schema-changes-b` fixture produces this error:

```text
Cannot convert Delta table: metadata change of 'schema' is not supported (detected at Delta version 1).
```

These limits apply to the [tested Kernel action](https://github.com/apache/iceberg/blob/810f7d3acf6937e98ef406ea2845193fc19ca0c6/delta-lake/src/main/java/org/apache/iceberg/delta/BaseSnapshotDeltaLakeKernelTableAction.java#L639-L672),
not to Iceberg v3 in general.

| Feature or condition | Conversion behavior |
| --- | --- |
| Schema evolution | Adding, dropping, renaming, or changing the type of a column during replay stops conversion. |
| Partition evolution | Changing the list of partition columns during replay is unsupported. |
| Table properties and description | Changing the Delta configuration or table description during replay stops conversion, even if the schema stays the same. |
| Column mapping | The action rejects `name` and `id` mapping modes. This also applies to tables that combine column mapping with deletion vectors. |
| Timestamp partition columns | The action cannot parse partition values for `timestamp` or `timestamptz`. This restriction concerns partition columns, not all timestamp data. |
| Incomplete history | The action starts at the earliest snapshot it can reconstruct. Earlier versions may be absent from Iceberg. Missing files, noncontiguous logs, or corrupt checkpoints can prevent conversion entirely. |

A feature listed on a failing fixture is not necessarily the cause. For example, the
`type-widening` and `v2-checkpoint-json` fixtures fail because their **table configuration
changes** during replay. See the [fixture compatibility list](src/main/java/io/github/delta2iceberg/example/DeltaCompatibility.java)
for the observed reason for each failure.

## Verify the conversion

```sh
./gradlew test
```

The [integration tests](src/test/java/io/github/delta2iceberg/example/DeltaToIcebergTest.java) reopen the Iceberg
catalog, check that scans reference the source files, compare every row at both version
tags, and verify that a repeat conversion cannot replace the table. A separate test checks
`dv-partitioned-with-checkpoint`: the Kernel action converts Delta deletion vectors to
Iceberg v3 deletion vectors, leaving 35 of the original 50 rows across ten partitions.

For this partitioned fixture, `IcebergGenerics` in the tested build returned strings instead
of integers for `col1` in the original Parquet files. The deletion test reads only the
partition column (`part`) and verifies the surviving row count per partition. Verify field
mapping with your intended Iceberg reader before relying on converted data.

[AllDeltaTablesTest](src/test/java/io/github/delta2iceberg/example/AllDeltaTablesTest.java) attempts a conversion in a
fresh warehouse for every name returned by `DeltaVerificationTables.tableNames()`. Run it alone with:

```sh
./gradlew test --tests io.github.delta2iceberg.example.AllDeltaTablesTest
```

With [`delta-verification:0.2.0`](https://github.com/vladislav-sidorovich/delta-verification),
**69 of 109 tables (63.3%) convert to Iceberg v3**. The test reloads each table, verifies its format
version, and checks that the data files in its current snapshot exist. This is not a full
row comparison for every fixture.

For the other 40 fixtures, the test checks the expected error and verifies that no table
was registered. New fixtures must convert unless explicitly listed in
[DeltaCompatibility.UNSUPPORTED_DELTA_TABLES](src/main/java/io/github/delta2iceberg/example/DeltaCompatibility.java).
The CLI does not filter tables by name. The fixture library is a test-only dependency.

## License

[MIT](LICENSE). The test fixtures are supplied by `delta-verification` and retain their
[upstream license and attribution](https://github.com/vladislav-sidorovich/delta-verification#license--attribution).
