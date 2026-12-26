package io.github.delta2iceberg.example;

import static io.github.delta2iceberg.example.DeltaCompatibility.Reason.*;

import java.util.List;
import java.util.Map;

/** Known limitations of Iceberg 1.13.0-SNAPSHOT with Delta Kernel 4.5.0, by delta-verification fixture. */
public final class DeltaCompatibility {
    private DeltaCompatibility() {}

    public enum Reason {
        COLUMN_MAPPING,
        CONFIGURATION_CHANGE,
        SCHEMA_CHANGE,
        PARTITION_CHANGE,
        TIMESTAMP_PARTITION,
        UNSUPPORTED_READER_PROTOCOL,
        CHECKSUM_MISMATCH,
        NON_CONTIGUOUS_VERSIONS,
        MISSING_METADATA,
        MISSING_PROTOCOL,
        MISSING_JSON_SCHEMA,
        MISSING_CHECKPOINT_SCHEMA,
        MISSING_DATA_FILE,
        NO_CONSTRUCTABLE_SNAPSHOT
    }

    public record Limitation(Reason reason, List<String> features) {}

    /**
     * Features describe the table, not necessarily the cause of failure. Includes reader and
     * writer features, plus column mapping for legacy protocol v2 tables. A malformed log may
     * have no declared features. Fixture names are not a filter for user-supplied tables.
     */
    public static final Map<String, Limitation> UNSUPPORTED_DELTA_TABLES = Map.ofEntries(
            // Column mapping (including combined features)
            table("data-reader-timestamp_ntz-id-mode", COLUMN_MAPPING, "columnMapping", "timestampNtz"),
            table("data-reader-timestamp_ntz-name-mode", COLUMN_MAPPING, "columnMapping", "timestampNtz"),
            table("data-skipping-basic-stats-all-types-columnmapping-id", COLUMN_MAPPING, "columnMapping"),
            table("data-skipping-basic-stats-all-types-columnmapping-name", COLUMN_MAPPING, "columnMapping"),
            table("dv-with-columnmapping", COLUMN_MAPPING, "columnMapping", "deletionVectors"),
            table("table-with-columnmapping-mode-id", COLUMN_MAPPING, "columnMapping"),
            table("table-with-columnmapping-mode-name", COLUMN_MAPPING, "columnMapping"),
            table("table-with-icebegCompatV2Enabled", COLUMN_MAPPING,
                    "appendOnly", "columnMapping", "icebergCompatV2", "invariants"),

            // Changes to metadata during log replay
            table("data-skipping-change-stats-collected-across-versions", CONFIGURATION_CHANGE),
            table("type-widening", CONFIGURATION_CHANGE,
                    "appendOnly", "invariants", "timestampNtz", "typeWidening-preview"),
            table("type-widening-nested", CONFIGURATION_CHANGE, "appendOnly", "invariants", "typeWidening-preview"),
            table("v2-checkpoint-json", CONFIGURATION_CHANGE, "appendOnly", "invariants", "v2Checkpoint"),
            table("v2-checkpoint-parquet", CONFIGURATION_CHANGE, "appendOnly", "invariants", "v2Checkpoint"),
            table("log-replay-latest-metadata-protocol", SCHEMA_CHANGE, "appendOnly", "invariants"),
            table("time-travel-schema-changes-b", SCHEMA_CHANGE),
            table("time-travel-partition-changes-b", PARTITION_CHANGE),

            // Timestamp partition values
            table("data-reader-partition-values", TIMESTAMP_PARTITION),
            table("data-reader-timestamp_ntz", TIMESTAMP_PARTITION, "timestampNtz"),
            table("kernel-timestamp-INT96", TIMESTAMP_PARTITION),
            table("kernel-timestamp-PST", TIMESTAMP_PARTITION),
            table("kernel-timestamp-TIMESTAMP_MICROS", TIMESTAMP_PARTITION),
            table("kernel-timestamp-TIMESTAMP_MILLIS", TIMESTAMP_PARTITION),
            table("kernel-timestamp-partition-col-ISO8601", TIMESTAMP_PARTITION),

            // Invalid or incomplete logs, checkpoints and data files
            table("deltalog-invalid-protocol-version", UNSUPPORTED_READER_PROTOCOL),
            table("checkpoint", CHECKSUM_MISMATCH),
            table("versions-not-contiguous", NON_CONTIGUOUS_VERSIONS),
            table("data-reader-absolute-paths-escaped-chars", MISSING_METADATA),
            table("deltalog-state-reconstruction-from-checkpoint-missing-metadata", MISSING_METADATA),
            table("deltalog-state-reconstruction-without-metadata", MISSING_METADATA),
            table("deltalog-state-reconstruction-without-protocol", MISSING_PROTOCOL),
            table("canonicalized-paths-normal-a", MISSING_JSON_SCHEMA),
            table("canonicalized-paths-normal-b", MISSING_JSON_SCHEMA),
            table("canonicalized-paths-special-a", MISSING_JSON_SCHEMA),
            table("canonicalized-paths-special-b", MISSING_JSON_SCHEMA),
            table("deltalog-commit-info", MISSING_JSON_SCHEMA),
            table("corrupted-last-checkpoint", MISSING_CHECKPOINT_SCHEMA),
            table("deltalog-state-reconstruction-from-checkpoint-missing-protocol", MISSING_CHECKPOINT_SCHEMA),
            table("update-deleted-directory", MISSING_CHECKPOINT_SCHEMA),
            table("delete-re-add-same-file-different-transactions", MISSING_DATA_FILE),
            table("log-replay-special-characters-b", NO_CONSTRUCTABLE_SNAPSHOT));

    private static Map.Entry<String, Limitation> table(String name, Reason reason, String... features) {
        return Map.entry(name, new Limitation(reason, List.of(features)));
    }
}
