package io.github.delta2iceberg.example;

import static io.github.delta2iceberg.example.DeltaCompatibility.UNSUPPORTED_DELTA_TABLES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.delta2iceberg.example.DeltaCompatibility.Reason;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.exceptions.KernelEngineException;
import io.delta.kernel.exceptions.UnsupportedProtocolVersionException;
import io.github.vladislavsidorovich.deltaverification.DeltaVerificationTables;
import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class AllDeltaTablesTest {
    @ParameterizedTest(name = "{0}")
    @MethodSource("io.github.vladislavsidorovich.deltaverification.DeltaVerificationTables#tableNames")
    void convertsDeltaTable(String name, @TempDir Path tempDir) throws Exception {
        Path source = DeltaVerificationTables.extractTable(name, tempDir);
        Path warehouse = tempDir.resolve("warehouse");
        var target = Demo.fixtureIdentifier(name);
        var limitation = UNSUPPORTED_DELTA_TABLES.get(name);

        if (limitation == null) {
            DeltaToIceberg.snapshot(source, warehouse, target);
        } else {
            var expected = rejectionFor(limitation.reason());
            var error = assertThrows(expected.type(), () -> DeltaToIceberg.snapshot(source, warehouse, target));
            assertTrue(error.getMessage().contains(expected.message()), error::toString);
        }

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            if (limitation != null) {
                assertFalse(catalog.tableExists(target));
                return;
            }

            Table table = catalog.loadTable(target);
            assertEquals(3, TableUtil.formatVersion(table));
            assertNotNull(table.currentSnapshot());
            assertEquals(source.toString(), table.properties().get("original_location"));
            try (var files = table.newScan().planFiles()) {
                for (FileScanTask task : files) {
                    String location = task.file().location();
                    assertTrue(table.io().newInputFile(location).exists(), location);
                }
            }
        }
    }

    @Test
    void listedTablesAndFeaturesMatchFixtures() throws Exception {
        UNSUPPORTED_DELTA_TABLES.forEach((name, limitation) -> {
            var fixture = DeltaVerificationTables.fixture(name).orElseThrow();
            assertTrue(limitation.features().containsAll(fixture.readerFeatures()), name);
            assertTrue(limitation.features().containsAll(fixture.writerFeatures()), name);
        });
    }

    private record Rejection(Class<? extends Exception> type, String message) {}

    // Keep exception details specific to these dependency versions out of the application.
    private static Rejection rejectionFor(Reason reason) {
        return switch (reason) {
            case COLUMN_MAPPING -> new Rejection(UnsupportedOperationException.class,
                    "columnMapping feature is not supported");
            case CONFIGURATION_CHANGE -> new Rejection(IllegalStateException.class,
                    "metadata change of 'configuration'");
            case SCHEMA_CHANGE -> new Rejection(IllegalStateException.class, "metadata change of 'schema'");
            case PARTITION_CHANGE -> new Rejection(IllegalStateException.class,
                    "metadata change of 'schema, partition columns'");
            case TIMESTAMP_PARTITION -> new Rejection(UnsupportedOperationException.class,
                    "Unsupported type for fromPartitionString: timestamp");
            case UNSUPPORTED_READER_PROTOCOL -> new Rejection(UnsupportedProtocolVersionException.class,
                    "requires reader version 99");
            case CHECKSUM_MISMATCH -> new Rejection(KernelEngineException.class, "Checksum error");
            case NON_CONTIGUOUS_VERSIONS -> new Rejection(InvalidTableException.class, "versions are not contiguous");
            case MISSING_METADATA -> new Rejection(IllegalStateException.class, "No metadata found at version");
            case MISSING_PROTOCOL -> new Rejection(IllegalStateException.class, "No protocol found at version");
            case MISSING_JSON_SCHEMA -> new Rejection(RuntimeException.class, "key schemaString is null");
            case MISSING_CHECKPOINT_SCHEMA -> new Rejection(IllegalArgumentException.class,
                    "Expected a non-null value for column: schemaString");
            case MISSING_DATA_FILE -> new Rejection(NotFoundException.class, "cannot be found in the storage");
            case NO_CONSTRUCTABLE_SNAPSHOT -> new Rejection(ValidationException.class, "contains no constructable snapshot");
        };
    }
}
