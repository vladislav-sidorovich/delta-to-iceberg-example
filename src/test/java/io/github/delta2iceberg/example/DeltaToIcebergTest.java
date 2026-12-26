package io.github.delta2iceberg.example;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.vladislavsidorovich.deltaverification.DeltaVerificationTables;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DeltaToIcebergTest {
    @TempDir Path tempDir;

    @Test
    void readsBothDeltaVersionsThroughIceberg() throws Exception {
        Demo.main(new String[] {tempDir.toString()});
        Path source = tempDir.resolve("snapshot-data1");
        Path warehouse = tempDir.resolve("warehouse");

        assertFalse(Files.exists(source.resolve("metadata")));
        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            Table table = catalog.loadTable(TableIdentifier.of("golden", "snapshot-data1"));
            assertEquals(3, TableUtil.formatVersion(table));
            assertEquals("iceberg-delta-lake", table.properties().get("conversion_tool"));
            try (var files = table.newScan().planFiles()) {
                for (FileScanTask task : files) {
                    Path parquet = Path.of(URI.create(task.file().location()));
                    assertEquals(source.toRealPath(), parquet.toRealPath().getParent());
                }
            }
            assertEquals(table.currentSnapshot().snapshotId(),
                    table.snapshot("delta-version-1").snapshotId());
            assertRows(table, "delta-version-0", 1);
            assertRows(table, "delta-version-1", 2);
        }
    }

    // Each commit appends ten rows: (0, "data-<version>-0") through (9, "data-<version>-9").
    private static void assertRows(Table table, String tag, int commits) throws IOException {
        List<String> expected = new ArrayList<>();
        for (int version = 0; version < commits; version++) {
            for (int id = 0; id < 10; id++) {
                expected.add(id + ":data-" + version + "-" + id);
            }
        }

        List<String> actual = new ArrayList<>();
        long snapshotId = table.snapshot(tag).snapshotId();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
            rows.forEach(row -> actual.add(row.getField("col1") + ":" + row.getField("col2")));
        }
        Collections.sort(expected);
        Collections.sort(actual);
        assertEquals(expected, actual, tag);
    }

    @Test
    void appliesDeletionVectorsToIcebergRows() throws Exception {
        Path source = DeltaVerificationTables.extractTable("dv-partitioned-with-checkpoint", tempDir);
        Path warehouse = tempDir.resolve("warehouse");
        var target = Demo.fixtureIdentifier("dv-partitioned-with-checkpoint");
        DeltaToIceberg.snapshot(source, warehouse, target);

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            Table table = catalog.loadTable(target);
            assertEquals(3, TableUtil.formatVersion(table));
            // Each partition starts with five rows. Deleting IDs 0, 2, ..., 28 removes
            // three per even partition, including positions stored in deletion vectors.
            int[] counts = new int[10];
            try (var rows = IcebergGenerics.read(table).select("part").build()) {
                rows.forEach(row -> counts[(Integer) row.getField("part")]++);
            }
            assertArrayEquals(new int[] {2, 5, 2, 5, 2, 5, 2, 5, 2, 5}, counts);
        }
    }

    @Test
    void customTablesShareAWarehouseWithoutOverwritingEachOther() throws Exception {
        Path customers = DeltaVerificationTables.extractTable("snapshot-data0", tempDir);
        Path orders = DeltaVerificationTables.extractTable("snapshot-data1", tempDir);
        String warehouse = tempDir.resolve("warehouse").toString();
        String[] args = {customers.toString(), warehouse, "retail.sales", "customers"};
        DeltaToIceberg.main(args);
        DeltaToIceberg.main(new String[] {orders.toString(), warehouse, "retail.sales", "orders"});
        assertThrows(AlreadyExistsException.class, () -> DeltaToIceberg.main(args));

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouse)) {
            Table first = catalog.loadTable(TableIdentifier.of("retail", "sales", "customers"));
            Table second = catalog.loadTable(TableIdentifier.of("retail", "sales", "orders"));
            assertEquals(customers.toString(), first.properties().get("original_location"));
            assertEquals(orders.toString(), second.properties().get("original_location"));
        }
    }

    @Test
    void rejectsPathsAsDestinationNames() throws Exception {
        Path source = DeltaVerificationTables.extractTable("snapshot-data0", tempDir);
        Path warehouse = tempDir.resolve("warehouse");
        assertThrows(IllegalArgumentException.class, () -> DeltaToIceberg.snapshot(
                source, warehouse, TableIdentifier.of("sales", "../outside")));
        assertFalse(Files.exists(warehouse));
    }
}
