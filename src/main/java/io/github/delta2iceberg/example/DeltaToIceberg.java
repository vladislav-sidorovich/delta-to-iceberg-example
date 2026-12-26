package io.github.delta2iceberg.example;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.delta.KernelMigrationActions;
import org.apache.iceberg.hadoop.HadoopCatalog;

public class DeltaToIceberg {
    public static void main(String[] args) throws IOException {
        if (args.length != 4) {
            throw new IllegalArgumentException(
                    "Usage: DeltaToIceberg <delta-table> <iceberg-warehouse> <namespace> <table-name>");
        }

        Namespace namespace = Namespace.of(args[2].split("\\.", -1));
        snapshot(Path.of(args[0]), Path.of(args[1]), TableIdentifier.of(namespace, args[3]));
    }

    /** Creates a new Iceberg v3 table under the given catalog namespace and name. */
    public static void snapshot(Path deltaTable, Path icebergWarehouse, TableIdentifier target) throws IOException {
        Path source = deltaTable.toAbsolutePath().normalize();
        Path warehouse = icebergWarehouse.toAbsolutePath().normalize();
        if (!Files.isDirectory(source.resolve("_delta_log"))) {
            throw new IllegalArgumentException("No _delta_log directory in " + source);
        }

        // Match HadoopCatalog's layout instead of the action's default (the Delta directory).
        if (!target.hasNamespace()) {
            throw new IllegalArgumentException("A destination namespace is required");
        }
        Path location = warehouse;
        for (String level : target.namespace().levels()) {
            location = location.resolve(identifierPart(level));
        }
        location = location.resolve(identifierPart(target.name()));

        Configuration conf = new Configuration();
        try (HadoopCatalog catalog = new HadoopCatalog(conf, warehouse.toString())) {
            var result = KernelMigrationActions
                    .snapshotDeltaLakeTable(source.toString())
                    .deltaLakeConfiguration(conf)
                    .icebergCatalog(catalog)
                    .as(target)
                    .tableLocation(location.toString())
                    .execute();

            // The Kernel action supplies format-version=3 itself. Adding it again would
            // duplicate a key in the action's immutable table properties.
            int version = TableUtil.formatVersion(catalog.loadTable(target));
            if (version != 3) {
                throw new IllegalStateException("Expected Iceberg v3, got v" + version);
            }
            System.out.printf("Created Iceberg v3 table %s at %s, imported %d distinct Parquet files.%n",
                    target, location, result.snapshotDataFilesCount());
        }
    }

    private static String identifierPart(String value) {
        // Each namespace level and the table name must be one directory, never a path.
        if (!value.matches("[\\p{L}\\p{N}_+-]+")) {
            throw new IllegalArgumentException("Invalid namespace or table name component: " + value);
        }
        return value;
    }
}
