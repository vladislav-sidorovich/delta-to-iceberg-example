package io.github.delta2iceberg.example;

import io.github.vladislavsidorovich.deltaverification.DeltaVerificationTables;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.iceberg.catalog.TableIdentifier;

public class Demo {
    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        String fixture = "snapshot-data1";
        Path source = DeltaVerificationTables.extractTable(fixture, directory);
        Path warehouse = directory.resolve("warehouse");
        DeltaToIceberg.snapshot(source, warehouse, fixtureIdentifier(fixture));
    }

    static TableIdentifier fixtureIdentifier(String name) {
        // The log has no catalog namespace. Preserve the dataset path, e.g. golden/snapshot-data1.
        String path = DeltaVerificationTables.fixture(name).orElseThrow().resourcePath();
        return TableIdentifier.of(path.split("/"));
    }
}
