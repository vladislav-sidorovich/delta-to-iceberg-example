package org.apache.iceberg.delta;

/** Exposes Iceberg's package-private Kernel action through the public snapshot interface. */
public final class KernelMigrationActions {
    private KernelMigrationActions() {}

    public static SnapshotDeltaLakeTable snapshotDeltaLakeTable(String sourceTableLocation) {
        return new BaseSnapshotDeltaLakeKernelTableAction(sourceTableLocation);
    }
}
