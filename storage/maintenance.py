"""Iceberg maintenance for streaming small files:  python -m storage.maintenance
Run as a k8s CronJob (infra/k8s/spark/maintenance-cronjob.yaml)."""
from common.spark import build_spark
from common.tables import BRONZE, SILVER, GOLD_TABLES, BASELINE, CAT

TABLES = [BRONZE, SILVER, *GOLD_TABLES, BASELINE]


def main():
    spark = build_spark("gdelt-maintenance")
    for t in TABLES:
        name = t.split(".", 1)[1]
        # TODO(tune): only compact closed partitions (where => not today) to avoid conflicts with streaming writers
        spark.sql(f"CALL {CAT}.system.rewrite_data_files(table => '{name}', options => map('min-input-files','5'))")
        spark.sql(f"CALL {CAT}.system.rewrite_manifests('{name}')")
        spark.sql(f"CALL {CAT}.system.expire_snapshots(table => '{name}', retain_last => 20)")   # TODO(tune)
        spark.sql(f"CALL {CAT}.system.remove_orphan_files(table => '{name}')")


if __name__ == "__main__":
    main()
