import os
import clickhouse_connect
from common.config import load


def client():
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse.gdelt.svc"),
        port=int(os.environ.get("CLICKHOUSE_PORT", 8123)),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
        database=load()["clickhouse"]["database"],
    )


def jdbc_write(df, table: str):
    """Distributed insert from executors (scales with partitions)."""
    cfg = load()["clickhouse"]
    host, port = os.environ.get("CLICKHOUSE_HOST", "clickhouse.gdelt.svc"), os.environ.get("CLICKHOUSE_PORT", "8123")
    (df.repartition(cfg["jdbc_num_partitions"]).write.format("jdbc")        # TODO(tune)
       .option("url", f"jdbc:clickhouse://{host}:{port}/{cfg['database']}")
       .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
       .option("dbtable", table)
       .option("user", os.environ.get("CLICKHOUSE_USER", "default"))
       .option("password", os.environ.get("CLICKHOUSE_PASSWORD", ""))
       .option("batchsize", cfg["jdbc_batch_size"])                          # TODO(tune)
       .option("isolationLevel", "NONE")
       .mode("append").save())
