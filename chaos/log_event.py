import os, sys
from common.clickhouse import client
if __name__ == "__main__":
    action, target = sys.argv[1], sys.argv[2]
    client().insert("ops_chaos", [[os.environ.get("RUN_ID", "dev"), action, target]], column_names=["run_id", "action", "target"])
