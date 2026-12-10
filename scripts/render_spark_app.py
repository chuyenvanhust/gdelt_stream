"""Render SparkApplication manifest for a job from a resource profile.
  python scripts/render_spark_app.py silver small | kubectl apply -f -
jobs: bronze | silver | gold_15m | gold_1h | gold_24h
"""
import os, sys, yaml
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
IMAGE = os.environ.get("SPARK_IMAGE", "gdelt/spark:dev")           # TODO(impl): registry path
SPARK_VERSION = "3.5.1"


def render(job: str, profile_file: str) -> dict:
    prof = yaml.safe_load(Path(profile_file).read_text())
    r = prof["jobs"][job]
    main = {"bronze": "streaming/bronze_job.py", "silver": "streaming/silver_job.py"}.get(job, "streaming/gold_job.py")
    args = ["--window", job.split("_", 1)[1]] if job.startswith("gold_") else []
    ex, dr = r["executor"], r["driver"]
    extra_env = [
        {"name": "RUN_ID", "value": os.environ.get("RUN_ID", "dev")},
        {"name": "PYTHONPATH", "value": "/opt/app"},
    ]
    for k, v in sorted(os.environ.items()):
        if k.startswith("PIPELINE__") or k in ("PIPELINE_CONFIG", "PIPELINE_OVERRIDES"):
            extra_env.append({"name": k, "value": v})

    spark_conf = {
        "spark.executor.memoryOverhead": f"{int(ex['overhead_gb'] * 1024)}m",
        "spark.kubernetes.executor.deleteOnTermination": "true",
        "spark.sql.shuffle.partitions": str(os.environ.get("SHUFFLE_PARTITIONS", ex["instances"] * ex["cores"] * 3)),
        "spark.task.maxFailures": "8",
        "spark.speculation": "false",
    }
    # Connector JARs are baked into /opt/spark/jars by infra/docker/spark.Dockerfile.
    # Set USE_MAVEN_PACKAGES=1 only if running against a stock Apache Spark image with internet access.
    if os.environ.get("USE_MAVEN_PACKAGES") == "1":
        spark_conf["spark.jars.packages"] = ",".join([
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
            "org.apache.hadoop:hadoop-aws:3.3.4",
            "com.clickhouse:clickhouse-jdbc:0.6.0-patch5",
        ])

    return {
        "apiVersion": "sparkoperator.k8s.io/v1beta2", "kind": "SparkApplication",
        "metadata": {"name": f"gdelt-{job.replace('_', '-')}", "namespace": "gdelt"},
        "spec": {
            "type": "Python", "mode": "cluster", "image": IMAGE, "sparkVersion": SPARK_VERSION,
            "mainApplicationFile": f"local:///opt/app/{main}", "arguments": args,
            # self-heal after driver failure -> restore from checkpoint
            "restartPolicy": {"type": "Always", "onFailureRetryInterval": 10, "onSubmissionFailureRetryInterval": 20},
            "sparkConf": spark_conf,
            "driver": {"cores": dr["cores"], "memory": f"{dr['mem_gb']}g", "serviceAccount": "spark",
                       "envFrom": [{"secretRef": {"name": "gdelt-secrets"}}],
                       "env": extra_env},
            "executor": {"instances": ex["instances"], "cores": ex["cores"], "memory": f"{ex['mem_gb']}g",
                         "envFrom": [{"secretRef": {"name": "gdelt-secrets"}}],
                         "env": extra_env},
        },
    }


if __name__ == "__main__":
    job, prof = sys.argv[1], sys.argv[2]
    pf = prof if prof.endswith(".yaml") else str(ROOT / f"config/resource_profiles/{prof}.yaml")
    print(yaml.dump(render(job, pf), sort_keys=False))
