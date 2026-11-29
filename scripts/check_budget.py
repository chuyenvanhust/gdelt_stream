"""Verify that requested CPU/RAM of ALL components fits the cluster (minus headroom).
  python scripts/check_budget.py small    |   python scripts/check_budget.py results/x/profile.yaml"""
import sys, yaml
from pathlib import Path

arg = sys.argv[1]
p = yaml.safe_load(Path(arg if arg.endswith(".yaml") else f"config/resource_profiles/{arg}.yaml").read_text())
rows = [(k, v["cpu"], v["mem_gb"]) for k, v in p["allocation"].items()]
for j, r in p["jobs"].items():
    ex, dr = r["executor"], r["driver"]
    rows.append((f"spark:{j}", ex["instances"] * ex["cores"] + dr["cores"],
                 ex["instances"] * (ex["mem_gb"] + ex["overhead_gb"]) + dr["mem_gb"]))
cpu, mem = sum(r[1] for r in rows), sum(r[2] for r in rows)
c = p["cluster"]; k = 1 - c["headroom_pct"] / 100
for n, a, b in rows:
    print(f"{n:22s} cpu={a:5.2f} mem={b:5.1f}GB")
print(f"{'TOTAL':22s} cpu={cpu:5.2f}/{c['cpu'] * k:.1f}  mem={mem:5.1f}/{c['mem_gb'] * k:.1f}GB")
if cpu > c["cpu"] * k or mem > c["mem_gb"] * k:
    sys.exit("OVER BUDGET -> lower requests or enlarge cluster")
