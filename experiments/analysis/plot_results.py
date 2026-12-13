"""Plots for the report:  python -m experiments.analysis.plot_results results/exp1_throughput/summary.csv"""
import sys
import pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def main(path):
    df = pd.read_csv(path)
    param = str(df["param"].iloc[0]) if "param" in df.columns and len(df) else "replay_rate_eps"
    if param != "window":
        df = df.sort_values("value")

    fig, ax = plt.subplots(1, 3, figsize=(15, 4))
    if param == "executors_per_job":
        ax[0].plot(df["value"], df["processed_rps"], marker="o", label="processed")
        ax[0].set(xlabel="executors per job", ylabel="records/s", title="Throughput vs workers")
        ax[0].legend()
        ax[1].plot(df["value"], df.get("speedup", df["processed_rps"] / df["processed_rps"].iloc[0]), marker="o", label="speedup")
        ax[1].plot(df["value"], df["value"] / df["value"].iloc[0], linestyle="--", label="ideal")
        ax[1].set(xlabel="executors per job", ylabel="speedup", title="Scale-out speedup")
        ax[1].legend()
        ax[2].plot(df["value"], df.get("efficiency", 0), marker="s")
        ax[2].set(xlabel="executors per job", ylabel="efficiency", title="Parallel efficiency", ylim=(0, 1.15))
    elif param in ("window", "slide_minutes"):
        x = df["value"].astype(str)
        ax[0].bar(x, df["state_bytes"] / (1024 * 1024))
        ax[0].set(xlabel=param, ylabel="MB", title="State size (MB)")
        ax[1].bar(x, df["trigger_ms_p95"])
        ax[1].set(xlabel=param, ylabel="ms", title="Batch trigger p95 (ms)")
        ax[2].bar(x, df["e2e_p95_ms"].fillna(0))
        ax[2].set(xlabel=param, ylabel="ms", title="E2E latency p95 (ms)")
    else:
        ax[0].plot(df["value"], df["processed_rps"], marker="o", label="processed")
        ax[0].plot(df["value"], df["input_rps"], marker="x", label="input")
        ax[0].set(xlabel="offered rate (eps)", ylabel="records/s", title="Throughput")
        ax[0].legend()
        ax[1].plot(df["value"], df["e2e_p95_ms"], marker="o", label="p95")
        ax[1].plot(df["value"], df["e2e_p50_ms"], marker="o", label="p50")
        ax[1].set(xlabel="offered rate (eps)", ylabel="ms", title="E2E latency (canary)")
        ax[1].legend()
        ax[2].plot(df["value"], df["kafka_lag_max"], marker="o")
        ax[2].set(xlabel="offered rate (eps)", ylabel="records", title="Max Kafka lag")

    out = path.replace(".csv", ".png")
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    print(out)


if __name__ == "__main__":
    main(sys.argv[1])
