"""Plots for the report:  python -m experiments.analysis.plot_results results/exp1_throughput/summary.csv"""
import sys
import pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def main(path):
    df = pd.read_csv(path).sort_values("value")
    fig, ax = plt.subplots(1, 3, figsize=(15, 4))
    ax[0].plot(df["value"], df["processed_rps"], marker="o", label="processed")
    ax[0].plot(df["value"], df["input_rps"], marker="x", label="input")
    ax[0].set(xlabel="offered rate", ylabel="records/s", title="Throughput"); ax[0].legend()
    ax[1].plot(df["value"], df["e2e_p95_ms"], marker="o", label="p95"); ax[1].plot(df["value"], df["e2e_p50_ms"], marker="o", label="p50")
    ax[1].set(xlabel="offered rate", ylabel="ms", title="E2E latency (canary)"); ax[1].legend()
    ax[2].plot(df["value"], df["kafka_lag_max"], marker="o"); ax[2].set(xlabel="offered rate", title="Max Kafka lag")
    # TODO(impl): speedup/efficiency plot for scale-out, state-size plot for window experiment
    out = path.replace(".csv", ".png"); fig.tight_layout(); fig.savefig(out, dpi=150); print(out)


if __name__ == "__main__":
    main(sys.argv[1])
