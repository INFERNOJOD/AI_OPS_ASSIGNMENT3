"""Plots the peak CPU and memory per node from the docker stats table
(README "Resource Usage" / report Table 4). Values are copied from that table.
If a number in the table changes, change it here too and run:

    python plot_resources.py
"""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

# peak values sampled by docker stats (whole container)
# order: Master/Head, Worker 1, Worker 2
spark_cpu = [173.86, 212.06, 224.98]
ray_cpu = [46.28, 202.56, 203.37]

spark_mem_gib = [1.024, 1.876, 1.819]
ray_mem_gib = [393.3 / 1024, 2.283, 2.010]  # head is 393.3 MiB

labels = ["Master / Head", "Worker 1", "Worker 2"]

SPARK = "#257de0"
RAY = "#f47230"
INK = "#191919"
MUTED = "#666666"
GRID = "#e6e6e6"

fig, axes = plt.subplots(1, 2, figsize=(10, 4.2), dpi=200)
x = np.arange(len(labels))
w = 0.36


def panel(ax, a, b, title, ylabel, fmt):
    r1 = ax.bar(x - w / 2 - 0.01, a, w, color=SPARK, label="Spark")
    r2 = ax.bar(x + w / 2 + 0.01, b, w, color=RAY, label="Ray")
    for bars in (r1, r2):
        for bar in bars:
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height() + max(a + b) * 0.015,
                fmt.format(bar.get_height()),
                ha="center",
                va="bottom",
                fontsize=8,
                color=INK,
            )
    ax.set_title(title, fontsize=10.5, color=INK, loc="left")
    ax.set_ylabel(ylabel, fontsize=9, color=MUTED)
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=9, color=INK)
    ax.set_ylim(0, max(a + b) * 1.15)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(axis="y", labelsize=8, colors=MUTED, length=0)
    ax.tick_params(axis="x", length=0)
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color("#bbbbbb")


panel(axes[0], spark_cpu, ray_cpu, "Peak CPU per node", "CPU % (200% = 2 cores busy)", "{:.0f}%")
panel(axes[1], spark_mem_gib, ray_mem_gib, "Peak memory per node", "GiB", "{:.2f}")

axes[0].legend(frameon=False, fontsize=9, loc="upper left", ncol=2)

fig.text(
    0.01,
    0.01,
    "Highest values sampled by docker stats during the resource-logged runs "
    "(whole container). Short spikes between samples can be missed.",
    fontsize=7.5,
    color=MUTED,
)
fig.tight_layout(rect=(0, 0.04, 1, 1))
fig.savefig("resource_usage.png", facecolor="white")
print("saved resource_usage.png")
