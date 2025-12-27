import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path

results = Path("results")
results.mkdir(exist_ok=True)

# 1) Batch/Linger heat-like plot (через лінії)
df = pd.read_csv(results/"batch_linger.csv")
for b in sorted(df["batch_size"].unique()):
    sub = df[df["batch_size"] == b].sort_values("linger_ms")
    plt.figure()
    plt.plot(sub["linger_ms"], sub["records_per_sec"], marker="o")
    plt.xlabel("linger.ms")
    plt.ylabel("records/sec")
    plt.title(f"Throughput vs linger.ms (batch.size={b})")
    plt.grid(True)
    plt.savefig(results/f"batch_{b}_throughput.png", dpi=200)
    plt.close()

# 2) Compression bar
dc = pd.read_csv(results/"compression.csv")
plt.figure()
plt.bar(dc["compression"], dc["records_per_sec"])
plt.xlabel("compression.type")
plt.ylabel("records/sec")
plt.title("Throughput by compression")
plt.grid(True, axis="y")
plt.savefig(results/"compression_throughput.png", dpi=200)
plt.close()

# 3) Partitions (якщо файл є)
part_file = results/"partitions.csv"
if part_file.exists():
    dp = pd.read_csv(part_file)
    plt.figure()
    plt.plot(dp["partitions"], dp["records_per_sec"], marker="o")
    plt.xlabel("partitions")
    plt.ylabel("records/sec")
    plt.title("Throughput vs partitions")
    plt.grid(True)
    plt.savefig(results/"partitions_throughput.png", dpi=200)
    plt.close()

print("OK: plots saved to results/")
