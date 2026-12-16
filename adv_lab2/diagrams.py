import matplotlib.pyplot as plt

UNITS = 1_000_000

workers_pp = [1, 2, 4, 8, 16]
times_pp = [248.189, 131.430, 98.000, 103.458, 125.206]

workers_pm = [1, 2, 4, 8, 16, 32, 64]
times_pm = [840.214, 498.086, 288.340, 221.307,
            196.452, 200.650, 203.459]

throughput_pp = [UNITS / t for t in times_pp]
throughput_pm = [UNITS / t for t in times_pm]

workers = [1, 2, 4, 8, 16, 32, 64]

plt.rcParams.update({
    "font.size": 12,
    "figure.figsize": (10, 5),
    "figure.dpi": 150,
})


def plot(pp, pm, ylabel, title, filename):
    fig, ax = plt.subplots()

    ax.plot(
        workers_pp, pp,
        marker="o", linewidth=2,
        label="PostgreSQL → PostgreSQL"
    )

    ax.plot(
        workers_pm, pm,
        marker="s", linewidth=2,
        label="PostgreSQL → MongoDB"
    )

    ax.set_xscale("log", base=2)
    ax.set_xticks(workers)
    ax.set_xticklabels(workers)

    ax.set_xlabel("Number of workers")
    ax.set_ylabel(ylabel)
    ax.set_title(title)

    ax.grid(True, linestyle="--", alpha=0.4)
    ax.legend()
    ax.set_ylim(bottom=0)

    fig.tight_layout()
    fig.savefig(f"{filename}.png", dpi=300)
    fig.savefig(f"{filename}.svg")
    plt.show()


plot(
    times_pp,
    times_pm,
    "Total transfer time (s)",
    "Transfer time vs Number of workers",
    "transfer_time"
)

plot(
    throughput_pp,
    throughput_pm,
    "Throughput (units/s)",
    "Throughput vs Number of workers",
    "throughput"
)