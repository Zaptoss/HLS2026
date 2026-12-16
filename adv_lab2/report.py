import argparse
import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import FuncFormatter, MaxNLocator


WORKERS = (1, 2, 4, 8, 16, 32, 64)
VARIANTS = ("pp", "pm")
FAILURES = {
    "kill-service": "Координатор",
    "kill-source": "База A",
    "kill-target": "База B",
}


def plot(baselines, output, field, label):
    fig, ax = plt.subplots(figsize=(8, 4.5), layout="constrained")
    for variant, color, marker in [("pp", "#2458a6", "o"), ("pm", "#a74300", "s")]:
        counts = [count for count in WORKERS if (variant, count) in baselines]
        values = [baselines[variant, count][field] for count in counts]
        ax.plot(counts, values, color=color, marker=marker, label=variant.upper())
    ax.set_xscale("log", base=2)
    ticks = sorted({count for _, count in baselines})
    ax.set_xticks(ticks, labels=[str(count) for count in ticks])
    ax.set_xlabel("Кількість воркерів")
    ax.set_ylabel(label)
    ax.set_ylim(bottom=0)
    if field == "elapsed_seconds":
        ax.yaxis.set_major_locator(MaxNLocator(nbins=8, integer=True))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:,.0f}".replace(",", " ")))
    ax.grid(axis="y", alpha=0.3)
    ax.legend()
    fig.savefig(output, dpi=180)
    plt.close(fig)


def write_csv(runs, output):
    with output.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow([
            "run_id", "variant", "scenario", "workers", "units", "units_per_operation", "elapsed_seconds",
            "units_per_second", "sigkill_exit_code", "kill_at_seconds", "recovery_seconds",
            "checkpoint_A", "checkpoint_B", "checkpoint_sum", "checkpoint_outbox_pending",
            "while_service_down_sum", "balance_while_database_down", "coordinator_restarted",
            "final_A", "final_B", "final_sum",
            "final_outbox_pending", "receipt_units",
        ])
        for run in runs:
            fault = run["fault"] or {}
            checkpoint = fault.get("before_kill", {})
            stopped = fault.get("while_service_down") or {}
            settled = run["reconciliation"]
            writer.writerow([
                run["run_id"], run["variant"], run["scenario"], run["workers"], run["units"],
                run["units_per_operation"], run["elapsed_seconds"], run["units_per_second"], fault.get("exit_code"),
                fault.get("kill_at_seconds"), fault.get("recovery_seconds"), checkpoint.get("a"),
                checkpoint.get("b"), checkpoint.get("sum"), checkpoint.get("outbox_pending"),
                stopped.get("sum"), fault.get("balance_while_database_down"),
                fault.get("coordinator_restarted"), settled["a"], settled["b"],
                settled["sum"], settled["outbox_pending"], settled["receipt_units"],
            ])


def summarize(runs, source):
    output = source.parent
    baselines = {(r["variant"], r["workers"]): r for r in runs if r["scenario"] == "baseline"}
    faults = {(r["variant"], r["scenario"]): r for r in runs if r["fault"] is not None}
    if (len(runs) != len(baselines) + len(faults)
            or set(faults) != {(variant, scenario) for variant in VARIANTS for scenario in FAILURES}):
        raise ValueError("Expected unique baselines and all six fault experiments")
    for variant in VARIANTS:
        counts = sorted(count for saved_variant, count in baselines if saved_variant == variant)
        if not counts or tuple(counts) != WORKERS[:len(counts)]:
            raise ValueError(f"Invalid worker search for {variant}")

    optimal = {
        variant: min((run for (saved_variant, _), run in baselines.items() if saved_variant == variant),
                     key=lambda r: r["elapsed_seconds"])
        for variant in VARIANTS
    }
    if any(fault["workers"] != optimal[variant]["workers"] for (variant, _), fault in faults.items()):
        raise ValueError("Fault experiments must use the fastest tested worker count")
    units = runs[0]["units"]
    units_label = f"{units:,}".replace(",", " ")
    for run in runs:
        balance = run["reconciliation"]
        if (run["units"], run["units_per_operation"], balance["a"], balance["b"], balance["sum"],
                balance["outbox_pending"], balance["receipt_units"]) != (units, 1, 0, units, units, 0, units):
            raise ValueError(f"Invalid reconciliation for {run['run_id']}")
        if run["fault"] and run["fault"]["exit_code"] != 137:
            raise ValueError(f"Missing SIGKILL exit code for {run['run_id']}")

    lines = [
        "# Результати Advanced Lab 2", "",
        f"Виконано {len(runs)} запусків, по {units_label} окремих переказів однієї одиниці за запуск.",
        f"У кожному запуску звірка підтвердила A = 0, B = {units_label}, A+B = {units_label}, "
        "порожній outbox і повне покриття квитанціями.",
        "",
        "## Масштабування", "",
        "Для кожного варіанта кількість воркерів подвоювали до першого виміру без покращення часу або до 64.", "",
        "| Воркери | PP, с | PM, с | PP, од./с | PM, од./с |", "|---:|---:|---:|---:|---:|",
    ]
    for count in sorted({worker_count for _, worker_count in baselines}):
        settings = [baselines.get((variant, count)) for variant in VARIANTS]
        times = [f"{run['elapsed_seconds']:.3f}" if run else "—" for run in settings]
        rates = [f"{run['units_per_second']:.0f}" if run else "—" for run in settings]
        lines.append(f"| {count} | {' | '.join(times + rates)} |")
    lines.append("")
    for variant in VARIANTS:
        best = optimal[variant]
        lines.append(f"- **{variant.upper()}** — N = {best['workers']}, {best['elapsed_seconds']:.3f} с, "
                     f"{best['units_per_second']:.0f} од./с.")
        measured = [baselines[variant, count] for count in WORKERS if (variant, count) in baselines]
        for index, (previous, current) in enumerate(zip(measured, measured[1:]), start=1):
            if current["elapsed_seconds"] >= previous["elapsed_seconds"]:
                extra = ", ".join(str(run["workers"]) for run in measured[index + 1:])
                if extra:
                    lines.append(f"- {variant.upper()} — N = {extra} виміряно до переходу на ранню зупинку.")
                break
    lines.extend([
        "", "![Час переказу від кількості воркерів](time.png)", "",
        "![Пропускна здатність від кількості воркерів](throughput.png)", "",
        "## SIGKILL", "",
        "Поблизу SIGKILL баланс A й Outbox зчитуються одним запитом, а баланс B — окремим.", "",
        "| Варіант | Компонент | A | B | A+B | Pending | Баланс доступної БД під час відмови | "
        "Відновлення, с | Повний час, с | Перезапуск координатора |",
        "|:---|:---|---:|---:|---:|---:|:---|---:|---:|:---|",
    ])
    for variant in VARIANTS:
        for scenario, component in FAILURES.items():
            run = faults[variant, scenario]
            fault = run["fault"]
            checkpoint = fault["before_kill"]
            restart = "так" if fault["coordinator_restarted"] else "ні"
            balance = fault.get("balance_while_database_down")
            available = "—" if balance is None else f"{'B' if scenario == 'kill-source' else 'A'} = {balance}"
            lines.append(f"| {variant.upper()} | {component} | {checkpoint['a']} | {checkpoint['b']} | "
                         f"{checkpoint['sum']} | {checkpoint['outbox_pending']} | {available} | "
                         f"{fault['recovery_seconds']:.3f} | {run['elapsed_seconds']:.3f} | {restart} |")
    lines.extend(["", "Поки координатор був вимкнений, контрольні читання дали такі значення.", ""])
    for variant in VARIANTS:
        down = faults[variant, "kill-service"]["fault"]["while_service_down"]
        lines.append(f"- {variant.upper()} — A = {down['a']}, B = {down['b']}, A+B = {down['sum']}, "
                     f"подій в outbox = {down['outbox_pending']}.")
    lines.extend(["", "Час включає запуск контейнера координатора, а для аварійних сценаріїв — SIGKILL і відновлення. "
                       "Підготовку даних і фінальну звірку виконано поза таймером. Кожна точка — один запуск.",
                  "", f"[Журнал запусків]({source.name}) · [CSV](runs.csv)", ""])
    (output / "SUMMARY.md").write_text("\n".join(lines), encoding="utf-8")
    plot(baselines, output / "time.png", "elapsed_seconds", "Повний час переказу, с")
    plot(baselines, output / "throughput.png", "units_per_second", "Пропускна здатність, одиниць/с")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("runs", nargs="?", type=Path, default=Path("results/runs.jsonl"))
    args = parser.parse_args()
    runs = [json.loads(line) for line in args.runs.read_text(encoding="utf-8").splitlines()]
    summarize(runs, args.runs)
    write_csv(runs, args.runs.parent / "runs.csv")


if __name__ == "__main__":
    main()
