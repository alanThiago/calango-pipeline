"""Plot worker capacity and task demand from the autoscaler timeline CSV."""

import argparse
import csv
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.ticker import MaxNLocator

DEFAULT_OUTPUT = Path("docs/report/img/07-autoscaler-timeline.png")
COUNTS = ("workers_atuais", "workers_desejados", "queued", "running")


@dataclass(frozen=True)
class Sample:
    timestamp: datetime
    current: int
    desired: int
    tasks: int


def read_timeline(path: Path, since: datetime | None = None) -> list[Sample]:
    samples = []
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if not {"timestamp", *COUNTS}.issubset(reader.fieldnames or ()):
            raise ValueError("CSV sem as colunas de timestamp, workers e tasks")
        for row in reader:
            timestamp = datetime.fromisoformat(row["timestamp"])
            if since is not None and timestamp < since:
                continue
            if any(not row[field] for field in COUNTS):
                continue  # Failed measurement cycles have no complete sample.
            current, desired, queued, running = (int(row[field]) for field in COUNTS)
            samples.append(Sample(timestamp, current, desired, queued + running))
    if not samples:
        raise ValueError("CSV sem amostras completas no intervalo solicitado")
    return sorted(samples, key=lambda sample: sample.timestamp)


def plot_timeline(samples: list[Sample], output: Path) -> None:
    elapsed = [(sample.timestamp - samples[0].timestamp).total_seconds() / 60 for sample in samples]
    fig = Figure(figsize=(10, 5), layout="constrained")
    FigureCanvasAgg(fig)
    workers = fig.subplots()
    tasks = workers.twinx()
    workers.step(
        elapsed,
        [sample.current for sample in samples],
        where="post",
        label="Workers atuais",
        color="#2155a3",
        linewidth=2.4,
    )
    workers.step(
        elapsed,
        [sample.desired for sample in samples],
        where="post",
        label="Workers desejados",
        color="#107467",
        linestyle="--",
        linewidth=2,
    )
    tasks.step(
        elapsed,
        [sample.tasks for sample in samples],
        where="post",
        label="Tasks (queued + running)",
        color="#ab481c",
        linewidth=1.8,
    )
    workers.set(
        title="Black Friday — capacidade e demanda",
        xlabel="Minutos desde a primeira amostra",
        ylabel="Workers",
        ylim=(
            0,
            max(
                5,
                max(sample.current for sample in samples),
                max(sample.desired for sample in samples),
            )
            + 0.5,
        ),
    )
    tasks.set(ylabel="Tasks", ylim=(0, max(sample.tasks for sample in samples) + 1))
    workers.yaxis.set_major_locator(MaxNLocator(integer=True))
    tasks.yaxis.set_major_locator(MaxNLocator(integer=True))
    workers.grid(axis="y", alpha=0.2)
    lines = workers.lines + tasks.lines
    workers.legend(lines, [line.get_label() for line in lines], loc="upper right")
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, dpi=160)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path, nargs="?", default=Path("autoscaler_timeline.csv"))
    parser.add_argument("--since", type=datetime.fromisoformat, help="início em ISO 8601 com fuso")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    if args.since is not None and args.since.tzinfo is None:
        parser.error("--since precisa incluir o fuso, por exemplo 2026-12-06T23:00:00Z")
    try:
        plot_timeline(read_timeline(args.csv, args.since), args.output)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"Falha ao gerar o gráfico: {exc}\n")
    print(args.output)


if __name__ == "__main__":
    main()
