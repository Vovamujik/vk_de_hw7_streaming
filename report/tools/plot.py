"""Из корня проекта: uv run --with matplotlib python report/tools/plot.py"""

import csv
from datetime import datetime
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.ticker import MultipleLocator

with open("results/lag.csv", encoding="utf-8") as file:
    rows = list(csv.DictReader(file))
events = Path("logs/run.log").read_text().splitlines()
start = datetime.fromisoformat(rows[0]["time"])


def seconds(value):
    return (datetime.fromisoformat(value) - start).total_seconds()


x = [seconds(r["time"]) for r in rows]
down = next(seconds(e.split()[0]) for e in events if " SIGKILL " in e)
up = next(seconds(e.split()[0]) for e in events if " restart " in e)
fig, ax = plt.subplots(figsize=(9, 3.65), layout="constrained")
ax.axvspan(down, up, color="#f9eddb", lw=0, zorder=-1)
for key, label, color, width in [
    ("remaining", "Осталось записать в Iceberg", "#d48323", 2.8),
    ("lag", "Лаг группы в Kafka", "#14557e", 1.8),
]:
    ax.step(x, [int(r[key]) for r in rows], where="post", lw=width, label=label, color=color)
ax.set(xlim=(0, max(x) + 2), ylim=(-3, 154), ylabel="Вакансии", xlabel="Секунды от первого замера")
ax.yaxis.set_major_locator(MultipleLocator(25))
ax.xaxis.set_major_locator(MultipleLocator(30))
ax.text((up + down) / 2, 104, "Сервис остановлен\n120 секунд", color="#804d11", ha="center", fontsize=10)
ax.text((up + down) / 2, 61, "Лаг 75", ha="center", color="#14557e")
ax.spines[:].set_visible(False)
ax.tick_params(length=0, pad=6)
ax.set_axisbelow(True)
ax.grid(axis="y", color="#dbe4ec", linewidth=0.7)
ax.legend(loc="upper right", frameon=False, fontsize=9)
fig.savefig("report/lag.png", dpi=210)
