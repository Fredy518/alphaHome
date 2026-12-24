"""Render the static estimate and uncertainty figure from local summaries."""

import json
from pathlib import Path
import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.font_manager import FontProperties

root = Path(__file__).resolve().parent
data = json.loads((root / "summary.json").read_text(encoding="utf8"))
a = data["v2_d5_1m"]
b = data["paired_d5_1m"]
regular = FontProperties(fname="C:/Windows/Fonts/msyh.ttc")
bold = FontProperties(fname="C:/Windows/Fonts/msyhbd.ttc")
dark = "#152F47"
gray = "#50647B"
blue = "#21618F"
teal = "#00796B"
brick = "#B55031"
grid = "#DAE2E8"
fig = plt.figure(figsize=(12.6, 6.0), facecolor="white")


def label(x, y, s, sz=12, c=dark, b=False, ha="left"):
    fig.text(
        x,
        y,
        s,
        ha=ha,
        va="center",
        fontproperties=bold if b else regular,
        fontsize=sz,
        color=c,
    )


label(
    0.036,
    0.927,
    "盈利修正广度的独立排序能力较弱，最低组的表现更值得追踪",
    19,
    dark,
    True,
)
label(
    0.036,
    0.851,
    "申万一级行业  ·  2016 年 1 月至 2026 年 10 月信号  ·  下月第 5 个交易日收盘起持有 1 个月",
    11,
    gray,
)
label(0.036, 0.748, "控制后的平均秩相关", 14, dark, True)
label(0.527, 0.748, "原始广度分组的平均残差收益（百分点）", 14, dark, True)
left = [
    ("原始广度", a["all"]["raw"]["partial"], gray),
    ("仅控价格动量", a["all"]["momentum"]["partial"], blue),
    ("三类全控", a["all"]["all"]["partial"], teal),
    ("2022 年以来", a["late"]["all"]["partial"], blue),
    ("共同样本", b["all"]["all"]["partial"], blue),
]
right = [
    ("全期最高组", a["all"]["fixed"]["high"], gray),
    ("全期最低组", a["all"]["fixed"]["low"], brick),
    ("前段最低组", a["early"]["fixed"]["low"], brick),
    ("后段最低组", a["late"]["fixed"]["low"], brick),
    ("共同样本最低组", b["all"]["fixed"]["low"], brick),
]


def draw(items, x0, x1, axpos, lim, ticks, mult, dec):
    axis = fig.add_axes([axpos, 0.237, 0.241, 0.448])
    axis.set(xlim=lim, ylim=(-0.5, 4.5), yticks=[], xticks=ticks)
    axis.tick_params(labelsize=9, colors=gray, length=0, pad=6)
    axis.spines[:].set_visible(False)
    axis.grid(axis="x", color=grid, lw=0.65)
    axis.axvline(0, color="#8193A2", lw=1.25)
    for j, (name, t, c) in enumerate(items):
        y = 4 - j
        yfig = 0.237 + 0.448 * (y + 0.5) / 5
        v = t["mean"] * mult
        label(x0, yfig, name, 10, dark)
        label(x1, yfig, f"{v:+.{dec}f}", 10, c, True, "right")
        axis.plot(
            [t["lo"] * mult, t["hi"] * mult],
            [y, y],
            color=c,
            lw=2.7,
            solid_capstyle="round",
        )
        axis.scatter([v], [y], s=62, c=c, zorder=5, edgecolor="white", lw=0.9)


draw(left, 0.036, 0.476, 0.147, (-0.068, 0.086), [-0.06, -0.03, 0, 0.03, 0.06], 1, 4)
draw(right, 0.527, 0.961, 0.659, (-0.9, 0.45), [-0.8, -0.4, 0, 0.4], 100, 3)
label(
    0.036,
    0.118,
    "圆点为月均估计，横线为考虑月度相关性的近似 95% 区间。全期 126 个月，前段 68 个月，后段自 2022 年起共 58 个月，共同样本 108 个月。",
    9.4,
    gray,
)
label(
    0.036,
    0.059,
    "三类控制项为价格动量、研报覆盖率与更新比例。右图固定原分组，扣除控制项与当月截面均值，属于事后探索。数据来自 AlphaDB。",
    9.4,
    gray,
)
fig.savefig(root / "breadth_estimates.png", dpi=155)
