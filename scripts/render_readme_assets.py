# README charts, read from gold through the same catalog the MCP server uses.
# Gráficos del README, leídos de gold con el mismo catálogo que usa el servidor MCP.
# python scripts/render_readme_assets.py --lake lake --out docs/img

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.patches import Arc, Circle, Rectangle  # noqa: E402

from pitch_lakehouse.core.lake import Lake  # noqa: E402
from pitch_lakehouse.mcp_server import GoldCatalog  # noqa: E402

BG, LINE, TEXT, MUTED = "#0d1117", "#3b4452", "#e6edf3", "#8b949e"
HOME, AWAY = "#6cace4", "#ef4135"
plt.rcParams.update({"font.family": ["Inter", "DejaVu Sans"], "text.color": TEXT})


def draw_pitch(ax) -> None:
    # StatsBomb pitch: 120 x 80, origin top-left
    # cancha de StatsBomb: 120 x 80, origen arriba a la izquierda
    ax.set_facecolor(BG)
    kw = {"fill": False, "edgecolor": LINE, "linewidth": 1.2}
    ax.add_patch(Rectangle((0, 0), 120, 80, **kw))
    ax.plot([60, 60], [0, 80], color=LINE, linewidth=1.2)
    ax.add_patch(Circle((60, 40), 10, **kw))
    for x0, sign in ((0, 1), (120, -1)):
        ax.add_patch(Rectangle((x0 if sign == 1 else x0 - 18, 18), 18, 44, **kw))
        ax.add_patch(Rectangle((x0 if sign == 1 else x0 - 6, 30), 6, 20, **kw))
        ax.add_patch(
            Arc(
                (x0 + 12 * sign, 40),
                20,
                20,
                theta1=-53 if sign == 1 else 127,
                theta2=53 if sign == 1 else 233,
                edgecolor=LINE,
                linewidth=1.2,
            )
        )
    ax.set_xlim(-2, 122)
    ax.set_ylim(82, -2)
    ax.set_aspect("equal")
    ax.axis("off")


def shot_map(catalog: GoldCatalog, out: Path) -> None:
    final = catalog.query(
        "SELECT match_id, team, opponent, goals, xg FROM team_xg_by_match WHERE stage = 'Final' ORDER BY team"
    )["rows"]
    if not final:
        return
    match_id = final[0]["match_id"]
    shots = catalog.query(
        f"SELECT team, x, y, xg, is_goal FROM shot_map WHERE match_id = {match_id}", limit=500
    )["rows"]
    home, away = final[0], final[1]

    fig, ax = plt.subplots(figsize=(12, 7.4), facecolor=BG)
    draw_pitch(ax)
    for team, color, mirror in ((home["team"], HOME, False), (away["team"], AWAY, True)):
        for s in (s for s in shots if s["team"] == team):
            x, y = (120 - s["x"], 80 - s["y"]) if mirror else (s["x"], s["y"])
            ax.scatter(
                x,
                y,
                s=60 + 1400 * s["xg"],
                color=color if s["is_goal"] else "none",
                edgecolors=color,
                linewidths=1.6,
                alpha=0.9 if s["is_goal"] else 0.75,
                zorder=3,
            )
    fig.text(0.05, 0.93, f"{home['team']}  vs  {away['team']}", fontsize=22, weight="bold")
    fig.text(
        0.05,
        0.885,
        "FIFA World Cup 2022 Final · every shot, sized by xG · shoot-out excluded",
        fontsize=12,
        color=MUTED,
    )
    for x, team, color in ((0.30, away, AWAY), (0.70, home, HOME)):
        fig.text(
            x,
            0.07,
            f"{team['team']}   {team['goals']} goals · {team['xg']:.2f} xG",
            ha="center",
            fontsize=13,
            color=color,
            weight="bold",
        )
    legend = [
        Line2D([], [], marker="o", linestyle="", markersize=10, color=MUTED, label="Goal"),
        Line2D(
            [],
            [],
            marker="o",
            linestyle="",
            markersize=10,
            markerfacecolor="none",
            markeredgecolor=MUTED,
            label="No goal",
        ),
    ]
    ax.legend(
        handles=legend,
        loc="upper right",
        bbox_to_anchor=(1.0, 1.1),
        ncol=2,
        frameon=False,
        labelcolor=MUTED,
        fontsize=11,
    )
    fig.text(
        0.95,
        0.02,
        "data: StatsBomb Open Data · built by pitch-lakehouse",
        ha="right",
        fontsize=9,
        color=MUTED,
    )
    fig.savefig(out / "shot_map_final.png", dpi=160, facecolor=BG, bbox_inches="tight")
    plt.close(fig)


def finishing_chart(catalog: GoldCatalog, out: Path) -> None:
    rows = catalog.query(
        "SELECT player, team, goals, xg FROM player_shooting ORDER BY xg DESC, goals DESC", limit=10
    )["rows"][::-1]
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(11, 6.4), facecolor=BG)
    ax.set_facecolor(BG)
    for i, r in enumerate(rows):
        above = r["goals"] >= r["xg"]
        ax.plot([r["xg"], r["goals"]], [i, i], color=HOME if above else AWAY, linewidth=3, alpha=0.6)
        ax.scatter(r["xg"], i, s=90, color=MUTED, zorder=3)
        ax.scatter(r["goals"], i, s=110, color=HOME if above else AWAY, zorder=4)
    ax.set_yticks(range(len(rows)), [r["player"] for r in rows])
    ax.tick_params(colors=TEXT, labelsize=11, length=0)
    ax.xaxis.grid(True, color=LINE, linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ax.spines.values():
        side.set_visible(False)
    ax.set_xlabel("goals", color=MUTED)
    fig.text(0.02, 0.95, "Who beat their expected goals?", fontsize=20, weight="bold")
    fig.text(
        0.02,
        0.905,
        "Top 10 by xG, World Cup 2022 · grey = xG, colour = goals (blue above expectation, red below)",
        fontsize=11.5,
        color=MUTED,
    )
    fig.savefig(out / "finishing_vs_xg.png", dpi=160, facecolor=BG, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", default="lake")
    parser.add_argument("--out", type=Path, default=Path("docs/img"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    catalog = GoldCatalog(Lake(args.lake))
    shot_map(catalog, args.out)
    finishing_chart(catalog, args.out)


if __name__ == "__main__":
    main()
