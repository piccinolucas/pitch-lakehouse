from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

from pitch_lakehouse.core.lake import Lake
from pitch_lakehouse.core.observability import markdown_report
from pitch_lakehouse.engines import AVAILABLE_ENGINES, get_engine
from pitch_lakehouse.pipeline.runner import RunConfig, maintain, run_pipeline


def _season(value: str) -> tuple[int, int]:
    competition, season = value.split(":")
    return int(competition), int(season)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pitch", description="Engine-agnostic football lakehouse")
    parser.add_argument("--lake", default=os.environ.get("PITCH_LAKE", "lake"), help="Lake root")
    parser.add_argument("--engine", choices=AVAILABLE_ENGINES, default="polars")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="Ingest sources and refresh silver + gold")
    run.add_argument(
        "--statsbomb",
        type=_season,
        action="append",
        default=[],
        metavar="COMP:SEASON",
        help="StatsBomb competition and season ids, e.g. 43:106 (FIFA World Cup 2022)",
    )
    run.add_argument("--max-matches", type=int, help="Limit StatsBomb matches (quick demos)")
    run.add_argument(
        "--football-data",
        action="append",
        default=[],
        metavar="CODE",
        help="football-data.org competition code, e.g. PD, PL. Needs FOOTBALL_DATA_TOKEN",
    )
    run.add_argument("--fixtures", type=Path, help="Read sources from this folder (offline)")
    run.add_argument("--summary", type=Path, help="Append a markdown run report to this file")

    maint = sub.add_parser("maintain", help="OPTIMIZE / Z-ORDER / VACUUM every table")
    maint.add_argument("--retention-hours", type=int, default=168)

    sub.add_parser("mcp", help="Serve the gold layer to AI assistants over MCP (stdio)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    # logs go to stderr, so stdout carries only the report
    # los logs van a stderr, así stdout lleva solo el reporte
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    lake = Lake(args.lake)

    if args.command == "mcp":
        from pitch_lakehouse.mcp_server import serve

        serve(lake)
        return 0

    engine = get_engine(args.engine)

    if args.command == "maintain":
        for table in maintain(engine, lake, args.retention_hours):
            print(f"maintained {table}")
        return 0

    config = RunConfig(
        statsbomb=args.statsbomb,
        max_matches=args.max_matches,
        football_data=args.football_data,
        football_data_token=os.environ.get("FOOTBALL_DATA_TOKEN"),
        fixtures_dir=args.fixtures,
    )
    runs = run_pipeline(engine, lake, config)
    report = markdown_report(runs)
    print(report)
    if args.summary:
        with args.summary.open("a", encoding="utf-8") as handle:
            handle.write(f"## Lakehouse refresh ({engine.name})\n\n{report}\n")
    return 1 if any(r.status == "failed" for r in runs) else 0


if __name__ == "__main__":
    sys.exit(main())
