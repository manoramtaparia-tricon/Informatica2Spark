"""Command line: infa2spark convert <export.xml> --out <folder>"""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys

from .parser.powercenter_xml import parse_file, ParseError
from .ir.builder import build_pipeline
from .ir.export import to_yaml, to_flow_markdown
from .codegen.generator import generate
from .packaging import notebook, report, testgen


def convert(xml_path: str | Path, out_dir: str | Path, name: str | None = None, ai=None) -> Path:
    export = parse_file(xml_path)
    pipeline = build_pipeline(export)
    if name:
        pipeline.name = name
    gp = generate(pipeline, ai=ai)

    folder = Path(out_dir) / pipeline.name
    (folder / "tests").mkdir(parents=True, exist_ok=True)
    nb_name = "pipeline.py"
    (folder / nb_name).write_text(notebook.render(gp), encoding="utf-8")
    (folder / "pipeline.ir.yaml").write_text(to_yaml(pipeline), encoding="utf-8")
    (folder / "flow.md").write_text(to_flow_markdown(pipeline), encoding="utf-8")
    (folder / "conversion_report.md").write_text(report.render(gp), encoding="utf-8")
    (folder / "connections.template.yaml").write_text(report.connections_template(gp), encoding="utf-8")
    test_name = "test_" + "".join(c if c.isalnum() else "_" for c in pipeline.name.lower()) + "_generated.py"
    (folder / "tests" / test_name).write_text(testgen.render(gp, nb_name), encoding="utf-8")
    return folder, gp


def _inspect(xml_path: str) -> None:
    pipeline = build_pipeline(parse_file(xml_path))
    print(f"{pipeline.name}  (mapping {pipeline.mapping})")
    for i, n in enumerate(pipeline.nodes.values(), 1):
        ups = ", ".join(n.upstream) or "-"
        print(f"  {i:>2}. {n.id:<45} {n.informatica_type:<30} <- {ups}")
    if pipeline.warnings:
        print("Warnings:")
        for w in pipeline.warnings:
            print(f"  - {w}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="infa2spark", description="Convert IICS mapping XML exports to Databricks notebooks.")
    sub = ap.add_subparsers(dest="command", required=True)
    c = sub.add_parser("convert", help="convert one or more XML exports")
    c.add_argument("xml", nargs="+", help="IICS 'Download Mapping XML' files")
    c.add_argument("--out", default="output", help="output folder (default: output)")
    c.add_argument("--name", help="override the pipeline folder name (single file only)")
    c.add_argument("--strict", action="store_true", help="exit with code 2 if anything is not converted")
    c.add_argument("--ai", action="store_true",
                   help="use a language model for transformations that have no rule (needs ANTHROPIC_API_KEY)")
    c.add_argument("--ai-provider", choices=["anthropic", "groq"], default=os.environ.get("INFA2SPARK_AI_PROVIDER", "anthropic"),
                   help="anthropic (ANTHROPIC_API_KEY) or groq (GROQ_API_KEY, free tier available)")
    c.add_argument("--ai-model", help="model name (default: INFA2SPARK_AI_MODEL, else claude-sonnet-5-5 / openai/gpt-oss-120b)")
    c.add_argument("--ai-cache", default="ai_cache", help="folder that remembers AI answers so reruns match (default: ai_cache)")
    c.add_argument("--ai-validate", choices=["spark", "syntax"], default="spark",
                   help="spark: also run the AI code on made-up data (needs pyspark); syntax: static checks only")
    i = sub.add_parser("inspect", help="print the transformations of an export in execution order")
    i.add_argument("xml")
    args = ap.parse_args(argv)

    if args.command == "inspect":
        _inspect(args.xml)
        return 0

    ai = None
    if args.ai:
        from .ai import AIConverter, make_client, AIConfigError
        try:
            ai = AIConverter(make_client(args.ai_provider, args.ai_model), cache_dir=args.ai_cache, validate=args.ai_validate)
        except AIConfigError as exc:
            print(f"ERROR {exc}", file=sys.stderr)
            return 1
        if ai.downgraded:
            print("NOTE pyspark is not installed: AI code gets static checks only, it is not run on test data.", file=sys.stderr)

    incomplete = False
    for xml in args.xml:
        try:
            folder, gp = convert(xml, args.out, args.name if len(args.xml) == 1 else None, ai=ai)
        except ParseError as exc:
            print(f"ERROR {exc}", file=sys.stderr)
            incomplete = True
            continue
        state = "complete" if gp.fully_converted else "INCOMPLETE (see conversion_report.md)"
        print(f"{xml} -> {folder}  [{state}]")
        incomplete |= not gp.fully_converted
    return 2 if (incomplete and args.strict) else 0


if __name__ == "__main__":
    sys.exit(main())
