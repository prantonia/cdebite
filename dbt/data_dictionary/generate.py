"""Generate dbt YAML + Markdown data dictionary from spec.py.

Usage: python generate.py <dbt_project_dir>
"""
import os
import sys

import yaml

from spec import META_COLS, MODEL_TESTS, OWNERS, SOURCES, STAGING


class Dumper(yaml.SafeDumper):
    def increase_indent(self, flow=False, indentless=False):  # indent lists under keys
        return super().increase_indent(flow, False)


def dump(obj, path, header):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(header)
        yaml.dump(obj, f, Dumper=Dumper, sort_keys=False, allow_unicode=True, width=120)


def owner(src, table):
    return OWNERS.get(table, OWNERS.get(src))


HEADER = "# Generated from data_dictionary/spec.py — edit the spec, then rerun generate.py\n"


def build(root):
    md = ["# CDEBite data dictionary", "",
          "Generated from `data_dictionary/spec.py`, the same spec that produces the dbt YAML. "
          "PII levels: **high** = identifies or locates a person, **low** = indirect, **none**.", ""]

    for src, sdef in SOURCES.items():
        is_sheets = src == "sheets"
        cfg = {"loaded_at_field": "_loaded_at",
               "meta": {"owner": OWNERS.get(src, "see table")}}
        # Warn only: change detection skips unchanged data, so a quiet source keeps an old _loaded_at
        # even though the pipeline checked it today (pipeline health is in ops.ingestion_audit).
        # Sheets are static datasets (confirmed by CDEBite), so they have no freshness check.
        cfg["freshness"] = None if is_sheets else {"warn_after": {"count": 24, "period": "hour"}}
        tables = []
        md += [f"## Source: `{src}`", "", sdef["description"], ""]
        for name, desc, cols, issues in sdef["tables"]:
            pii = sorted({c[3] for c in cols} - {"none"})
            tables.append({
                "name": name,
                "identifier": f"{src}__{name}",
                "description": desc,
                "config": {"meta": {"owner": owner(src, name), "contains_pii": bool(pii), "known_issues": issues}},
                "columns": [{"name": c, "data_type": t, "description": d, "config": {"meta": {"pii": p}}}
                            for c, t, d, p in cols + [m for m in META_COLS]],
            })
            md += [f"### `raw.{src}__{name}` — {desc}", "",
                   f"Owner: {owner(src, name)} · Known issues: {issues}", "",
                   "| Column | Raw type | PII | Description |", "|---|---|---|---|"]
            md += [f"| `{c}` | {t} | {p} | {d} |" for c, t, d, p in cols]
            md.append("")
        dump({"version": 2, "sources": [{"name": src, "schema": "raw", "description": sdef["description"],
                                         "config": cfg, "tables": tables}]},
             f"{root}/models/staging/{src}/_{src}__sources.yml", HEADER)

        models = []
        md += [f"## Staging models: `{src}`", ""]
        for mname, mdesc, table, cols in STAGING[src]:
            pii = any(c[3] != "none" for c in cols)
            m = {"name": mname, "description": mdesc,
                 "config": {"meta": {"owner": owner(src, table), "contains_pii": pii, "source_table": f"{src}.{table}"}}}
            if mname in MODEL_TESTS:
                m["data_tests"] = MODEL_TESTS[mname]
            m["columns"] = []
            for c, t, d, p, tests in cols:
                col = {"name": c, "data_type": t, "description": d, "config": {"meta": {"pii": p}}}
                if tests:
                    col["data_tests"] = tests
                m["columns"].append(col)
            models.append(m)
            md += [f"### `staging.{mname}`", "", mdesc, "",
                   "| Column | Type | PII | Description | Tests |", "|---|---|---|---|---|"]
            for c, t, d, p, tests in cols:
                tnames = ", ".join(x if isinstance(x, str) else next(iter(x)) for x in tests) or "—"
                md.append(f"| `{c}` | {t} | {p} | {d} | {tnames} |")
            if mname in MODEL_TESTS:
                md.append("")
                md.append("Model tests: " + "; ".join(f"`{next(iter(t))}`" for t in MODEL_TESTS[mname]))
            md.append("")
        dump({"version": 2, "models": models}, f"{root}/models/staging/{src}/_{src}__models.yml", HEADER)

    md += ["## Load metadata columns (every raw table)", "", "| Column | Type | Description |", "|---|---|---|"]
    md += [f"| `{c}` | {t} | {d} |" for c, t, d, _ in META_COLS]
    os.makedirs(f"{root}/docs", exist_ok=True)
    with open(f"{root}/docs/data_dictionary.md", "w") as f:
        f.write("\n".join(md) + "\n")


if __name__ == "__main__":
    build(sys.argv[1] if len(sys.argv) > 1 else ".")
