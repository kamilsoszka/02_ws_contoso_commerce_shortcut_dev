"""Static validators for Fabric TMDL semantic models, PBIR reports, and notebook hygiene."""

from __future__ import annotations

import json
import re
from pathlib import Path

FORBIDDEN_NOTEBOOK_PATTERNS: list[tuple[str, str]] = [
    (r"\bgetpass\b", "Interactive getpass() call"),
    (r"\binput\s*\(", "Interactive input() call"),
    (r"notebookutils\.credentials\.getToken", "Direct token extraction in notebook"),
    (r"Bearer\s+\{?[A-Za-z0-9_.-]+\}?", "Manual Authorization Bearer header"),
    (
        r"^(WORKSPACE_ID|REPORT_ID)\s*=\s*['\"][0-9a-f-]{36}['\"]",
        "Hardcoded Fabric GUID constant",
    ),
    (r"/v1/operations/[0-9a-f-]{36}", "Hardcoded historical LRO operation URL"),
]

NON_CURRENCY_NUMERIC_COLUMNS: set[str] = {
    "square_meters",
    "weight",
    "age",
    "latitude",
    "longitude",
}

DISPLAY_NAME_VISUAL_TYPES: set[str] = {
    "tableEx",
    "donutChart",
    "lineChart",
    "clusteredBarChart",
    "clusteredColumnChart",
    "lineClusteredColumnComboChart",
    "slicer",
}

SNAKE_CASE_RE = re.compile(r"^[a-z0-9]+(_[a-z0-9]+)+$")


def validate_notebooks_hygiene(repo_root: Path) -> list[str]:
    """Scan all Fabric notebook-content.py files for hardcoded secrets, tokens, and GUIDs."""
    errors: list[str] = []
    notebooks = sorted(repo_root.glob("*.Notebook/notebook-content.py"))
    if not notebooks:
        return ["No Fabric *.Notebook/notebook-content.py files found."]

    for nb_path in notebooks:
        lines = nb_path.read_text(encoding="utf-8").splitlines()
        for line_no, line in enumerate(lines, start=1):
            stripped = line.strip()
            if stripped.startswith("# META"):
                continue
            for pattern, desc in FORBIDDEN_NOTEBOOK_PATTERNS:
                if re.search(pattern, stripped):
                    errors.append(f"{nb_path.name}:{line_no}: {desc} ({stripped[:80]})")
    return errors


def _parse_tmdl_blocks(tmdl_text: str) -> dict[str, list[str]]:
    """Split a table TMDL file into indented column/measure/partition blocks."""
    blocks: dict[str, list[str]] = {}
    current_key: str | None = None
    for line in tmdl_text.splitlines():
        stripped = line.strip()
        if stripped.startswith(("column ", "measure ", "partition ")):
            current_key = stripped
            blocks[current_key] = [line]
        elif current_key is not None:
            blocks[current_key].append(line)
    return blocks


def _leading_indent_len(line: str) -> int:
    return len(line) - len(line.lstrip("\t "))


def validate_tmdl_model(model_dir: Path) -> list[str]:
    """Validate TMDL hygiene: AutoDateTime OFF, DirectLakeOnly, hidden keys, clean formats."""
    errors: list[str] = []
    defn_dir = model_dir / "definition"
    for required in ("model.tmdl", "relationships.tmdl", "expressions.tmdl", "database.tmdl"):
        if not (defn_dir / required).exists():
            errors.append(f"Missing required TMDL file: definition/{required}")
    if errors:
        return errors

    model_text = (defn_dir / "model.tmdl").read_text(encoding="utf-8")
    if "__PBI_TimeIntelligenceEnabled = 1" in model_text:
        errors.append("Auto Date/Time is enabled (__PBI_TimeIntelligenceEnabled = 1).")
    if "__PBI_TimeIntelligenceEnabled = 0" not in model_text:
        errors.append("Missing explicit __PBI_TimeIntelligenceEnabled = 0 in model.tmdl.")
    if "directLakeBehavior: directLakeOnly" not in model_text:
        errors.append("Missing 'directLakeBehavior: directLakeOnly' in model.tmdl.")

    expr_text = (defn_dir / "expressions.tmdl").read_text(encoding="utf-8")
    if "PBI_RemovedChildren" in expr_text:
        errors.append("expressions.tmdl still contains bloated PBI_RemovedChildren annotation.")

    rel_text = (defn_dir / "relationships.tmdl").read_text(encoding="utf-8")
    has_inactive_rel = "isActive: false" in rel_text

    tables_dir = defn_dir / "tables"
    table_files = sorted(tables_dir.glob("*.tmdl"))
    if not table_files:
        errors.append("No table TMDL files found under definition/tables/.")
        return errors

    measures_text = ""
    prop_prefixes = (
        "formatString:",
        "displayFolder:",
        "lineageTag:",
        "changedProperty",
        "annotation ",
    )
    for tbl_path in table_files:
        text = tbl_path.read_text(encoding="utf-8")
        if tbl_path.name == "gold_measures.tmdl":
            measures_text = text

        blocks = _parse_tmdl_blocks(text)
        for header, lines in blocks.items():
            if header.startswith("measure "):
                header_indent = _leading_indent_len(lines[0])
                for line in lines[1:]:
                    s = line.strip()
                    if not s or s.startswith("///"):
                        continue
                    if s.startswith(prop_prefixes):
                        break
                    if _leading_indent_len(line) <= header_indent + 1:
                        errors.append(
                            f"{tbl_path.name}: multi-line DAX in '{header}' must be "
                            "indented deeper than property lines."
                        )
                        break
                continue

            if not header.startswith("column "):
                continue
            col_name = header.removeprefix("column ").strip().strip("'")
            block_str = "\n".join(lines)

            if col_name == "_gold_processed_at_utc" and "isHidden" not in block_str:
                errors.append(f"{tbl_path.name}: technical column '{col_name}' must be isHidden.")

            if (
                col_name.endswith("key") or col_name in {"orderkey", "linenumber"}
            ) and "isHidden" not in block_str:
                errors.append(f"{tbl_path.name}: key column '{col_name}' must be isHidden.")

            if tbl_path.name == "gold_fact_sales.tmdl" and "isHidden" not in block_str:
                errors.append(f"{tbl_path.name}: fact column '{col_name}' must be isHidden.")

            if col_name in NON_CURRENCY_NUMERIC_COLUMNS and "\\$" in block_str:
                errors.append(
                    f"{tbl_path.name}: non-currency column '{col_name}' uses USD currency format."
                )

            if (
                col_name in {"age", "latitude", "longitude", "margin_percentage"}
                and "summarizeBy: sum" in block_str
            ):
                errors.append(
                    f"{tbl_path.name}: column '{col_name}' must not use summarizeBy: sum."
                )

    if has_inactive_rel and "USERELATIONSHIP" not in measures_text:
        errors.append(
            "Inactive relationship exists in relationships.tmdl, "
            "but no USERELATIONSHIP measure is defined."
        )

    return errors


def _iter_projections(visual: dict) -> list[dict]:
    projections: list[dict] = []
    query_state = visual.get("query", {}).get("queryState", {})
    for bucket in query_state.values():
        projections.extend(bucket.get("projections", []))
    return projections


def validate_pbir_report(report_dir: Path) -> list[str]:
    """Validate PBIR JSON structure, canvas bounds, overlap, headers, and UX quality."""
    errors: list[str] = []
    if not (report_dir / "definition.pbir").exists():
        return ["Missing definition.pbir"]

    pages_meta_path = report_dir / "definition/pages/pages.json"
    if not pages_meta_path.exists():
        return ["Missing definition/pages/pages.json"]

    pages_meta = json.loads(pages_meta_path.read_text(encoding="utf-8"))
    page_order = pages_meta.get("pageOrder", [])
    if not page_order:
        return ["pages.json has empty pageOrder."]
    if pages_meta.get("activePageName") not in page_order:
        errors.append("pages.json activePageName is not in pageOrder.")

    for page_id in page_order:
        page_dir = report_dir / "definition/pages" / page_id
        page_json_path = page_dir / "page.json"
        if not page_json_path.exists():
            errors.append(f"Missing page.json for page '{page_id}'.")
            continue

        page_data = json.loads(page_json_path.read_text(encoding="utf-8"))
        width = page_data.get("width", 0)
        height = page_data.get("height", 0)
        if width != 1280 or height != 720:
            errors.append(f"Page '{page_id}' has canvas {width}x{height}; expected 1280x720.")

        boxes_by_z: dict[int, list[tuple[str, int, int, int, int]]] = {}
        page_display_name = page_data.get("displayName", "")
        header_text = ""

        for vis_path in sorted((page_dir / "visuals").glob("*/visual.json")):
            vis = json.loads(vis_path.read_text(encoding="utf-8"))
            vname = vis.get("name", vis_path.parent.name)
            pos = vis.get("position", {})
            x, y, w, h = (
                pos.get("x", -1),
                pos.get("y", -1),
                pos.get("width", 0),
                pos.get("height", 0),
            )
            z = pos.get("z", 0)

            if x < 0 or y < 0 or w <= 0 or h <= 0 or x + w > width or y + h > height:
                errors.append(
                    f"Page '{page_id}' visual '{vname}' out of bounds: ({x},{y},{w},{h})."
                )

            boxes_by_z.setdefault(z, []).append((vname, x, y, x + w, y + h))

            vbody = vis.get("visual", {})
            vtype = vbody.get("visualType", "")

            if vtype == "textbox" and vname.startswith("hdr"):
                paragraphs = (
                    vbody.get("objects", {})
                    .get("general", [{}])[0]
                    .get("properties", {})
                    .get("paragraphs", [])
                )
                if paragraphs:
                    runs = paragraphs[0].get("textRuns", [])
                    header_text = "".join(r.get("value", "") for r in runs)

            for proj in _iter_projections(vbody):
                field = proj.get("field", {})
                if "Column" in field:
                    prop = field["Column"].get("Property", "")
                    display_name = proj.get("displayName")
                    if (SNAKE_CASE_RE.match(prop) or prop.islower()) and not display_name:
                        if vtype in DISPLAY_NAME_VISUAL_TYPES:
                            errors.append(
                                f"Page '{page_id}' visual '{vname}' ({vtype}) exposes raw "
                                f"column '{prop}' without displayName."
                            )

            if vtype == "tableEx" and h < 246:
                errors.append(
                    f"Page '{page_id}' table '{vname}' height={h}px is too short for "
                    "Top 5 + Total without scrollbar (expected >= 246)."
                )

        if header_text and page_display_name and page_display_name not in header_text:
            errors.append(
                f"Page '{page_id}' header '{header_text}' does not match "
                f"displayName '{page_display_name}'."
            )

        for z_val, boxes in boxes_by_z.items():
            for i, (n1, x1a, y1a, x1b, y1b) in enumerate(boxes):
                for n2, x2a, y2a, x2b, y2b in boxes[i + 1 :]:
                    if x1a < x2b and x1b > x2a and y1a < y2b and y1b > y2a:
                        errors.append(
                            f"Page '{page_id}' overlapping visuals at z={z_val}: '{n1}' and '{n2}'."
                        )

    return errors
