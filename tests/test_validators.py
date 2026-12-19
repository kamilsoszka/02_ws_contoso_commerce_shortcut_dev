"""Positive and negative unit tests for TMDL, PBIR, and notebook hygiene validators."""

from __future__ import annotations

import json
from pathlib import Path

from contoso_analytics.validators import (
    validate_notebooks_hygiene,
    validate_pbir_report,
    validate_tmdl_model,
)


def _write_minimal_valid_tmdl(model_dir: Path) -> None:
    defn = model_dir / "definition"
    tables = defn / "tables"
    tables.mkdir(parents=True)
    (defn / "database.tmdl").write_text("database\n\tcompatibilityLevel: 1606\n", encoding="utf-8")
    (defn / "expressions.tmdl").write_text(
        "expression 'DirectLake - lh' =\n\tlet Source = 1 in Source\n",
        encoding="utf-8",
    )
    (defn / "relationships.tmdl").write_text(
        "relationship rel_del\n\tisActive: false\n\tfromColumn: f.d\n\ttoColumn: d.k\n",
        encoding="utf-8",
    )
    (defn / "model.tmdl").write_text(
        "model Model\n\tdirectLakeBehavior: directLakeOnly\n"
        "annotation __PBI_TimeIntelligenceEnabled = 0\n",
        encoding="utf-8",
    )
    (tables / "gold_dim_store.tmdl").write_text(
        "table gold_dim_store\n"
        "\tcolumn storekey\n\t\tisHidden\n\t\tsummarizeBy: none\n"
        "\tcolumn square_meters\n\t\tformatString: #,0\n\t\tsummarizeBy: none\n"
        "\tcolumn _gold_processed_at_utc\n\t\tisHidden\n",
        encoding="utf-8",
    )
    (tables / "gold_measures.tmdl").write_text(
        "table gold_measures\n"
        "\tmeasure 'Delivered Net Sales' = CALCULATE([Net Sales], USERELATIONSHIP(f[d], d[k]))\n",
        encoding="utf-8",
    )


def test_validate_tmdl_model_positive(tmp_path: Path):
    model_dir = tmp_path / "model.SemanticModel"
    _write_minimal_valid_tmdl(model_dir)
    assert validate_tmdl_model(model_dir) == []


def test_validate_tmdl_model_negative_catches_regressions(tmp_path: Path):
    model_dir = tmp_path / "model.SemanticModel"
    _write_minimal_valid_tmdl(model_dir)
    defn = model_dir / "definition"
    (defn / "model.tmdl").write_text(
        "model Model\nannotation __PBI_TimeIntelligenceEnabled = 1\n",
        encoding="utf-8",
    )
    (defn / "expressions.tmdl").write_text(
        "annotation PBI_RemovedChildren = []\n",
        encoding="utf-8",
    )
    (defn / "tables/gold_dim_store.tmdl").write_text(
        "table gold_dim_store\n"
        "\tcolumn storekey\n\t\tsummarizeBy: sum\n"
        "\tcolumn square_meters\n\t\tformatString: \\$#,0\n"
        "\tcolumn _gold_processed_at_utc\n\t\tsummarizeBy: none\n",
        encoding="utf-8",
    )
    (defn / "tables/gold_measures.tmdl").write_text(
        "table gold_measures\n\tmeasure 'Net Sales' = SUM(f[x])\n",
        encoding="utf-8",
    )
    errors = validate_tmdl_model(model_dir)
    assert len(errors) >= 6


def _write_minimal_valid_pbir(report_dir: Path) -> None:
    page_dir = report_dir / "definition/pages/pg_1"
    vis1 = page_dir / "visuals/hdr_1"
    vis2 = page_dir / "visuals/tbl_1"
    vis1.mkdir(parents=True)
    vis2.mkdir(parents=True)

    (report_dir / "definition.pbir").write_text("{}", encoding="utf-8")
    (report_dir / "definition/report.json").write_text("{}", encoding="utf-8")
    (report_dir / "definition/pages/pages.json").write_text(
        json.dumps({"pageOrder": ["pg_1"], "activePageName": "pg_1"}),
        encoding="utf-8",
    )
    (page_dir / "page.json").write_text(
        json.dumps({"name": "pg_1", "displayName": "Overview", "width": 1280, "height": 720}),
        encoding="utf-8",
    )
    (vis1 / "visual.json").write_text(
        json.dumps(
            {
                "name": "hdr_1",
                "position": {"x": 0, "y": 0, "w": 1280, "width": 1280, "height": 56, "z": 0},
                "visual": {
                    "visualType": "textbox",
                    "objects": {
                        "general": [
                            {"properties": {"paragraphs": [{"textRuns": [{"value": "Overview"}]}]}}
                        ]
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    (vis2 / "visual.json").write_text(
        json.dumps(
            {
                "name": "tbl_1",
                "position": {"x": 16, "y": 460, "width": 600, "height": 250, "z": 10},
                "visual": {
                    "visualType": "tableEx",
                    "query": {
                        "queryState": {
                            "Values": {
                                "projections": [
                                    {
                                        "field": {"Column": {"Property": "productname"}},
                                        "displayName": "Product",
                                    }
                                ]
                            }
                        }
                    },
                },
            }
        ),
        encoding="utf-8",
    )


def test_validate_pbir_report_positive(tmp_path: Path):
    report_dir = tmp_path / "rep.Report"
    _write_minimal_valid_pbir(report_dir)
    assert validate_pbir_report(report_dir) == []


def test_validate_pbir_report_negative_overlap_bounds_raw_col(tmp_path: Path):
    report_dir = tmp_path / "rep.Report"
    _write_minimal_valid_pbir(report_dir)
    vis2 = report_dir / "definition/pages/pg_1/visuals/tbl_1/visual.json"
    vis3 = report_dir / "definition/pages/pg_1/visuals/tbl_2"
    vis3.mkdir(parents=True)
    vis2.write_text(
        json.dumps(
            {
                "name": "tbl_1",
                "position": {"x": 16, "y": 460, "width": 1300, "height": 200, "z": 10},
                "visual": {
                    "visualType": "tableEx",
                    "query": {
                        "queryState": {
                            "Values": {
                                "projections": [{"field": {"Column": {"Property": "productname"}}}]
                            }
                        }
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    (vis3 / "visual.json").write_text(
        json.dumps(
            {
                "name": "tbl_2",
                "position": {"x": 100, "y": 470, "width": 300, "height": 245, "z": 10},
                "visual": {"visualType": "tableEx"},
            }
        ),
        encoding="utf-8",
    )
    errors = validate_pbir_report(report_dir)
    assert any("out of bounds" in e for e in errors)
    assert any("too short" in e for e in errors)
    assert any("without displayName" in e for e in errors)
    assert any("overlapping" in e for e in errors)


def test_validate_notebooks_hygiene_positive_and_negative(tmp_path: Path):
    nb = tmp_path / "01_test.Notebook"
    nb.mkdir()
    content = nb / "notebook-content.py"

    content.write_text(
        '# META "default_lakehouse": "1b8cfaa0-9a53-45f8-9c1c-dd0aa4a7c09d"\n'
        "import sempy.fabric as fabric\nclient = fabric.FabricRestClient()\n",
        encoding="utf-8",
    )
    assert validate_notebooks_hygiene(tmp_path) == []

    content.write_text(
        'WORKSPACE_ID = "71d36168-3a0c-4516-b47f-e0f1a71660bc"\n'
        'token = notebookutils.credentials.getToken("pbi")\n'
        'headers = {"Authorization": f"Bearer {token}"}\n',
        encoding="utf-8",
    )
    errors = validate_notebooks_hygiene(tmp_path)
    assert len(errors) == 3


def test_validate_tmdl_model_catches_shallow_multiline_dax(tmp_path: Path):
    model_dir = tmp_path / "model.SemanticModel"
    _write_minimal_valid_tmdl(model_dir)
    (model_dir / "definition/tables/gold_measures.tmdl").write_text(
        "table gold_measures\n"
        "\tmeasure 'Delivered Net Sales' =\n"
        "\t\tCALCULATE([Net Sales], USERELATIONSHIP(f[d], d[k]))\n"
        "\t\tformatString: $#,0.00\n",
        encoding="utf-8",
    )
    errors = validate_tmdl_model(model_dir)
    assert any("multi-line DAX" in e for e in errors)


def test_repository_artifacts_pass_all_validators():
    repo_root = Path(__file__).resolve().parents[1]
    assert validate_notebooks_hygiene(repo_root) == []
    assert validate_tmdl_model(repo_root / "02_sm_contoso_commerce.SemanticModel") == []
    assert validate_pbir_report(repo_root / "02_rp_contoso_commerce_executive.Report") == []
