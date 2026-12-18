"""Unit validation for Grafana 11 provisioning, dashboard JSON, and Demo Mode script."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import yaml

V4_ROOT = Path(__file__).resolve().parents[2]
DATASOURCE_YAML = V4_ROOT / "grafana" / "provisioning" / "datasources" / "postgres.yaml"
DASHBOARDS_YAML = V4_ROOT / "grafana" / "provisioning" / "dashboards" / "dashboards.yaml"
DASHBOARD_JSON = V4_ROOT / "grafana" / "dashboards" / "v4_irrigation_salinity.json"
DEMO_SCRIPT = V4_ROOT / "scripts" / "run_demo_e2e.sh"


def test_grafana_provisioning_yamls_valid() -> None:
    """Validate PostgreSQL datasource and dashboard provider provisioning YAML syntax."""
    ds_cfg = yaml.safe_load(DATASOURCE_YAML.read_text(encoding="utf-8"))
    assert ds_cfg["apiVersion"] == 1
    assert len(ds_cfg["datasources"]) == 1
    ds = ds_cfg["datasources"][0]
    assert ds["uid"] == "v4-postgres"
    assert ds["type"] == "postgres"
    assert ds["access"] == "proxy"
    assert ds["isDefault"] is True
    assert "${POSTGRES_HOST}" in ds["url"]
    assert ds["jsonData"]["postgresVersion"] == 1600

    dash_cfg = yaml.safe_load(DASHBOARDS_YAML.read_text(encoding="utf-8"))
    assert dash_cfg["apiVersion"] == 1
    assert len(dash_cfg["providers"]) == 1
    provider = dash_cfg["providers"][0]
    assert provider["type"] == "file"
    assert provider["options"]["path"] == "/var/lib/grafana/dashboards"


def test_grafana_dashboard_json_panels_and_schema_queries() -> None:
    """Validate dashboard UID, refresh rate, required panels, and SQL schema column accuracy."""
    dashboard = json.loads(DASHBOARD_JSON.read_text(encoding="utf-8"))
    assert dashboard["uid"] == "v4-irrigation-salinity"
    assert dashboard["refresh"] == "5s"
    assert dashboard["timezone"] == "Asia/Ho_Chi_Minh"

    panels = dashboard["panels"]
    assert len(panels) >= 8

    titles = [p["title"] for p in panels]
    assert any("Active Stations" in t for t in titles)
    assert any("Valves ON" in t for t in titles)
    assert any("Fail-Safe" in t for t in titles)
    assert any("Salinity" in t for t in titles)
    assert any("Soil Moisture" in t for t in titles)
    assert any("Valve" in t and "Matrix" in t for t in titles)
    assert any("Latency" in t for t in titles)
    assert any("Breakdown" in t for t in titles)

    all_sql: list[str] = []
    for panel in panels:
        assert panel["datasource"]["uid"] == "v4-postgres"
        for target in panel.get("targets", []):
            assert target["datasource"]["uid"] == "v4-postgres"
            sql = target["rawSql"]
            all_sql.append(sql)
            # Ensure SQL matches 01_init_schema.sql columns (no raw_event_time in PG).
            assert "raw_event_time" not in sql
            if "FROM realtime_decisions" in sql and "valve_command" not in sql:
                assert "updated_at" not in sql

    joined_sql = "\n".join(all_sql)
    assert "station_current_status" in joined_sql
    assert "valve_command" in joined_sql
    assert "realtime_decisions" in joined_sql
    assert "is_failsafe_expired" in joined_sql
    assert "reason_code" in joined_sql

    latency_panel = next(p for p in panels if "Latency" in p["title"])
    steps = latency_panel["fieldConfig"]["defaults"]["thresholds"]["steps"]
    assert any(step.get("value") == 5000 for step in steps)


def test_demo_script_executable_lf_syntax_and_dry_run() -> None:
    """Validate run_demo_e2e.sh permissions, LF line endings, bash syntax, and --dry-run."""
    assert DEMO_SCRIPT.is_file()
    assert os.access(DEMO_SCRIPT, os.X_OK), "run_demo_e2e.sh must be executable"
    raw_bytes = DEMO_SCRIPT.read_bytes()
    assert b"\r\n" not in raw_bytes, "run_demo_e2e.sh must use LF line endings"

    syntax_proc = subprocess.run(
        ["bash", "-n", str(DEMO_SCRIPT)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert syntax_proc.returncode == 0, syntax_proc.stderr

    dry_proc = subprocess.run(
        ["bash", str(DEMO_SCRIPT), "--dry-run"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert dry_proc.returncode == 0, dry_proc.stderr
    for expected in ("Step 1/5", "Step 2/5", "Step 3/5", "Step 4/5", "Step 5/5"):
        assert expected in dry_proc.stdout
