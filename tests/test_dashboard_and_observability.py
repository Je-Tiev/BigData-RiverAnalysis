"""Unit and Integration Tests for Visualization, Observability & UI Quality Assurance.

Validates Dashboard helper functions, GIS network state generators, Prometheus
scrape configuration, Grafana dashboards, zero-emoji UI standards, raw code
anti-leakage guards, Vietnamese plain-language metadata, and export reports.
"""

import io
import json
import os
import re
import sys
import unittest
from pathlib import Path

import openpyxl

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from src.contracts.river_schema import PHYSICAL_LIMITS, REFERENCE_STATIONS
from src.dashboard.app import generate_recent_series, get_current_network_state
from src.dashboard.services.export_service import ReportExportService
from src.dashboard.styles.labels_vi import (
    ACTION_LABELS_VI,
    INCIDENT_STATUS_VI,
    PARAMETER_METADATA,
    ROLE_LABELS_VI,
    SCREEN_NAMES_VI,
    SERVING_MODE_VI,
    SEVERITY_LABELS_VI,
    WQI_TIERS_VI,
    explain_metric_status,
    format_human_label,
    get_wqi_plain_description,
)


class TestDashboardComponents(unittest.TestCase):
    """Test suite for Streamlit Dashboard data and UI helper functions."""

    def test_network_state_contains_all_10_stations(self):
        state = get_current_network_state()
        self.assertEqual(len(state), 10)
        station_ids = [s["station_id"] for s in state]
        for ref in REFERENCE_STATIONS:
            self.assertIn(ref["station_id"], station_ids)

    def test_network_state_record_fields(self):
        state = get_current_network_state()
        first = state[0]
        required_keys = [
            "station_id",
            "station_name",
            "river_name",
            "basin_name",
            "latitude",
            "longitude",
            "temperature",
            "ph",
            "dissolved_oxygen",
            "ccme_score",
            "quality_label",
            "is_anomaly",
        ]
        for key in required_keys:
            self.assertIn(key, first, f"Missing required key in network state: {key}")

    def test_generate_recent_series_hourly_continuity(self):
        st_meta = REFERENCE_STATIONS[0]
        series = generate_recent_series(st_meta, hours=24)
        self.assertEqual(len(series), 25)  # 24 steps + initial point
        for pt in series:
            self.assertIn("dissolved_oxygen", pt)
            self.assertIn("timestamp", pt)
            self.assertGreater(pt["dissolved_oxygen"], 0.0)


class TestObservabilityConfigs(unittest.TestCase):
    """Test suite for Prometheus and Grafana configuration files."""

    def setUp(self):
        self.repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

    def test_prometheus_scrape_config_exists_and_contains_jobs(self):
        prom_path = os.path.join(self.repo_root, "monitoring", "prometheus", "prometheus.yml")
        self.assertTrue(os.path.exists(prom_path), f"Prometheus config missing: {prom_path}")

        with open(prom_path, encoding="utf-8") as f:
            content = f.read()

        # Check for core scrape targets
        self.assertIn('job_name: "spark_cluster"', content)
        self.assertIn('job_name: "model_serving_api"', content)
        self.assertIn('job_name: "influxdb"', content)

    def test_grafana_datasource_prometheus_exists(self):
        ds_path = os.path.join(self.repo_root, "grafana", "provisioning", "datasources", "prometheus.yml")
        self.assertTrue(os.path.exists(ds_path), f"Grafana prometheus datasource missing: {ds_path}")

        with open(ds_path, encoding="utf-8") as f:
            content = f.read()

        self.assertIn("type: prometheus", content)
        self.assertIn("url: http://prometheus:9090", content)

    def test_bigdata_infrastructure_dashboard_json_validity(self):
        dash_path = os.path.join(self.repo_root, "grafana", "dashboards", "bigdata_infrastructure_dashboard.json")
        self.assertTrue(os.path.exists(dash_path), f"Dashboard JSON missing: {dash_path}")

        with open(dash_path, encoding="utf-8") as f:
            dash = json.load(f)

        self.assertEqual(dash["title"], "Big Data Platform & Pipeline Health")
        self.assertIn("panels", dash)
        panel_titles = [p.get("title") for p in dash["panels"]]
        self.assertIn("Kafka Consumer Group Lag (Messages)", panel_titles)
        self.assertIn("Spark Streaming Batch Duration (ms)", panel_titles)
        self.assertIn("Spark Executor JVM Heap Memory Usage", panel_titles)

    def test_docker_compose_contains_prometheus_and_airflow(self):
        compose_path = os.path.join(self.repo_root, "docker-compose.yml")
        with open(compose_path, encoding="utf-8") as f:
            content = f.read()

        self.assertIn("prometheus:", content)
        self.assertIn("9095:9090", content)
        self.assertIn("airflow-webserver:", content)
        self.assertIn("spark-master:", content)


class TestUIQualityAssuranceZeroIconAndLocalization(unittest.TestCase):
    """Rigorous QA Suite: Zero-Emoji Compliance, Anti-Leakage of Raw Variable Names,

    Full Vietnamese Plain-Language Metadata, and Enterprise Export Verification.
    """

    def setUp(self):
        self.repo_root = Path(__file__).resolve().parent.parent
        self.dashboard_dir = self.repo_root / "src" / "dashboard"
        # Regex capturing all Unicode emojis, decorative icons, and pictographs
        self.emoji_regex = re.compile(
            r"[\U00010000-\U0010ffff]|[\u2600-\u27bf]|[\u2300-\u23ff]|[\u2b50-\u2b55]|[\u203c-\u2049]"
        )

    def test_zero_emoji_and_icons_in_dashboard_source_files(self):
        """Scans every .py, .css, and .html file in src/dashboard/ to enforce 0 emojis."""
        violations = []
        scanned_count = 0

        for root, _, files in os.walk(self.dashboard_dir):
            for file_name in files:
                if file_name.endswith((".py", ".css", ".html")):
                    scanned_count += 1
                    file_path = Path(root) / file_name
                    content = file_path.read_text(encoding="utf-8")
                    for line_idx, line in enumerate(content.splitlines(), start=1):
                        matches = self.emoji_regex.findall(line)
                        if matches:
                            violations.append(
                                f"{file_path.relative_to(self.repo_root)}:{line_idx} contains emoji: {matches}"
                            )

        self.assertGreater(scanned_count, 10, "Should scan more than 10 dashboard source files")
        self.assertEqual(violations, [], "Zero-Emoji violation! Found emoji in dashboard:\n" + "\n".join(violations))

    def test_anti_leakage_raw_code_variables_in_ui_labels(self):
        """Ensures raw snake_case or SCREAMING_SNAKE code variables are never exposed on UI."""
        raw_code_variables = [
            "dissolved_oxygen",
            "nitrate_no3",
            "phosphate_po4",
            "IN_PROGRESS",
            "ACKNOWLEDGED",
            "MLOPS_ADMIN",
            "FIELD_OFFICER",
            "ENV_ENGINEER",
            "REMOTE_FASTAPI",
            "LOCAL_MOCK",
            "ACK_INCIDENT",
            "DISPATCH_INCIDENT",
        ]

        # 1. Test format_human_label against raw variables
        for raw_var in raw_code_variables:
            human_label = format_human_label(raw_var)
            self.assertNotEqual(
                human_label,
                raw_var,
                f"Raw code variable leaked directly without translation: {raw_var}",
            )
            # Ensure it does not contain the un-translated snake_case raw key
            self.assertNotIn(
                raw_var.lower(),
                human_label.lower(),
                f"Raw variable identifier present in human label: {raw_var} -> {human_label}",
            )
            # Ensure label contains readable characters
            self.assertGreater(len(human_label.strip()), 2)

        # 2. Check label dictionaries do not contain raw enum keys as values
        for role, label in ROLE_LABELS_VI.items():
            self.assertNotEqual(role, label)
            self.assertNotIn("_", label)

        for status, label in INCIDENT_STATUS_VI.items():
            self.assertNotEqual(status, label)
            self.assertNotIn("_", label)

        for action, label in ACTION_LABELS_VI.items():
            self.assertNotEqual(action, label)
            self.assertNotIn("_", label)

        for mode, label in SERVING_MODE_VI.items():
            self.assertNotEqual(mode, label)
            self.assertNotIn("_", label)

        for screen, label in SCREEN_NAMES_VI.items():
            self.assertTrue(label.startswith("Màn hình"))
            self.assertNotIn("_", label)

        for sev, label in SEVERITY_LABELS_VI.items():
            self.assertNotEqual(sev, label)
            self.assertNotIn("_", label)

        # Verify 5-tier WQI metadata Vietnamese completeness
        self.assertEqual(len(WQI_TIERS_VI), 5)
        for tier_key, tier_val in WQI_TIERS_VI.items():
            self.assertIn("nhan_xep_loai", tier_val)
            self.assertNotIn("_", tier_val["nhan_xep_loai"])

        # 3. Check natural language status commentary
        comment_do = explain_metric_status("dissolved_oxygen", 3.2)
        self.assertIn("Oxy hòa tan", comment_do)
        self.assertNotIn("dissolved_oxygen", comment_do)

        comment_nh4 = explain_metric_status("ammonia", 1.2)
        self.assertIn("amoni", comment_nh4.lower())
        self.assertNotIn("ammonia", comment_nh4)

        # 4. Check WQI plain description dictionary
        wqi_desc = get_wqi_plain_description(85.0)
        self.assertIn("nhan_xep_loai", wqi_desc)
        self.assertEqual(wqi_desc["nhan_xep_loai"], "Tốt")
        self.assertIn("nhan_xet_chung", wqi_desc)
        self.assertIn("sinh_hoat", wqi_desc)
        self.assertIn("thuy_san", wqi_desc)
        self.assertIn("nong_nghiep", wqi_desc)
        self.assertIn("giao_thong", wqi_desc)

    def test_parameter_metadata_18_fields_and_vietnamese_attributes(self):
        """Verifies that PARAMETER_METADATA covers all 18 parameters with 5 Vietnamese attributes."""
        # Check matching 18 parameters with PHYSICAL_LIMITS
        self.assertEqual(
            len(PARAMETER_METADATA),
            18,
            f"Expected exactly 18 parameters in metadata, found {len(PARAMETER_METADATA)}",
        )
        self.assertEqual(
            set(PARAMETER_METADATA.keys()),
            set(PHYSICAL_LIMITS.keys()),
            "Mismatch between PARAMETER_METADATA and PHYSICAL_LIMITS parameter keys",
        )

        required_attributes = [
            "ten_hien_thi",
            "don_vi",
            "giai_thich_ngan",
            "nguong_an_toan_text",
            "tac_dong_doi_song",
        ]

        for param_key, meta in PARAMETER_METADATA.items():
            for attr in required_attributes:
                self.assertIn(
                    attr,
                    meta,
                    f"Parameter '{param_key}' missing required Vietnamese attribute '{attr}'",
                )
                val = meta[attr]
                self.assertIsInstance(val, str)
                self.assertGreater(
                    len(val.strip()),
                    0,
                    f"Parameter '{param_key}' attribute '{attr}' must not be empty",
                )

            # Check that explanations are clear full sentences
            self.assertGreater(
                len(meta["giai_thich_ngan"]),
                20,
                f"Short explanation for '{param_key}' is too short",
            )
            self.assertGreater(
                len(meta["tac_dong_doi_song"]),
                20,
                f"Life impact explanation for '{param_key}' is too short",
            )

    def test_report_export_service_vietnamese_headers_and_zero_emoji(self):
        """Validates CSV (UTF-8 BOM), Excel (4 sheets), and HTML reports for zero emoji & Vietnamese."""
        station_meta = dict(REFERENCE_STATIONS[0])
        telemetry_sample = [
            {
                "timestamp": "2026-11-24T00:00:00Z",
                "station_id": station_meta["station_id"],
                "station_name": station_meta["station_name"],
                "river_name": station_meta["river_name"],
                "basin_name": station_meta["basin_name"],
                "dissolved_oxygen": 6.8,
                "ph": 7.4,
                "temperature": 25.0,
                "conductivity": 350.0,
                "ammonia": 0.15,
                "bod5": 3.2,
                "cod": 14.0,
                "tss": 22.0,
                "nitrate_no3": 1.8,
                "phosphate_po4": 0.08,
                "coliform": 1200.0,
                "salinity": 0.1,
                "turbidity_ntu": 15.0,
                "chloride": 18.0,
                "total_hardness": 110.0,
                "flow_rate_m3s": 2100.0,
                "alkalinity": 90.0,
                "true_colour": 12.0,
                "vn_wqi_score": 82.5,
                "vn_wqi_label": "Tốt",
                "ccme_score": 86.0,
                "quality_label": "Good",
                "is_anomaly": False,
                "anomaly_reason": None,
            }
        ]

        # 1. Test CSV Export (UTF-8-BOM & Vietnamese Column Headers)
        csv_bytes = ReportExportService.export_to_csv(telemetry_sample)
        self.assertTrue(
            csv_bytes.startswith(b"\xef\xbb\xbf"),
            "Exported CSV must begin with UTF-8 BOM bytes (utf-8-sig)",
        )
        csv_text = csv_bytes.decode("utf-8-sig")
        self.assertEqual(
            self.emoji_regex.findall(csv_text),
            [],
            "CSV output must contain zero emoji characters",
        )
        csv_first_line = csv_text.splitlines()[0]
        self.assertIn("Thời gian ghi nhận", csv_first_line)
        self.assertIn("Mã trạm quan trắc", csv_first_line)
        self.assertIn("Oxy hòa tan", csv_first_line)

        # 2. Test Excel Export (4 operational sheets, styling, and zero emoji)
        forecast_sample = {
            "trajectory": [
                {
                    "step_ahead_hours": 1,
                    "forecast_timestamp": "2026-11-24T01:00:00Z",
                    "predicted_value": 6.7,
                    "confidence_lower_95": 6.2,
                    "confidence_upper_95": 7.2,
                }
            ]
        }
        audit_sample = [
            {
                "incident_id": "INC-TEST-001",
                "timestamp": "2026-11-24T00:00:00Z",
                "user_role": "FIELD_OFFICER",
                "action": "DISPATCH_INCIDENT",
                "details": "Điều động tổ cơ động xử lý hiện trường trạm HB-01",
                "sha256_hash": "a1b2c3d4e5f67890abcdef1234567890abcdef1234567890abcdef1234567890",
            }
        ]
        excel_bytes = ReportExportService.export_to_excel(
            station_meta=station_meta,
            telemetry_data=telemetry_sample,
            forecast_data=forecast_sample,
            audit_data=audit_sample,
        )
        wb = openpyxl.load_workbook(io.BytesIO(excel_bytes))
        expected_sheets = [
            "Station_Metadata",
            "Historical_Telemetry_72h",
            "AI_ML_Forecast_72h",
            "Incident_Audit_Log",
        ]
        self.assertEqual(wb.sheetnames, expected_sheets)
        for sheet_name in wb.sheetnames:
            ws = wb[sheet_name]
            for row in ws.iter_rows(values_only=True):
                for cell in row:
                    if cell is not None and isinstance(cell, str):
                        self.assertEqual(
                            self.emoji_regex.findall(cell),
                            [],
                            f"Emoji found in sheet '{sheet_name}' cell value: {cell}",
                        )

        # 3. Test HTML Report (Print-ready, ministerial styling, zero emoji)
        html_report = ReportExportService.export_to_html_report(
            station_meta=station_meta,
            telemetry_data=telemetry_sample,
            wqi_summary={"vn_wqi_score": 82.5, "vn_wqi_label": "Tốt", "ccme_score": 86.0},
        )
        self.assertEqual(
            self.emoji_regex.findall(html_report),
            [],
            "HTML report output must contain zero emoji characters",
        )
        self.assertIn("BỘ TÀI NGUYÊN VÀ MÔI TRƯỜNG", html_report)
        self.assertIn("CỘNG HÒA XÃ HỘI CHỦ NGHĨA VIỆT NAM", html_report)
        self.assertIn("BÁO CÁO KỸ THUẬT GIÁM SÁT CHẤT LƯỢNG NƯỚC MẶT", html_report)
        self.assertIn("QCVN 08:2023", html_report)


if __name__ == "__main__":
    unittest.main()
