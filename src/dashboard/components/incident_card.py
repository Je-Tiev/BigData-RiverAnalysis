"""Incident Kanban Card and Dual-Layer Root Cause Analysis Component.

Renders high-density SCADA incident cards with Vietnamese severity badges,
plain-language RCA explanations, and SOP dispatch actions.
Zero decorative emojis/icons are used.
"""

import hashlib
from collections.abc import Callable
from typing import Any

import streamlit as st

from src.dashboard.styles.colors import get_severity_color
from src.dashboard.styles.labels_vi import (
    INCIDENT_STATUS_VI,
    SEVERITY_LABELS_VI,
    STATION_NAMES_VI,
    format_human_label,
)


def render_incident_card(
    incident: dict[str, Any],
    on_acknowledge: Callable[[str], None] | None = None,
    on_dispatch: Callable[[str], None] | None = None,
    key_prefix: str = "inc",
) -> None:
    """Renders a high-density SCADA incident card with Dual-Layer RCA and SOP actions."""
    inc_id = incident.get("incident_id", f"INC-{incident.get('station_id', 'UNKNOWN')}")
    station_id = incident.get("station_id", "UNKNOWN")
    station_name = incident.get("station_name", station_id)
    station_name_vi = STATION_NAMES_VI.get(station_id, station_name)
    severity = str(incident.get("severity", "HIGH")).upper()
    timestamp = incident.get("timestamp", "Chưa xác định")
    status = str(incident.get("status", "NEW")).upper()
    reason = incident.get("anomaly_reason", "Phát hiện thông số hóa lý vượt ngưỡng quy chuẩn an toàn.")

    sev_label_vi = SEVERITY_LABELS_VI.get(severity, format_human_label(severity))
    status_label_vi = INCIDENT_STATUS_VI.get(status, format_human_label(status))
    sev_color = get_severity_color(severity)

    # Clean technical badge without decorative emojis
    badge_html = (
        f"<span style=\"font-family: 'JetBrains Mono', monospace; font-size: 10px; font-weight: 700; "
        f"padding: 2px 6px; border-radius: 2px; border: 1px solid {sev_color}; color: {sev_color}; "
        f'background-color: rgba(15, 23, 42, 0.8); text-transform: uppercase;">'
        f"[{sev_label_vi}]</span>"
    )

    sha_seal = hashlib.sha256(f"{inc_id}_{station_id}_{timestamp}".encode()).hexdigest()[:12]

    with st.container():
        st.markdown(
            f"""
            <div class="scada-metric-tile" style="border-left: 3px solid {sev_color};">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px;">
                    <div>
                        {badge_html}
                        <strong style="font-family: 'JetBrains Mono', monospace; font-size: 12px; color: #F8FAFC; margin-left: 6px;">{inc_id}</strong>
                    </div>
                    <div style="font-family: 'Inter', -apple-system, sans-serif; font-size: 11px; color: #94A3B8;">
                        Trạng thái: <span style="color: #06B6D4; font-weight: 700;">{status_label_vi}</span>
                    </div>
                </div>
                <div style="font-size: 13px; font-weight: 600; color: #F8FAFC; margin-bottom: 2px;">
                    {station_name_vi}
                    <span style="font-family: 'JetBrains Mono', monospace; color: #94A3B8; font-weight: normal; font-size: 11px;">({station_id})</span>
                </div>
                <div style="font-family: 'JetBrains Mono', monospace; font-size: 10px; color: #94A3B8; margin-bottom: 6px;">
                    MỐC THỜI GIAN: {timestamp}
                </div>
                <div style="font-size: 11px; color: #E2E8F0; background-color: #0F172A; border: 1px solid #334155; padding: 6px 8px; border-radius: 2px; margin-bottom: 6px; line-height: 1.4;">
                    <strong>Nguyên nhân gốc rễ (RCA):</strong> {reason}
                </div>
                <div style="display: flex; justify-content: space-between; align-items: center;">
                    <span style="font-family: 'JetBrains Mono', monospace; font-size: 9px; color: #64748B;">
                        NIÊM PHONG KIỂM TOÁN SHA-256: {sha_seal}
                    </span>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

        col1, col2 = st.columns(2)
        with col1:
            if st.button("Tiếp nhận sự cố", key=f"{key_prefix}_ack_{inc_id}", use_container_width=True):
                if on_acknowledge:
                    on_acknowledge(inc_id)
                else:
                    st.success(f"Đã tiếp nhận xử lý sự cố {inc_id}")
        with col2:
            if st.button("Điều động kiểm tra hiện trường", key=f"{key_prefix}_disp_{inc_id}", use_container_width=True):
                if on_dispatch:
                    on_dispatch(inc_id)
                else:
                    st.info(f"Đã kích hoạt lệnh điều động kiểm tra hiện trường cho {inc_id}")
