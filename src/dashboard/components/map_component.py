"""GIS Network Spatial Command Map Component for SCADA Operations.

Visualizes water monitoring stations with CartoDB DarkMatter tiles,
5-tier WQI color indicators, technical anomaly badges,
plain-language usability conclusions, and tabular parameter tables.
Zero decorative emojis/icons are used.
"""

from typing import Any

import folium
import streamlit as st
from folium.plugins import Fullscreen
from streamlit_folium import st_folium

from src.dashboard.styles.colors import get_wqi_color
from src.dashboard.styles.labels_vi import (
    PARAMETER_METADATA,
    STATION_NAMES_VI,
    get_wqi_plain_description,
)


def render_gis_network_map(
    stations: list[dict[str, Any]],
    selected_station_id: str | None = None,
    height: int = 560,
    zoom_start: int = 6,
) -> Any:
    """Renders the CartoDB DarkMatter GIS map with 5-tier WQI markers and anomaly pulse rings."""
    # Center coordinates of Vietnam river system
    vietnam_center = [16.0, 107.5]

    try:
        m = folium.Map(
            location=vietnam_center,
            zoom_start=zoom_start,
            tiles="cartodb dark_matter",
            control_scale=True,
        )
    except Exception:  # noqa: BLE001
        # Fallback to standard OpenStreetMap if dark_matter tile CDN is unreachable
        m = folium.Map(
            location=vietnam_center,
            zoom_start=zoom_start,
            tiles="OpenStreetMap",
            control_scale=True,
        )

    Fullscreen(position="topright").add_to(m)

    for st_rec in stations:
        lat = float(st_rec.get("latitude", 0.0))
        lon = float(st_rec.get("longitude", 0.0))
        station_id = st_rec.get("station_id", "")
        station_name = st_rec.get("station_name", station_id)
        station_name_vi = STATION_NAMES_VI.get(station_id, station_name)
        river_name = st_rec.get("river_name", "")
        wqi = float(st_rec.get("vn_wqi_score") or st_rec.get("ccme_score", 80.0))
        is_anomaly = bool(st_rec.get("is_anomaly", False))

        pin_color = get_wqi_color(wqi)
        wqi_desc = get_wqi_plain_description(wqi)
        is_selected = station_id == selected_station_id

        border_style = "3px solid #F8FAFC;" if is_selected else f"1.5px solid {pin_color};"
        pulse_class = "pulse-marker" if is_anomaly else ""

        anomaly_div = (
            f'<div style="margin-top: 6px; padding: 4px 6px; background-color: #450A0A; border: 1px solid #DC2626; '
            f'color: #FCA5A5; font-size: 10px; border-radius: 2px;">'
            f"<strong>[CẢNH BÁO BẤT THƯỜNG]</strong>: {st_rec.get('anomaly_reason', 'Vượt ngưỡng an toàn')}</div>"
            if is_anomaly
            else ""
        )

        # ------------------------------------------------------------------
        # Build 2-Section SCADA Popup HTML:
        # Section 1 (Top): Plain-Language Water Quality Conclusion
        # Section 2 (Bottom): Detailed Vietnamese Parameter Table
        # ------------------------------------------------------------------

        # Helper to format numeric values safely
        def _fmt(val: Any, unit: str = "") -> str:
            if val is None or val == "N/A":
                return "Chưa đo"
            try:
                num = float(val)
                return f"{num:.2f} {unit}".strip()
            except (ValueError, TypeError):
                return f"{val} {unit}".strip()

        do_val = _fmt(st_rec.get("dissolved_oxygen"), PARAMETER_METADATA["dissolved_oxygen"]["don_vi"])
        ph_val = _fmt(st_rec.get("ph"))
        temp_val = _fmt(st_rec.get("temperature"), PARAMETER_METADATA["temperature"]["don_vi"])
        cod_val = _fmt(st_rec.get("cod"), PARAMETER_METADATA["cod"]["don_vi"])
        nh4_val = _fmt(st_rec.get("ammonia"), PARAMETER_METADATA["ammonia"]["don_vi"])
        sal_val = _fmt(st_rec.get("salinity"), PARAMETER_METADATA["salinity"]["don_vi"])

        popup_html = f"""
        <div style="font-family: 'Inter', -apple-system, sans-serif; font-size: 11px; color: #F8FAFC; background-color: #0F172A; padding: 10px 12px; border: 1px solid #334155; border-radius: 4px; width: 280px; box-shadow: 0 4px 12px rgba(0,0,0,0.5);">
            <!-- Station Identity Header -->
            <div style="display: flex; justify-content: space-between; align-items: baseline; margin-bottom: 2px;">
                <span style="font-family: 'JetBrains Mono', monospace; font-size: 10px; color: #06B6D4; font-weight: 700;">[{station_id}]</span>
                <span style="font-size: 10px; color: #94A3B8;">{river_name}</span>
            </div>
            <div style="font-size: 12px; font-weight: 700; color: #F8FAFC; margin-bottom: 8px;">{station_name_vi}</div>

            <!-- SECTION 1 (TOP): Plain-Language Water Quality Assessment -->
            <div style="background-color: #1E293B; border: 1px solid #334155; padding: 6px 8px; border-radius: 3px; margin-bottom: 8px;">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 4px;">
                    <span style="color: #94A3B8; font-size: 10px; text-transform: uppercase;">Chỉ số chất lượng nước:</span>
                    <span>
                        <strong style="color: {pin_color}; font-family: 'JetBrains Mono', monospace; font-size: 13px;">{wqi:.1f}</strong>
                        <span style="font-size: 10px; color: {pin_color}; font-weight: 700;"> - Mức {wqi_desc["nhan_xep_loai"]}</span>
                    </span>
                </div>
                <div style="font-size: 10px; color: #E2E8F0; line-height: 1.4; margin-bottom: 4px;">
                    {wqi_desc["nhan_xet_chung"]}
                </div>
                <div style="font-size: 10px; color: #94A3B8; line-height: 1.35; border-top: 1px dashed #334155; padding-top: 4px;">
                    <div>• <strong>Cấp sinh hoạt:</strong> {wqi_desc["sinh_hoat"]}</div>
                    <div>• <strong>Đời sống thủy sinh:</strong> {wqi_desc["thuy_san"]}</div>
                </div>
            </div>

            <!-- SECTION 2 (BOTTOM): Detailed SCADA Parameters -->
            <div style="font-size: 10px; font-weight: 600; color: #94A3B8; text-transform: uppercase; margin-bottom: 4px;">
                Thông số quan trắc chi tiết:
            </div>
            <table style="width: 100%; border-collapse: collapse; font-family: 'JetBrains Mono', monospace; font-size: 10px;">
                <tr style="border-bottom: 1px solid #1E293B;">
                    <td style="color: #94A3B8; padding: 2px 0;">Oxy hòa tan (DO):</td>
                    <td style="text-align: right; color: #F8FAFC; font-weight: 600;">{do_val}</td>
                </tr>
                <tr style="border-bottom: 1px solid #1E293B;">
                    <td style="color: #94A3B8; padding: 2px 0;">Độ kiềm / Axit (pH):</td>
                    <td style="text-align: right; color: #F8FAFC; font-weight: 600;">{ph_val}</td>
                </tr>
                <tr style="border-bottom: 1px solid #1E293B;">
                    <td style="color: #94A3B8; padding: 2px 0;">Nhiệt độ nguồn nước:</td>
                    <td style="text-align: right; color: #F8FAFC; font-weight: 600;">{temp_val}</td>
                </tr>
                <tr style="border-bottom: 1px solid #1E293B;">
                    <td style="color: #94A3B8; padding: 2px 0;">Nhu cầu oxy hóa học (COD):</td>
                    <td style="text-align: right; color: #F8FAFC; font-weight: 600;">{cod_val}</td>
                </tr>
                <tr style="border-bottom: 1px solid #1E293B;">
                    <td style="color: #94A3B8; padding: 2px 0;">Amoni tổng số (NH4-N):</td>
                    <td style="text-align: right; color: #F8FAFC; font-weight: 600;">{nh4_val}</td>
                </tr>
                <tr>
                    <td style="color: #94A3B8; padding: 2px 0;">Độ mặn của nước:</td>
                    <td style="text-align: right; color: #F8FAFC; font-weight: 600;">{sal_val}</td>
                </tr>
            </table>

            {anomaly_div}
        </div>
        """

        # Custom HTML DivIcon Pin
        icon_html = f"""
        <div class="{pulse_class}" style="
            background-color: {pin_color};
            width: 16px;
            height: 16px;
            border-radius: 50%;
            border: {border_style}
            box-shadow: 0 0 8px {pin_color};
        "></div>
        """

        marker = folium.Marker(
            location=[lat, lon],
            icon=folium.DivIcon(
                icon_size=(16, 16),
                icon_anchor=(8, 8),
                html=icon_html,
            ),
            popup=folium.Popup(popup_html, max_width=300),
            tooltip=f"[{station_id}] {station_name_vi} | Chỉ số WQI: {wqi:.1f} ({wqi_desc['nhan_xep_loai']})",
        )
        marker.add_to(m)

    map_output = st_folium(
        m,
        height=height,
        use_container_width=True,
        returned_objects=["last_object_clicked"],
    )

    # ------------------------------------------------------------------
    # 5-Tier WQI Vietnamese Industrial Legend
    # ------------------------------------------------------------------
    st.markdown(
        """
        <div class="wqi-legend-box">
            <div style="font-size: 11px; font-weight: 700; color: #F8FAFC; margin-bottom: 6px;">
                CHÚ GIẢI 5 PHÂN BẬC CHẤT LƯỢNG NƯỚC (QUYẾT ĐỊNH 1460/QĐ-TCMT & QCVN 08:2023):
            </div>
            <div style="display: flex; flex-wrap: wrap; gap: 12px; font-size: 11px;">
                <span class="wqi-legend-item"><span class="wqi-legend-dot" style="background-color: #10B981;"></span><strong>Rất tốt</strong> (91-100): Sinh hoạt & bảo tồn thủy sinh</span>
                <span class="wqi-legend-item"><span class="wqi-legend-dot" style="background-color: #06B6D4;"></span><strong>Tốt</strong> (76-90): Cấp sinh hoạt qua xử lý, thủy sản</span>
                <span class="wqi-legend-item"><span class="wqi-legend-dot" style="background-color: #F59E0B;"></span><strong>Trung bình</strong> (51-75): Cần xử lý kỹ, tưới tiêu</span>
                <span class="wqi-legend-item"><span class="wqi-legend-dot" style="background-color: #F97316;"></span><strong>Kém</strong> (26-50): Ô nhiễm, nguy cơ ngạt cá</span>
                <span class="wqi-legend-item"><span class="wqi-legend-dot" style="background-color: #EF4444;"></span><strong>Ô nhiễm nặng</strong> (0-25): Hệ sinh thái bị hủy hoại, cấm cấp nước</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    return map_output
