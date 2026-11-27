"""Telemetry Time Series and AI Multi-Step Forecasting Operational View (Screen 2: TELEMETRY)."""

from typing import Any

import pandas as pd
import streamlit as st

from src.contracts.river_schema import REFERENCE_STATIONS
from src.dashboard.components.charts_component import render_telemetry_grid
from src.dashboard.components.forecast_component import render_forecast_chart
from src.dashboard.services.api_client import FastAPIClient
from src.dashboard.services.export_service import ReportExportService
from src.dashboard.services.telemetry_service import TelemetryService
from src.dashboard.state.session_state import SessionStateManager, safe_fragment
from src.dashboard.styles.colors import get_wqi_color
from src.dashboard.styles.labels_vi import PARAMETER_METADATA, get_wqi_plain_description


@safe_fragment
def telemetry_controls_fragment() -> tuple[str, str, str]:
    """Isolated fragment controlling station selection, time horizon, and viewing mode."""
    state_mgr = SessionStateManager()

    current_station_id = state_mgr.get_state("selected_station_id", "ST_HONG_LB_01")
    current_window = state_mgr.get_state("telemetry_window", "24h")
    current_mode = state_mgr.get_state("telemetry_mode", "LỊCH SỬ THỰC ĐO")

    station_ids = [s["station_id"] for s in REFERENCE_STATIONS]
    st_idx = station_ids.index(current_station_id) if current_station_id in station_ids else 0

    c1, c2, c3 = st.columns([2, 1, 1.2])

    with c1:
        selected_station_id = st.selectbox(
            "Chọn trạm quan trắc SCADA:",
            options=station_ids,
            index=st_idx,
            format_func=lambda sid: next(
                (
                    f"{s['station_name']} ({sid}) - {s['river_name']}"
                    for s in REFERENCE_STATIONS
                    if s["station_id"] == sid
                ),
                sid,
            ),
            key="telemetry_station_selector",
        )

    with c2:
        window_options = ["24h", "48h", "7d"]
        w_idx = window_options.index(current_window) if current_window in window_options else 0
        window_labels = {"24h": "24 giờ qua", "48h": "48 giờ qua", "7d": "7 ngày qua"}
        selected_window = st.selectbox(
            "Khung thời gian quan sát:",
            options=window_options,
            index=w_idx,
            format_func=lambda w: window_labels.get(w, w),
            key="telemetry_window_selector",
        )

    with c3:
        mode_options = ["LỊCH SỬ THỰC ĐO", "DỰ BÁO AI 72H"]
        m_idx = mode_options.index(current_mode) if current_mode in mode_options else 0
        mode_labels = {
            "LỊCH SỬ THỰC ĐO": "Số liệu đo thực tế",
            "DỰ BÁO AI 72H": "Dự báo xu hướng 72 giờ tới",
        }
        selected_mode = st.radio(
            "Chế độ hiển thị dữ liệu:",
            options=mode_options,
            index=m_idx,
            format_func=lambda m: mode_labels.get(m, m),
            horizontal=True,
            key="telemetry_mode_selector",
        )

    state_mgr.set_state("selected_station_id", selected_station_id)
    state_mgr.set_state("telemetry_window", selected_window)
    state_mgr.set_state("telemetry_mode", selected_mode)

    return selected_station_id, selected_window, selected_mode


@safe_fragment
def forecast_parameter_fragment(station_meta: dict[str, Any], hist_data: list[dict[str, Any]]) -> None:
    """Isolated fragment managing AI forecast execution, horizon tuning, and conformal ribbon rendering."""
    col_param, col_horizon = st.columns([2, 2])

    with col_param:
        target_param = st.selectbox(
            "Thông số dự báo xu hướng:",
            options=["dissolved_oxygen", "ph", "ammonia", "cod"],
            format_func=lambda p: {
                "dissolved_oxygen": "Oxy hòa tan (DO - mg/L)",
                "ph": "Độ kiềm / axit (pH)",
                "ammonia": "Amoni tổng số (NH4-N - mg/L)",
                "cod": "Nhu cầu oxy hóa học (COD - mg/L)",
            }.get(p, p),
            key="forecast_target_param_selector",
        )

    with col_horizon:
        horizon_hours = st.slider(
            "Độ dài tầm dự báo (Giờ):",
            min_value=24,
            max_value=72,
            value=72,
            step=12,
            key="forecast_horizon_slider",
        )

    with st.spinner("Đang tính toán quỹ đạo dự báo xu hướng qua mô hình trí tuệ nhân tạo (LSTM / Conformal)..."):
        api_client = FastAPIClient()
        current_reading = hist_data[-1] if hist_data else {}
        payload = {
            "station_id": station_meta.get("station_id", "ST_UNKNOWN"),
            "river_name": station_meta.get("river_name", "Unknown River"),
            "current_reading": current_reading,
            "recent_history": hist_data,
            "horizon_hours": horizon_hours,
        }
        forecast_result = api_client.predict_forecast(payload)

    render_forecast_chart(forecast_result, target_param=target_param, height=380)


def render_telemetry_view() -> None:
    """Renders Screen 2: Station Telemetry, 3 Thematic Parameter Groups, 72h Forecast & Reports."""
    state_mgr = SessionStateManager()
    telemetry_service = TelemetryService.get_instance()

    # 1. Vùng 1: Bộ chọn trạm đo, khung thời gian và chế độ xem
    station_id, window_str, mode = telemetry_controls_fragment()

    station_meta = next((s for s in REFERENCE_STATIONS if s["station_id"] == station_id), REFERENCE_STATIONS[0])
    hours_map = {"24h": 24, "48h": 48, "7d": 168}
    hours = hours_map.get(window_str, 24)

    # Lấy dữ liệu quan trắc
    hist_data = telemetry_service.generate_recent_series(station_meta, hours=hours)
    latest_reading = hist_data[-1] if hist_data else {}

    # 2. Vùng 2: Thẻ tóm tắt sức khỏe trạm bình dân & Expander giải thích thông số
    wqi_val = float(latest_reading.get("vn_wqi_score") or latest_reading.get("ccme_score", 85.0))
    wqi_color = get_wqi_color(wqi_val)
    wqi_plain = get_wqi_plain_description(wqi_val)

    st.markdown(
        f"""
        <div class="scada-metric-tile" style="margin-top: 10px; margin-bottom: 12px; border-left: 4px solid {wqi_color};">
            <div style="display: flex; justify-content: space-between; align-items: flex-start; flex-wrap: wrap; gap: 12px;">
                <div style="flex: 1; min-width: 280px;">
                    <div style="display: flex; align-items: baseline; gap: 8px;">
                        <span style="font-family: 'JetBrains Mono', monospace; font-size: 16px; font-weight: 700; color: #F8FAFC;">
                            {station_meta.get("station_name")}
                        </span>
                        <span style="font-family: 'JetBrains Mono', monospace; font-size: 12px; color: #06B6D4;">
                            [{station_meta.get("station_id")}]
                        </span>
                    </div>
                    <div style="font-size: 12px; color: #94A3B8; margin-top: 4px;">
                        Lưu vực: <strong>{station_meta.get("river_name")}</strong> ({station_meta.get("basin_name")}) •
                        Tọa độ: <strong>{float(station_meta.get("latitude", 0)):.4f}°N, {float(station_meta.get("longitude", 0)):.4f}°E</strong> •
                        Cao độ: <strong>{station_meta.get("elevation_m", 0)}m</strong>
                    </div>
                    <div style="font-size: 12px; color: #E2E8F0; margin-top: 8px; line-height: 1.4;">
                        <strong>Nhận xét chung:</strong> {wqi_plain.get("nhan_xet_chung", "")}
                    </div>
                </div>
                <div style="text-align: right; min-width: 180px;">
                    <div style="font-family: 'JetBrains Mono', monospace; font-size: 11px; color: #94A3B8;">CHỈ SỐ CHẤT LƯỢNG NƯỚC (WQI)</div>
                    <div style="font-family: 'JetBrains Mono', monospace; font-size: 26px; font-weight: 800; color: {wqi_color};">
                        {wqi_val:.1f} <span style="font-size: 13px; font-weight: 600;">[{wqi_plain.get("nhan_xep_loai", "").upper()}]</span>
                    </div>
                </div>
            </div>
            <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 8px; margin-top: 10px; padding-top: 8px; border-top: 1px solid #334155; font-size: 11px; color: #94A3B8;">
                <div><strong style="color: #F8FAFC;">Nước sinh hoạt:</strong> {wqi_plain.get("sinh_hoat", "")}</div>
                <div><strong style="color: #F8FAFC;">Đời sống thủy sinh:</strong> {wqi_plain.get("thuy_san", "")}</div>
                <div><strong style="color: #F8FAFC;">Tưới tiêu nông nghiệp:</strong> {wqi_plain.get("nong_nghiep", "")}</div>
                <div><strong style="color: #F8FAFC;">Giao thông thủy:</strong> {wqi_plain.get("giao_thong", "")}</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    with st.expander("Xem giải thích ý nghĩa các chỉ số môi trường"):
        table_rows = []
        for p_key, meta in PARAMETER_METADATA.items():
            table_rows.append(
                {
                    "Thông số quan trắc": meta.get("ten_hien_thi", p_key),
                    "Đơn vị đo": meta.get("don_vi", "-"),
                    "Ngưỡng an toàn (QCVN 08:2023)": meta.get("nguong_an_toan_text", "-"),
                    "Ý nghĩa & Tác động sinh thái thực tế": f"{meta.get('giai_thich_ngan', '')} {meta.get('tac_dong_doi_song', '')}",
                }
            )
        df_meta = pd.DataFrame(table_rows)
        st.dataframe(df_meta, hide_index=True, use_container_width=True)

    # 3. Vùng 3: Khu vực phân tích dữ liệu (Dự báo AI 72h HOẶC 3 Nhóm Chuyên Đề)
    if mode == "DỰ BÁO AI 72H":
        st.markdown(
            """
            <div style="font-family: 'JetBrains Mono', monospace; font-size: 13px; font-weight: 700; color: #06B6D4; letter-spacing: 0.05em; margin-bottom: 8px;">
                DỰ BÁO XU HƯỚNG VÀ DẢI BIẾN ĐỘNG TIN CẬY 72 GIỜ (CONFORMAL PREDICTION)
            </div>
            """,
            unsafe_allow_html=True,
        )
        forecast_parameter_fragment(station_meta, hist_data)
    else:
        st.markdown(
            """
            <div style="font-family: 'JetBrains Mono', monospace; font-size: 13px; font-weight: 700; color: #06B6D4; letter-spacing: 0.05em; margin-bottom: 8px;">
                THEO DÕI BIẾN ĐỘNG CHỈ SỐ MÔI TRƯỜNG THEO 3 NHÓM CHUYÊN ĐỀ
            </div>
            """,
            unsafe_allow_html=True,
        )

        tab_a, tab_b, tab_c = st.tabs(
            [
                "Nhóm A: An toàn sinh thái & Hô hấp thủy sinh",
                "Nhóm B: Ô nhiễm hữu cơ & Nước thải",
                "Nhóm C: Độ đục, Phù sa & Xâm nhập mặn",
            ]
        )

        with tab_a:
            st.markdown(
                """
                <div style="font-size: 12px; color: #94A3B8; margin-bottom: 10px;">
                    Theo dõi lượng dưỡng khí oxy hòa tan, mức độ kiềm/axit và nhiệt độ nguồn nước nhằm đảm bảo môi trường hô hấp an toàn cho cá và hệ sinh thái thủy sinh vật.
                </div>
                """,
                unsafe_allow_html=True,
            )
            render_telemetry_grid(hist_data, parameters=["dissolved_oxygen", "ph", "temperature"], height=260)

        with tab_b:
            st.markdown(
                """
                <div style="font-size: 12px; color: #94A3B8; margin-bottom: 10px;">
                    Phát hiện sớm các dấu hiệu nguồn nước tiếp nhận nước thải sinh hoạt, bùn hữu cơ đáy sông hoặc chất thải công nghiệp chưa qua xử lý.
                </div>
                """,
                unsafe_allow_html=True,
            )
            render_telemetry_grid(hist_data, parameters=["ammonia", "cod", "bod5", "coliform"], height=260)

        with tab_c:
            st.markdown(
                """
                <div style="font-size: 12px; color: #94A3B8; margin-bottom: 10px;">
                    Giám sát hàm lượng phù sa, bùn cát lơ lửng, ảnh hưởng của triều cường nước mặn và dư lượng phân bón nông nghiệp chảy tràn vào dòng sông.
                </div>
                """,
                unsafe_allow_html=True,
            )
            render_telemetry_grid(
                hist_data,
                parameters=["turbidity_ntu", "tss", "salinity", "nitrate_no3", "phosphate_po4", "chloride"],
                height=260,
            )

    # 4. Vùng 4: Thanh công cụ tải báo cáo kỹ thuật (không emoji)
    st.markdown("<div style='height: 18px;'></div>", unsafe_allow_html=True)
    st.markdown(
        """
        <div style="font-family: 'JetBrains Mono', monospace; font-size: 12px; font-weight: 700; color: #94A3B8; text-transform: uppercase; margin-bottom: 8px;">
            THANH CÔNG CỤ TẢI BÁO CÁO KỸ THUẬT QUAN TRẮC
        </div>
        """,
        unsafe_allow_html=True,
    )

    exp_col1, exp_col2, exp_col3 = st.columns(3)

    with exp_col1:
        csv_bytes = ReportExportService.export_to_csv(hist_data)
        st.download_button(
            label="Tải báo cáo số liệu CSV (UTF-8)",
            data=csv_bytes,
            file_name=f"SCADA_Telemetry_{station_id}_{window_str}.csv",
            mime="text/csv",
            use_container_width=True,
            key=f"dl_csv_{station_id}",
        )

    with exp_col2:
        audit_records = [
            evt.to_dict() if hasattr(evt, "to_dict") else evt for evt in state_mgr.get_state("audit_trail", [])
        ]
        xlsx_bytes = ReportExportService.export_to_excel(
            station_meta=station_meta,
            telemetry_data=hist_data,
            forecast_data=None,
            audit_data=audit_records,
        )
        st.download_button(
            label="Tải báo cáo phân tích Excel (4 chuyên trang)",
            data=xlsx_bytes,
            file_name=f"SCADA_Audit_Report_{station_id}.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True,
            key=f"dl_xlsx_{station_id}",
        )

    with exp_col3:
        wqi_summary = {
            "vn_wqi": wqi_val,
            "vn_label": wqi_plain.get("nhan_xep_loai", "Tốt"),
            "ccme": float(latest_reading.get("ccme_score", wqi_val)),
        }
        html_str = ReportExportService.export_to_html_report(
            station_meta=station_meta,
            telemetry_data=hist_data,
            wqi_summary=wqi_summary,
        )
        st.download_button(
            label="In báo cáo kỹ thuật chuẩn A4 (Bản in HTML)",
            data=html_str,
            file_name=f"Official_Water_Report_{station_id}.html",
            mime="text/html",
            use_container_width=True,
            key=f"dl_html_{station_id}",
        )
