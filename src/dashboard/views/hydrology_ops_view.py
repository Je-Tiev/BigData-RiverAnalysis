"""Advanced Hydrological Engineering, MLOps Diagnostics & Infrastructure Probes (Screen 4: HYDRO-OPS)."""

import json

import numpy as np
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.components.infra_status_badge import render_infra_status_badges
from src.dashboard.state.session_state import safe_fragment
from src.dashboard.styles.theme import get_plotly_noc_layout, render_scada_metric_tile
from src.hydrology.propagation_engine import StreeterPhelpsSagModel
from src.ml.drift_and_conformal import HydrologicalDriftMonitor
from src.quality.dlq_recovery import DLQRecoveryEngine
from src.quality.ecological_risk import EmersonAmmoniaKinetics, QCVN082023Classifier
from src.quality.sensor_diagnostics import AdaptiveKalmanFilter1D, SensorFaultDetector


@safe_fragment(run_every="10s")
def infra_ping_fragment() -> None:
    """Background probe polling 6 infrastructure services every 10s."""
    render_infra_status_badges(timeout_sec=0.8)


@safe_fragment
def streeter_phelps_slider_fragment() -> None:
    """Isolated fragment managing Streeter-Phelps sag curve calculations and Plotly rendering."""
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        bod0 = st.slider(
            "Lượng chất ô nhiễm hữu cơ ban đầu (BOD ban đầu - mg/L):",
            min_value=2.0,
            max_value=50.0,
            value=20.0,
            step=1.0,
        )
    with c2:
        do0 = st.slider(
            "Nồng độ oxy hòa tan ban đầu (DO ban đầu - mg/L):",
            min_value=3.0,
            max_value=10.0,
            value=7.5,
            step=0.5,
        )
    with c3:
        temp = st.slider("Nhiệt độ nguồn nước (°C):", min_value=15.0, max_value=40.0, value=28.0, step=0.5)
    with c4:
        velocity = st.slider("Vận tốc dòng chảy của sông (m/s):", min_value=0.2, max_value=3.0, value=0.8, step=0.1)

    model = StreeterPhelpsSagModel()
    res = model.simulate_sag_curve(
        initial_bod=bod0,
        initial_do=do0,
        temperature_c=temp,
        flow_velocity_mps=velocity,
        max_travel_hours=72.0,
        step_hours=1.0,
    )

    # 4 thẻ chỉ số kết quả
    m1, m2, m3, m4 = st.columns(4)
    with m1:
        st.markdown(
            render_scada_metric_tile("Oxy bão hòa tối đa (Cs)", f"{res.do_saturation_mg_l:.2f}", "mg/L", "#06B6D4"),
            unsafe_allow_html=True,
        )
    with m2:
        st.markdown(
            render_scada_metric_tile(
                "Nồng độ oxy thấp nhất (Đáy võng)",
                f"{res.minimum_do_mg_l:.2f}",
                "mg/L",
                "#EF4444" if res.minimum_do_mg_l < 4.0 else "#10B981",
            ),
            unsafe_allow_html=True,
        )
    with m3:
        st.markdown(
            render_scada_metric_tile(
                "Thời gian đạt mức oxy thấp nhất", f"{res.critical_travel_time_hours:.1f}", "Giờ", "#F59E0B"
            ),
            unsafe_allow_html=True,
        )
    with m4:
        st.markdown(
            render_scada_metric_tile(
                "Khoảng cách đến điểm thiếu oxy nhất", f"{res.critical_distance_km:.1f}", "km", "#8B5CF6"
            ),
            unsafe_allow_html=True,
        )

    # Biểu đồ đường cong võng oxy
    hours_arr = [p.travel_time_hours for p in res.trajectory]
    do_arr = [p.dissolved_oxygen_mg_l for p in res.trajectory]
    bod_arr = [p.bod_remaining_mg_l for p in res.trajectory]

    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=hours_arr,
            y=do_arr,
            mode="lines",
            name="Oxy hòa tan (DO mg/L)",
            line={"color": "#06B6D4", "width": 3},
            hovertemplate="Thời gian trôi dòng: %{x:.1f}h<br>Oxy hòa tan: <b>%{y:.2f} mg/L</b><extra></extra>",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=hours_arr,
            y=bod_arr,
            mode="lines",
            name="Lượng BOD còn lại (mg/L)",
            line={"color": "#64748B", "width": 1.5, "dash": "dot"},
            hovertemplate="Thời gian trôi dòng: %{x:.1f}h<br>Lượng BOD: <b>%{y:.2f} mg/L</b><extra></extra>",
        )
    )

    # Đánh dấu điểm đáy võng cực tiểu
    fig.add_trace(
        go.Scatter(
            x=[res.critical_travel_time_hours],
            y=[res.minimum_do_mg_l],
            mode="markers+text",
            name="Đáy võng oxy cực tiểu (DO_min)",
            marker={"size": 12, "color": "#EF4444", "symbol": "diamond"},
            text=[f"DO_min: {res.minimum_do_mg_l:.2f} mg/L"],
            textposition="bottom center",
            textfont={"color": "#EF4444", "size": 11, "family": "JetBrains Mono, monospace"},
        )
    )

    # Ngưỡng ngạt thủy sinh 4.0 mg/L
    fig.add_hline(
        y=4.0,
        line_dash="dash",
        line_color="#EF4444",
        line_width=1.5,
        annotation_text="Ngưỡng nguy cơ ngạt thủy sinh (4.0 mg/L)",
        annotation_position="top right",
        annotation_font={"size": 10, "color": "#EF4444", "family": "JetBrains Mono, monospace"},
    )

    layout = get_plotly_noc_layout(
        title="ĐƯỜNG CONG BIẾN THIÊN NỒNG ĐỘ OXY THEO THỜI GIAN TRÔI DÒNG (STREETER-PHELPS)", height=380
    )
    fig.update_layout(layout)
    fig.update_xaxes(title="Thời gian trôi dòng của nước (Giờ)")
    fig.update_yaxes(title="Nồng độ chất (mg/L)")
    st.plotly_chart(fig, use_container_width=True)


def render_hydrology_ops_view() -> None:
    """Renders Screen 4: Streeter-Phelps Sag, Emerson Kinetics, Kalman Filter, MLOps Drift & DLQ Console."""
    # 1. Khu vực A: Trạng thái kết nối hạ tầng dịch vụ nền tảng
    st.markdown(
        """
        <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px;">
            <div style="font-family: 'JetBrains Mono', monospace; font-size: 13px; font-weight: 700; color: #06B6D4; letter-spacing: 0.05em;">
                TRẠNG THÁI KẾT NỐI HẠ TẦNG DỊCH VỤ NỀN TẢNG (TỰ ĐỘNG CẬP NHẬT 10 GIÂY)
            </div>
            <div style="font-size: 11px; color: #94A3B8;">Thăm dò cổng kết nối và độ trễ dịch vụ theo chu kỳ • Đảm bảo giao diện thông suốt</div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    infra_ping_fragment()

    st.markdown("<div style='height: 14px;'></div>", unsafe_allow_html=True)

    # 2. Khu vực B: 4 Tab công cụ kỹ thuật chuyên sâu
    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "1. Khả năng tự làm sạch của sông (Streeter-Phelps)",
            "2. Đánh giá độc tính Amoni & Phân hạng nước (Emerson & QCVN 08)",
            "3. Chẩn đoán cảm biến & Khử nhiễu số liệu (Kalman 1D)",
            "4. Giám sát trôi dạt dữ liệu & Tự sửa chữa thông điệp (MLOps & DLQ)",
        ]
    )

    # Tab 1: Mô hình Streeter-Phelps
    with tab1:
        st.markdown(
            """
            <div style="font-size: 12px; color: #CBD5E1; margin-bottom: 12px; line-height: 1.5; background-color: #0F172A; padding: 10px; border-radius: 4px; border-left: 3px solid #06B6D4;">
                <strong>Giải thích công cụ:</strong> Mô phỏng khả năng tự làm sạch tự nhiên của dòng sông sau khi tiếp nhận chất ô nhiễm hữu cơ. Khi chất thải đi vào nguồn nước, vi sinh vật tiêu thụ oxy để phân hủy chất bẩn làm nồng độ oxy sụt giảm (tạo thành đáy võng oxy), sau đó dòng nước dần hấp thụ lại oxy từ không khí để hồi phục trạng thái trong lành.
            </div>
            """,
            unsafe_allow_html=True,
        )
        streeter_phelps_slider_fragment()

    # Tab 2: Động học Emerson & Phân hạng QCVN 08:2023
    with tab2:
        st.markdown(
            """
            <div style="font-size: 12px; color: #CBD5E1; margin-bottom: 12px; line-height: 1.5; background-color: #0F172A; padding: 10px; border-radius: 4px; border-left: 3px solid #06B6D4;">
                <strong>Giải thích công cụ:</strong> Amoni trong nước tồn tại ở hai dạng: ion ít độc (NH4+) và dạng khí tự do cực độc đối với cá (NH3). Trong môi trường nước có độ kiềm (pH) cao và nhiệt độ cao, khí NH3 độc hại sẽ tăng vọt gây tổn thương mang cá và làm cá ngạt chết hàng loạt.
            </div>
            """,
            unsafe_allow_html=True,
        )
        col_em1, col_em2, col_em3 = st.columns(3)
        with col_em1:
            ammonia_in = st.slider(
                "Tổng nồng độ amoni trong nước (mg/L):", min_value=0.1, max_value=20.0, value=2.5, step=0.1
            )
        with col_em2:
            ph_in = st.slider("Độ kiềm / axit của nước (pH):", min_value=6.0, max_value=9.5, value=8.2, step=0.1)
        with col_em3:
            temp_in = st.slider("Nhiệt độ nguồn nước (°C):", min_value=15.0, max_value=40.0, value=29.0, step=0.5)

        free_frac = EmersonAmmoniaKinetics.compute_free_fraction(ph=ph_in, temperature_c=temp_in)
        free_nh3 = EmersonAmmoniaKinetics.compute_free_ammonia(
            ammonia_total=ammonia_in, ph=ph_in, temperature_c=temp_in
        )
        toxicity = EmersonAmmoniaKinetics.evaluate_toxicity_level(free_nh3)

        classifier = QCVN082023Classifier()
        sample_dict = {
            "dissolved_oxygen": 6.0,
            "ph": ph_in,
            "ammonia": ammonia_in,
            "cod": 20.0,
            "tss": 30.0,
        }
        cls_result = classifier.classify_reading(sample_dict)
        overall_tier = cls_result.get("overall_tier", "B")

        t1, t2, t3, t4 = st.columns(4)
        with t1:
            st.markdown(
                render_scada_metric_tile("Tỷ lệ khí độc NH3 tự do", f"{free_frac * 100:.2f}", "%", "#06B6D4"),
                unsafe_allow_html=True,
            )
        with t2:
            st.markdown(
                render_scada_metric_tile(
                    "Nồng độ khí độc NH3", f"{free_nh3:.4f}", "mg/L", "#EF4444" if free_nh3 > 0.05 else "#10B981"
                ),
                unsafe_allow_html=True,
            )
        with t3:
            st.markdown(
                render_scada_metric_tile(
                    "Mức độ an toàn sinh thái",
                    toxicity,
                    "CẤP ĐỘ",
                    "#EF4444" if "NGUY CƠ" in toxicity or "CỰC KỲ" in toxicity else "#10B981",
                ),
                unsafe_allow_html=True,
            )
        with t4:
            st.markdown(
                render_scada_metric_tile("Phân hạng nước (QCVN 08:2023)", f"Mức {overall_tier}", "TIER", "#F59E0B"),
                unsafe_allow_html=True,
            )

        # Biểu đồ nhiệt 2 chiều: pH vs Nhiệt độ
        ph_range = np.linspace(6.5, 9.5, 30)
        temp_range = np.linspace(15.0, 35.0, 30)
        z_grid = np.zeros((len(temp_range), len(ph_range)))

        for i, t_val in enumerate(temp_range):
            for j, p_val in enumerate(ph_range):
                z_grid[i, j] = EmersonAmmoniaKinetics.compute_free_ammonia(
                    ammonia_total=ammonia_in, ph=float(p_val), temperature_c=float(t_val)
                )

        fig_hm = go.Figure(
            data=go.Heatmap(
                z=z_grid,
                x=ph_range,
                y=temp_range,
                colorscale="Viridis",
                colorbar={"title": "Khí độc NH3 tự do (mg/L)"},
                hovertemplate="Độ pH: %{x:.2f}<br>Nhiệt độ nước: %{y:.1f}°C<br>Nồng độ NH3 tự do: <b>%{z:.4f} mg/L</b><extra></extra>",
            )
        )
        fig_hm.add_trace(
            go.Scatter(
                x=[ph_in],
                y=[temp_in],
                mode="markers",
                marker={"size": 14, "color": "#EF4444", "symbol": "cross", "line": {"width": 2, "color": "#FFFFFF"}},
                name="Điểm vận hành thực tế hiện thời",
            )
        )
        layout_hm = get_plotly_noc_layout(
            title="BẢN ĐỒ NHIỆT BIỂU DIỄN NỒNG ĐỘ KHÍ ĐỘC NH3 THEO ĐỘ PH VÀ NHIỆT ĐỘ", height=380
        )
        fig_hm.update_layout(layout_hm)
        fig_hm.update_xaxes(title="Độ kiềm / axit (pH)")
        fig_hm.update_yaxes(title="Nhiệt độ nguồn nước (°C)")
        st.plotly_chart(fig_hm, use_container_width=True)

    # Tab 3: Khử nhiễu cảm biến qua Lọc Kalman 1D
    with tab3:
        st.markdown(
            """
            <div style="font-size: 12px; color: #CBD5E1; margin-bottom: 12px; line-height: 1.5; background-color: #0F172A; padding: 10px; border-radius: 4px; border-left: 3px solid #06B6D4;">
                <strong>Giải thích công cụ:</strong> Cảm biến lắp đặt trên sông thường bị bám rong rêu, bọt khí hoặc rác trôi dạt dẫn đến việc truyền về các xung tín hiệu sai lệch bất thường (nhiễu ảo). Thuật toán Lọc Kalman thích nghi giúp nhận diện các xung lỗi này và tự động tái tạo chuỗi số liệu thực của dòng sông.
            </div>
            """,
            unsafe_allow_html=True,
        )
        np.random.seed(42)
        n_points = 48
        t_steps = list(range(n_points))
        true_signal = 7.0 + 1.2 * np.sin(np.linspace(0, 3 * np.pi, n_points))
        raw_noise = true_signal + np.random.normal(0, 0.25, n_points)
        raw_noise[14] = 18.5  # Xung nhiễu tăng vọt
        raw_noise[31] = 0.5  # Xung nhiễu sụt giảm

        detector = SensorFaultDetector()
        spike_indices = detector.detect_spikes(raw_noise.tolist(), threshold_mad=3.5)

        kf = AdaptiveKalmanFilter1D(q=0.01, r_base=0.1, r_spike_multiplier=1000.0)
        filtered_series = kf.filter_series(raw_noise.tolist(), spike_indices=spike_indices)

        fig_kf = go.Figure()
        fig_kf.add_trace(
            go.Scatter(
                x=t_steps,
                y=raw_noise,
                mode="lines+markers",
                name="Dữ liệu đo thô từ cảm biến (Có xung nhiễu)",
                line={"color": "#64748B", "width": 1},
                marker={"size": 4, "color": "#64748B"},
            )
        )
        if spike_indices:
            fig_kf.add_trace(
                go.Scatter(
                    x=[t_steps[idx] for idx in spike_indices],
                    y=[raw_noise[idx] for idx in spike_indices],
                    mode="markers",
                    name="Xung nhiễu bất thường phát hiện",
                    marker={"size": 12, "color": "#EF4444", "symbol": "circle-open", "line": {"width": 2}},
                )
            )
        fig_kf.add_trace(
            go.Scatter(
                x=t_steps,
                y=filtered_series,
                mode="lines",
                name="Đường số liệu thực tế sau làm mịn (Lọc Kalman 1D)",
                line={"color": "#06B6D4", "width": 3},
            )
        )
        layout_kf = get_plotly_noc_layout(
            title="LOẠI BỎ TÍN HIỆU ẢO VÀ LÀM MỊN DỮ LIỆU CẢM BIẾN (BỘ LỌC KALMAN 1D)", height=380
        )
        fig_kf.update_layout(layout_kf)
        fig_kf.update_xaxes(title="Mốc thời gian đo (Giờ)")
        fig_kf.update_yaxes(title="Oxy hòa tan (DO - mg/L)")
        st.plotly_chart(fig_kf, use_container_width=True)

    # Tab 4: Giám sát trôi dạt dữ liệu & Dead Letter Queue (DLQ)
    with tab4:
        st.markdown(
            """
            <div style="font-size: 12px; color: #CBD5E1; margin-bottom: 12px; line-height: 1.5; background-color: #0F172A; padding: 10px; border-radius: 4px; border-left: 3px solid #06B6D4;">
                <strong>Giải thích công cụ:</strong> Hệ thống tự động theo dõi hiện tượng thay đổi đặc tính dòng nước theo mùa (trôi dạt dữ liệu) để cảnh báo khi mô hình trí tuệ nhân tạo cần được huấn luyện lại. Đồng thời, bàn điều khiển cho phép tự động sửa chữa các gói tin dữ liệu bị lỗi định dạng trước khi đưa vào kho dữ liệu.
            </div>
            """,
            unsafe_allow_html=True,
        )
        ref_data = np.random.normal(7.2, 0.8, 100).tolist()
        curr_data = np.random.normal(5.8, 1.4, 100).tolist()

        psi_val = HydrologicalDriftMonitor.compute_psi(ref_data, curr_data, num_bins=10)
        ks_stat, ks_pval, is_drift = HydrologicalDriftMonitor.compute_ks_drift(ref_data, curr_data, alpha=0.05)

        d1, d2, d3, d4 = st.columns(4)
        with d1:
            st.markdown(
                render_scada_metric_tile(
                    "Chỉ số ổn định phân bố (PSI)", f"{psi_val:.4f}", "ĐIỂM", "#EF4444" if psi_val > 0.25 else "#10B981"
                ),
                unsafe_allow_html=True,
            )
        with d2:
            st.markdown(
                render_scada_metric_tile("Độ lệch phân bố (Kiểm định KS)", f"{ks_stat:.4f}", "GIÁ TRỊ", "#06B6D4"),
                unsafe_allow_html=True,
            )
        with d3:
            st.markdown(
                render_scada_metric_tile(
                    "Mức ý nghĩa thống kê (P-value)",
                    f"{ks_pval:.2e}",
                    "P-VAL",
                    "#EF4444" if ks_pval < 0.05 else "#10B981",
                ),
                unsafe_allow_html=True,
            )
        with d4:
            st.markdown(
                render_scada_metric_tile(
                    "Đánh giá trôi dạt dữ liệu",
                    "Phát hiện trôi dạt" if is_drift else "Phân bố ổn định",
                    "TRẠNG THÁI",
                    "#EF4444" if is_drift else "#10B981",
                ),
                unsafe_allow_html=True,
            )

        st.markdown("<div style='height: 16px;'></div>", unsafe_allow_html=True)

        st.markdown(
            """
            <div style="font-family: 'JetBrains Mono', monospace; font-size: 13px; font-weight: 700; color: #F59E0B; margin-bottom: 8px;">
                BÀN ĐIỀU KHIỂN TỰ ĐỘNG KHẮC PHỤC DỮ LIỆU LỖI (DEAD LETTER QUEUE SELF-HEALING)
            </div>
            """,
            unsafe_allow_html=True,
        )
        sample_broken_json = json.dumps(
            {
                "station_id": "ST_HONG_LB_01",
                "dissolved_oxygen": "6.85",  # Kiểu chuỗi ký tự sai quy chuẩn
                "ph": 15.2,  # Vượt quá giới hạn vật lý 0 - 14
                "temperature": None,  # Trường dữ liệu bị thiếu
                "timestamp": "2026-11-13 10:00:00",  # Sai định dạng ISO-8601 UTC
            },
            indent=2,
        )

        dlq_col1, dlq_col2 = st.columns(2)
        with dlq_col1:
            st.markdown(
                "<div style='font-size: 11px; color: #EF4444; font-weight: bold;'>DỮ LIỆU GÓI TIN BỊ LỖI ĐỊNH DẠNG BAN ĐẦU:</div>",
                unsafe_allow_html=True,
            )
            input_dlq = st.text_area("Gói tin JSON lỗi:", value=sample_broken_json, height=180, key="dlq_input_area")

        with dlq_col2:
            st.markdown(
                "<div style='font-size: 11px; color: #10B981; font-weight: bold;'>KẾT QUẢ GÓI TIN SAU KHI HỆ THỐNG TỰ ĐỘNG CHUẨN HÓA:</div>",
                unsafe_allow_html=True,
            )
            try:
                engine = DLQRecoveryEngine()
                parsed_in = json.loads(input_dlq)
                healed_result = engine.heal_payload(parsed_in)
                st.json(healed_result, expanded=True)
            except Exception as e:  # noqa: BLE001
                st.error(f"Lỗi cú pháp định dạng JSON: {e}")
