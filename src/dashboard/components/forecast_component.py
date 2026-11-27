"""AI 72-Hour Multi-Step Forecast Visualization with 95% Confidence Interval Ribbon.

Visualizes multi-step ahead trajectory predictions with Conformal 95% CI ribbon,
Vietnamese parameter localization, ecological safety thresholds,
and clear serving connection status.
Zero decorative emojis/icons are used.
"""

from typing import Any

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.styles.labels_vi import (
    PARAMETER_METADATA,
    SERVING_MODE_VI,
    format_human_label,
)
from src.dashboard.styles.theme import get_plotly_noc_layout


def render_forecast_chart(
    forecast_result: dict[str, Any],
    target_param: str = "dissolved_oxygen",
    height: int = 360,
) -> None:
    """Visualizes multi-step ahead trajectory predictions with Conformal 95% CI ribbon."""
    trajectory = forecast_result.get("trajectory") or forecast_result.get("forecast_points", [])
    serving_mode = forecast_result.get("_serving_mode", "UNKNOWN")

    target_meta = PARAMETER_METADATA.get(target_param, {})
    target_name = target_meta.get("ten_hien_thi", format_human_label(target_param))
    target_unit = target_meta.get("don_vi", "mg/L")

    serving_label_vi = SERVING_MODE_VI.get(serving_mode, format_human_label(serving_mode))

    if not trajectory:
        st.warning("Không tìm thấy dữ liệu dự báo viễn thám cho trạm quan trắc đã chọn.")
        return

    df_fc = pd.DataFrame(trajectory)
    # Require expected columns or map standard aliases
    time_col = "forecast_timestamp" if "forecast_timestamp" in df_fc.columns else "timestamp"
    val_col = (
        "predicted_value"
        if "predicted_value" in df_fc.columns
        else ("predicted_do" if "predicted_do" in df_fc.columns else target_param)
    )
    lower_col = (
        "confidence_lower_95"
        if "confidence_lower_95" in df_fc.columns
        else ("do_lower_95" if "do_lower_95" in df_fc.columns else "lower_bound")
    )
    upper_col = (
        "confidence_upper_95"
        if "confidence_upper_95" in df_fc.columns
        else ("do_upper_95" if "do_upper_95" in df_fc.columns else "upper_bound")
    )

    fig = go.Figure()

    # 1. Upper Confidence Bound Trace (Invisible Line, acts as upper edge of fill)
    if upper_col in df_fc.columns:
        fig.add_trace(
            go.Scatter(
                x=df_fc[time_col],
                y=df_fc[upper_col],
                mode="lines",
                line={"width": 0},
                showlegend=False,
                name="Giới hạn trên 95% CI",
                hoverinfo="skip",
            )
        )

    # 2. Lower Confidence Bound Trace with Shaded Fill to Upper
    if lower_col in df_fc.columns:
        fig.add_trace(
            go.Scatter(
                x=df_fc[time_col],
                y=df_fc[lower_col],
                mode="lines",
                line={"width": 0},
                fill="tonexty",
                fillcolor="rgba(6, 182, 212, 0.15)",
                name="Dải biến động dự báo (Khoảng tin cậy 95%)",
                hoverinfo="skip",
            )
        )

    # 3. Median Trajectory Prediction Line
    fig.add_trace(
        go.Scatter(
            x=df_fc[time_col],
            y=df_fc[val_col],
            mode="lines+markers",
            name="Quỹ đạo dự báo trung vị (72 giờ)",
            line={"color": "#06B6D4", "width": 2.5},
            marker={"size": 5, "color": "#06B6D4"},
            hovertemplate=("<b>%{x}</b><br>" + f"Dự báo {target_name}: <b>%{{y:.2f}} {target_unit}</b><extra></extra>"),
        )
    )

    # 4. Critical Anoxia Safety Threshold (DO < 4.0 mg/L)
    if target_param == "dissolved_oxygen":
        fig.add_hline(
            y=4.0,
            line_dash="dash",
            line_color="#EF4444",
            line_width=1.5,
            annotation_text="Ngưỡng nguy hiểm gây ngạt cá: dưới 4.0 mg/L",
            annotation_position="bottom right",
            annotation_font={"size": 10, "color": "#EF4444", "family": "JetBrains Mono, monospace"},
        )

    # Serving Mode Annotation Pill
    mode_color = "#10B981" if "REMOTE" in serving_mode else "#F59E0B"
    title_text = (
        f"QUỸ ĐẠO DỰ BÁO {target_name.upper()} 72 GIỜ | "
        f"<span style='font-size:10px; color:{mode_color}; font-weight: 700;'>[{serving_label_vi}]</span>"
    )

    layout = get_plotly_noc_layout(
        title=title_text,
        height=height,
        xaxis={
            "gridcolor": "#334155",
            "gridwidth": 1,
            "zeroline": False,
            "showline": True,
            "linecolor": "#334155",
            "title": {"text": "Thời gian dự báo (72 giờ tới)", "font": {"size": 10, "color": "#94A3B8"}},
            "tickfont": {"family": "JetBrains Mono, monospace", "size": 10, "color": "#94A3B8"},
        },
        yaxis={
            "gridcolor": "#334155",
            "gridwidth": 1,
            "zeroline": False,
            "showline": True,
            "linecolor": "#334155",
            "title": {"text": f"{target_name} [{target_unit}]", "font": {"size": 10, "color": "#94A3B8"}},
            "tickfont": {"family": "JetBrains Mono, monospace", "size": 10, "color": "#94A3B8"},
        },
    )
    fig.update_layout(layout)
    st.plotly_chart(fig, use_container_width=True)

    st.caption(
        "Ghi chú khoa học: Dải bóng mờ màu xanh thể hiện khoảng biến động dự báo với độ tin cậy 95% "
        "(phương pháp Conformal Prediction không phụ thuộc giả định phân phối). "
        "Đường nét đứt màu đỏ biểu thị ngưỡng nguy hiểm gây ngạt cá (dưới 4.0 mg/L theo QCVN 08:2023)."
    )
