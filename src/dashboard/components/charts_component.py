"""Plotly Multi-Trace Time Series Component for Telemetry Visualization.

Provides standardized dark Plotly time-series figures with Vietnamese
parameter metadata, units, QCVN threshold lines, and natural language status insights.
Zero decorative emojis/icons are used.
"""

from typing import Any

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.contracts.river_schema import CRITICAL_THRESHOLDS
from src.dashboard.styles.colors import PARAMETER_COLOR_MAP
from src.dashboard.styles.labels_vi import (
    PARAMETER_METADATA,
    explain_metric_status,
    format_human_label,
)
from src.dashboard.styles.theme import get_plotly_noc_layout


def create_telemetry_trace_figure(
    df: pd.DataFrame,
    parameter: str,
    title: str = "",
    height: int = 300,
    trace_name: str | None = None,
) -> go.Figure:
    """Builds a single parameter Plotly figure with safety thresholds and Vietnamese metadata."""
    fig = go.Figure()

    if parameter not in df.columns or df.empty:
        return fig

    meta = PARAMETER_METADATA.get(parameter, {})
    disp_name = meta.get("ten_hien_thi", format_human_label(parameter))
    unit = meta.get("don_vi", "")
    unit_str = f" ({unit})" if unit else ""

    resolved_trace_name = trace_name or disp_name
    trace_color = PARAMETER_COLOR_MAP.get(parameter, "#06B6D4")

    # Main telemetry line
    fig.add_trace(
        go.Scatter(
            x=df["timestamp"],
            y=df[parameter],
            mode="lines+markers",
            name=resolved_trace_name,
            line={"color": trace_color, "width": 2},
            marker={"size": 4, "color": trace_color},
            hovertemplate=("<b>%{x}</b><br>" + f"{disp_name}: " + f"<b>%{{y:.2f}} {unit}</b><extra></extra>"),
        )
    )

    # Overlay critical hazard threshold if defined
    threshold_cfg = CRITICAL_THRESHOLDS.get(parameter)
    if threshold_cfg:
        if "max" in threshold_cfg:
            fig.add_hline(
                y=threshold_cfg["max"],
                line_dash="dash",
                line_color="#EF4444",
                line_width=1.5,
                annotation_text=f"Ngưỡng an toàn tối đa: {threshold_cfg['max']} {unit}".strip(),
                annotation_position="top right",
                annotation_font={"size": 9, "color": "#EF4444", "family": "JetBrains Mono, monospace"},
            )
        if "min" in threshold_cfg:
            fig.add_hline(
                y=threshold_cfg["min"],
                line_dash="dash",
                line_color="#EF4444",
                line_width=1.5,
                annotation_text=f"Ngưỡng an toàn tối thiểu: {threshold_cfg['min']} {unit}".strip(),
                annotation_position="bottom right",
                annotation_font={"size": 9, "color": "#EF4444", "family": "JetBrains Mono, monospace"},
            )

    fig_title = title or f"Diễn biến {disp_name}{unit_str}"
    y_axis_title = f"{disp_name} [{unit}]" if unit else disp_name

    layout_dict = get_plotly_noc_layout(
        title=fig_title,
        height=height,
        xaxis={
            "gridcolor": "#334155",
            "gridwidth": 1,
            "zeroline": False,
            "showline": True,
            "linecolor": "#334155",
            "title": {"text": "Thời gian quan trắc", "font": {"size": 10, "color": "#94A3B8"}},
            "tickfont": {"family": "JetBrains Mono, monospace", "size": 10, "color": "#94A3B8"},
        },
        yaxis={
            "gridcolor": "#334155",
            "gridwidth": 1,
            "zeroline": False,
            "showline": True,
            "linecolor": "#334155",
            "title": {"text": y_axis_title, "font": {"size": 10, "color": "#94A3B8"}},
            "tickfont": {"family": "JetBrains Mono, monospace", "size": 10, "color": "#94A3B8"},
        },
    )
    fig.update_layout(layout_dict)
    return fig


def render_telemetry_grid(
    hist_data: list[dict[str, Any]],
    parameters: list[str] | None = None,
    height: int = 280,
) -> None:
    """Renders a responsive 2-column grid of Plotly charts with Vietnamese labels and plain insights."""
    if not hist_data:
        st.info("Chưa có dữ liệu viễn thám chuỗi thời gian cho trạm quan trắc này.")
        return

    df = pd.DataFrame(hist_data)
    target_params = parameters or [
        "dissolved_oxygen",
        "ph",
        "temperature",
        "ammonia",
        "cod",
        "tss",
        "salinity",
        "coliform",
    ]

    available_params = [p for p in target_params if p in df.columns]

    for i in range(0, len(available_params), 2):
        cols = st.columns(2)
        p1 = available_params[i]
        meta1 = PARAMETER_METADATA.get(p1, {})
        disp1 = meta1.get("ten_hien_thi", format_human_label(p1))
        unit1 = meta1.get("don_vi", "")
        title1 = f"{disp1} ({unit1})" if unit1 else disp1

        with cols[0]:
            fig1 = create_telemetry_trace_figure(df, p1, title=title1, height=height)
            st.plotly_chart(fig1, use_container_width=True)
            if not df[p1].empty:
                last_val1 = float(df[p1].dropna().iloc[-1])
                st.caption(f"Trạng thái hiện thời: {explain_metric_status(p1, last_val1)}")

        if i + 1 < len(available_params):
            p2 = available_params[i + 1]
            meta2 = PARAMETER_METADATA.get(p2, {})
            disp2 = meta2.get("ten_hien_thi", format_human_label(p2))
            unit2 = meta2.get("don_vi", "")
            title2 = f"{disp2} ({unit2})" if unit2 else disp2

            with cols[1]:
                fig2 = create_telemetry_trace_figure(df, p2, title=title2, height=height)
                st.plotly_chart(fig2, use_container_width=True)
                if not df[p2].empty:
                    last_val2 = float(df[p2].dropna().iloc[-1])
                    st.caption(f"Trạng thái hiện thời: {explain_metric_status(p2, last_val2)}")
