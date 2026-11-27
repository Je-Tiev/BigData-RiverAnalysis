"""Incident Management Kanban Board, Dual RCA, Field Dispatch SOP, and Cryptographic Audit Trail (Screen 3: INCIDENTS)."""

from typing import Any

import pandas as pd
import streamlit as st

from src.contracts.river_schema import CRITICAL_THRESHOLDS
from src.dashboard.components.incident_card import render_incident_card
from src.dashboard.state.session_state import (
    IncidentSeverity,
    IncidentStatus,
    SessionStateManager,
    safe_fragment,
)
from src.dashboard.styles.labels_vi import ACTION_LABELS_VI, PARAMETER_METADATA, ROLE_LABELS_VI
from src.dashboard.styles.theme import render_scada_metric_tile


@safe_fragment
def incident_dispatch_fragment(incident: dict[str, Any]) -> None:
    """Isolated fragment managing Dual-Layer RCA analysis, SOP checklists, and rapid team dispatch."""
    state_mgr = SessionStateManager()
    inc_id = incident.get("incident_id", "N/A")
    status = incident.get("status", IncidentStatus.NEW.value).upper()
    metrics = incident.get("metrics_snapshot", {})
    severity = incident.get("severity", IncidentSeverity.HIGH.value).upper()
    station_id = incident.get("station_id", "N/A")

    st.markdown(
        f"""
        <div style="font-family: 'JetBrains Mono', monospace; font-size: 14px; font-weight: 700; color: #06B6D4; margin-bottom: 12px;">
            PHÂN TÍCH NGUYÊN NHÂN GỐC VÀ ĐIỀU PHỐI XỬ LÝ SỰ CỐ: <span style="color: #F8FAFC;">{inc_id}</span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    rca_col1, rca_col2 = st.columns(2)

    # Lớp 1: Vi phạm ngưỡng quy chuẩn kỹ thuật quốc gia QCVN 08:2023
    with rca_col1:
        st.markdown(
            """
            <div style="font-size: 12px; font-weight: 700; color: #EF4444; font-family: 'JetBrains Mono', monospace; margin-bottom: 6px;">
                [LỚP 1: QUY CHUẨN KỸ THUẬT QUỐC GIA QCVN 08:2023]
            </div>
            """,
            unsafe_allow_html=True,
        )
        violations = []
        for param, val in metrics.items():
            thresh = CRITICAL_THRESHOLDS.get(param)
            param_meta = PARAMETER_METADATA.get(param, {})
            p_name = param_meta.get("ten_hien_thi", param)
            p_unit = param_meta.get("don_vi", "")
            unit_display = f" {p_unit}" if p_unit else ""

            if thresh:
                if "max" in thresh and float(val) > thresh["max"]:
                    violations.append(
                        f"• <strong>{p_name}</strong> = {val}{unit_display} vượt ngưỡng tối đa quy định ({thresh['max']}{unit_display})"
                    )
                elif "min" in thresh and float(val) < thresh["min"]:
                    violations.append(
                        f"• <strong>{p_name}</strong> = {val}{unit_display} suy giảm dưới ngưỡng tối thiểu quy định ({thresh['min']}{unit_display})"
                    )

        if violations:
            st.markdown(
                f"<div style='font-size: 11px; color: #FCA5A5; background-color: #450A0A; padding: 8px; border-radius: 4px; border: 1px solid #7F1D1D;'>{'<br>'.join(violations)}</div>",
                unsafe_allow_html=True,
            )
        else:
            st.markdown(
                "<div style='font-size: 11px; color: #86EFAC; background-color: #064E3B; padding: 8px; border-radius: 4px;'>• Toàn bộ các thông số quan trắc nằm trong ngưỡng giới hạn an toàn danh định.</div>",
                unsafe_allow_html=True,
            )

    # Lớp 2: Mô hình học máy phát hiện biến động bất thường
    with rca_col2:
        st.markdown(
            """
            <div style="font-size: 12px; font-weight: 700; color: #38BDF8; font-family: 'JetBrains Mono', monospace; margin-bottom: 6px;">
                [LỚP 2: MÔ HÌNH PHÁT HIỆN BIẾN ĐỘNG BẤT THƯỜNG]
            </div>
            """,
            unsafe_allow_html=True,
        )
        reason = incident.get(
            "anomaly_reason", "Phát hiện mẫu hình dữ liệu bất thường trong phân bố không gian lưu vực."
        )
        st.markdown(
            f"""
            <div style='font-size: 11px; color: #E2E8F0; background-color: #0F172A; padding: 8px; border-radius: 4px; border: 1px solid #334155;'>
                • <strong>Mô hình giám sát:</strong> Ensemble Isolation Forest v1.2 (Học máy không giám sát)<br>
                • <strong>Điểm số bất thường:</strong> <span style="color: {"#EF4444" if severity == "CRITICAL" else "#F59E0B"}; font-weight: bold;">{0.88 if severity == "CRITICAL" else 0.72}</span><br>
                • <strong>Diễn giải thuật toán:</strong> {reason}
            </div>
            """,
            unsafe_allow_html=True,
        )

    st.markdown("<div style='height: 10px;'></div>", unsafe_allow_html=True)

    # Kiểm tra quyền tác nghiệp RBAC
    profile = state_mgr.get_role_profile()
    if not profile.can_dispatch:
        st.info(
            "Chế độ xem: Tài khoản hiện tại chỉ có quyền theo dõi tiến độ. Quyền điều động và nghiệm thu thuộc về Cán bộ Hiện trường và Quản trị Hệ thống."
        )
        return

    st.markdown(
        """
        <div style="font-size: 12px; font-weight: 700; color: #F8FAFC; font-family: 'JetBrains Mono', monospace; margin-bottom: 6px;">
            BIỂU MẪU ĐIỀU PHỐI ĐỘI KIỂM TRA HIỆN TRƯỜNG (QUY TRÌNH SOP)
        </div>
        """,
        unsafe_allow_html=True,
    )

    col_team, col_eta = st.columns([2, 1])
    with col_team:
        team_options = [
            "Đội Phản Ứng Nhanh 1 - Hà Nội (Lưu vực sông Hồng - Thái Bình)",
            "Đội Phản Ứng Nhanh 2 - Đà Nẵng (Lưu vực sông Miền Trung)",
            "Đội Phản Ứng Nhanh 3 - TP.HCM (Lưu vực sông Đồng Nai - Sài Gòn)",
            "Đội Phản Ứng Nhanh 4 - Cần Thơ (Lưu vực sông Tiền - Hậu)",
        ]
        assigned_team = st.selectbox("Đội phản ứng nhanh:", options=team_options, key="dispatch_team_select")

    with col_eta:
        eta_val = st.selectbox(
            "Thời gian tiếp cận dự kiến:",
            options=["30 phút", "1 giờ", "2 giờ", "4 giờ"],
            key="dispatch_eta_select",
        )

    chk1 = st.checkbox(
        "Gửi tín hiệu cảnh báo tự động tới các trạm quan trắc hạ lưu qua luồng dữ liệu",
        value=True,
        key=f"sop1_{inc_id}",
    )
    chk2 = st.checkbox(
        "Thông báo khẩn cấp tới các nhà máy nước sinh hoạt tạm ngừng thu nước thô",
        value=True,
        key=f"sop2_{inc_id}",
    )
    chk3 = st.checkbox(
        "Lệnh cho đội hiện trường lấy 3 mẫu nước đối chứng phân tích tại phòng thí nghiệm",
        value=True,
        key=f"sop3_{inc_id}",
    )
    chk4 = st.checkbox(
        "Thông báo cho Chi cục Bảo vệ Môi trường địa phương phối hợp thanh tra nguồn xả",
        value=False,
        key=f"sop4_{inc_id}",
    )

    selected_sops = []
    if chk1:
        selected_sops.append("Bật cảnh báo hạ lưu")
    if chk2:
        selected_sops.append("Ngắt thu nước thô")
    if chk3:
        selected_sops.append("Lấy mẫu đối chứng ISO 17025")
    if chk4:
        selected_sops.append("Báo Sở TN&MT")

    if status in [IncidentStatus.NEW.value, IncidentStatus.ACKNOWLEDGED.value]:
        if st.button(
            "XÁC NHẬN ĐIỀU ĐỘNG VÀ CHUYỂN TRẠNG THÁI XỬ LÝ",
            key=f"btn_confirm_dispatch_{inc_id}",
            type="primary",
            use_container_width=True,
        ):
            state_mgr.dispatch_incident(
                incident_id=inc_id,
                team_name=assigned_team.split(" - ")[0],
                sop_actions=selected_sops,
                eta=eta_val,
            )
            st.success(f"Đã điều động {assigned_team.split(' - ')[0]} tới trạm {station_id}!")
            st.rerun()

    elif status == IncidentStatus.IN_PROGRESS.value:
        res_notes = st.text_area(
            "Ghi chú kết quả khắc phục và nghiệm thu hiện trường:",
            value="Đã kiểm tra van xả thải, chỉ số DO và COD đã hồi phục về mức an toàn theo quy chuẩn QCVN 08.",
            key=f"resolve_notes_{inc_id}",
        )
        if st.button("NGHIỆM THU HIỆN TRƯỜNG VÀ ĐÓNG SỰ CỐ", key=f"btn_resolve_{inc_id}", use_container_width=True):
            state_mgr.resolve_incident(incident_id=inc_id, resolution_notes=res_notes)
            st.success(f"Đã nghiệm thu và đóng sự cố {inc_id} thành công!")
            st.rerun()


def render_incident_view() -> None:
    """Renders Screen 3: 4-Stage Kanban Board, Dual RCA, Dispatch SOP Form & SHA-256 Audit Trail."""
    state_mgr = SessionStateManager()

    all_incidents = state_mgr.get_incidents()
    new_incidents = [i for i in all_incidents if i.get("status") == IncidentStatus.NEW.value]
    ack_incidents = [i for i in all_incidents if i.get("status") == IncidentStatus.ACKNOWLEDGED.value]
    prog_incidents = [i for i in all_incidents if i.get("status") == IncidentStatus.IN_PROGRESS.value]
    res_incidents = [i for i in all_incidents if i.get("status") == IncidentStatus.RESOLVED.value]

    # 1. Vùng 1: Thống kê 4 giai đoạn tiến độ
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        st.markdown(
            render_scada_metric_tile("1. MỚI PHÁT HIỆN", str(len(new_incidents)), "SỰ CỐ", "#EF4444"),
            unsafe_allow_html=True,
        )
    with c2:
        st.markdown(
            render_scada_metric_tile("2. ĐÃ TIẾP NHẬN", str(len(ack_incidents)), "SỰ CỐ", "#F59E0B"),
            unsafe_allow_html=True,
        )
    with c3:
        st.markdown(
            render_scada_metric_tile("3. ĐANG XỬ LÝ", str(len(prog_incidents)), "SỰ CỐ", "#06B6D4"),
            unsafe_allow_html=True,
        )
    with c4:
        st.markdown(
            render_scada_metric_tile("4. ĐÃ KHẮC PHỤC", str(len(res_incidents)), "SỰ CỐ", "#10B981"),
            unsafe_allow_html=True,
        )

    st.markdown("<div style='height: 16px;'></div>", unsafe_allow_html=True)

    # 2. Vùng 2: Bảng Kanban 4 cột trực quan
    k1, k2, k3, k4 = st.columns(4)

    def _make_ack(iid: str):
        def _fn(_):
            state_mgr.acknowledge_incident(iid)
            st.rerun()

        return _fn

    def _make_disp(iid: str):
        def _fn(_):
            state_mgr.set_state("selected_incident_id", iid)
            st.rerun()

        return _fn

    with k1:
        st.markdown(
            "<div style='font-family: monospace; font-size: 12px; font-weight: 700; color: #EF4444; border-bottom: 2px solid #EF4444; padding-bottom: 4px; margin-bottom: 8px;'>[1. MỚI PHÁT HIỆN]</div>",
            unsafe_allow_html=True,
        )
        for inc in new_incidents:
            iid = inc["incident_id"]
            render_incident_card(
                inc, on_acknowledge=_make_ack(iid), on_dispatch=_make_disp(iid), key_prefix=f"k1_{iid}"
            )

    with k2:
        st.markdown(
            "<div style='font-family: monospace; font-size: 12px; font-weight: 700; color: #F59E0B; border-bottom: 2px solid #F59E0B; padding-bottom: 4px; margin-bottom: 8px;'>[2. ĐÃ TIẾP NHẬN]</div>",
            unsafe_allow_html=True,
        )
        for inc in ack_incidents:
            iid = inc["incident_id"]
            render_incident_card(
                inc, on_acknowledge=_make_ack(iid), on_dispatch=_make_disp(iid), key_prefix=f"k2_{iid}"
            )

    with k3:
        st.markdown(
            "<div style='font-family: monospace; font-size: 12px; font-weight: 700; color: #06B6D4; border-bottom: 2px solid #06B6D4; padding-bottom: 4px; margin-bottom: 8px;'>[3. ĐANG XỬ LÝ HIỆN TRƯỜNG]</div>",
            unsafe_allow_html=True,
        )
        for inc in prog_incidents:
            iid = inc["incident_id"]
            render_incident_card(
                inc, on_acknowledge=_make_ack(iid), on_dispatch=_make_disp(iid), key_prefix=f"k3_{iid}"
            )

    with k4:
        st.markdown(
            "<div style='font-family: monospace; font-size: 12px; font-weight: 700; color: #10B981; border-bottom: 2px solid #10B981; padding-bottom: 4px; margin-bottom: 8px;'>[4. ĐÃ KHẮC PHỤC XONG]</div>",
            unsafe_allow_html=True,
        )
        for inc in res_incidents:
            iid = inc["incident_id"]
            render_incident_card(
                inc, on_acknowledge=_make_ack(iid), on_dispatch=_make_disp(iid), key_prefix=f"k4_{iid}"
            )

    st.markdown("<div style='height: 20px;'></div>", unsafe_allow_html=True)

    # 3. Vùng 3: Phân tích nguyên nhân gốc & Biểu mẫu điều phối SOP
    selected_inc_id = state_mgr.get_state("selected_incident_id", "INC-ST_DONGNAI_BH_05")
    selected_inc = next(
        (i for i in all_incidents if i["incident_id"] == selected_inc_id), (all_incidents[0] if all_incidents else None)
    )

    if selected_inc:
        with st.container():
            incident_dispatch_fragment(selected_inc)

    # 4. Vùng 4: Bảng nhật ký kiểm toán bất biến (SHA-256)
    st.markdown("<div style='height: 24px;'></div>", unsafe_allow_html=True)
    st.markdown(
        """
        <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px;">
            <div style="font-family: 'JetBrains Mono', monospace; font-size: 13px; font-weight: 700; color: #06B6D4; letter-spacing: 0.05em;">
                NHẬT KÝ KIỂM TOÁN VẬN HÀNH BẤT BIẾN (NIÊM PHONG SHA-256)
            </div>
            <div style="font-size: 11px; color: #94A3B8;">Niêm phong mật mã 16 ký tự • Đảm bảo tính toàn vẹn và chống chối bỏ</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    trail = state_mgr.get_state("audit_trail", [])
    if trail:
        trail_data = [evt.to_dict() if hasattr(evt, "to_dict") else evt for evt in trail]
        df_trail = pd.DataFrame(trail_data)

        # Ánh xạ giá trị kỹ thuật sang tiếng Việt trước khi render bảng
        df_trail["user_role"] = df_trail["user_role"].map(lambda r: ROLE_LABELS_VI.get(r, r))
        df_trail["action"] = df_trail["action"].map(lambda a: ACTION_LABELS_VI.get(a, a))

        st.dataframe(
            df_trail,
            column_config={
                "timestamp": st.column_config.TextColumn("Thời gian ghi nhận (UTC)", width="medium"),
                "user_role": st.column_config.TextColumn("Vai trò thao tác", width="small"),
                "action": st.column_config.TextColumn("Hành động thực hiện", width="medium"),
                "details": st.column_config.TextColumn("Nội dung chi tiết xử lý", width="large"),
                "sha256_hash": st.column_config.TextColumn("Mã niêm phong an toàn", width="small"),
            },
            hide_index=True,
            use_container_width=True,
        )
    else:
        st.info("Chưa có sự kiện kiểm toán nào được ghi nhận trong phiên làm việc hiện tại.")
