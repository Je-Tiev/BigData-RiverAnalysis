"""Centralized Vietnamese Plain-Language Dictionary and Localization Metadata.

Provides domain-compliant Vietnamese labels, technical parameter explanations,
water quality thresholds (QCVN 08:2023/BTNMT & Decision 1460/QD-TCMT),
and human-readable status generators.
Zero decorative emojis or icons are used to adhere to national industrial standards.
"""

from typing import Any, Final

# ---------------------------------------------------------------------------
# 1. 18 Core & Expanded Physicochemical Water Quality Parameters
# ---------------------------------------------------------------------------
PARAMETER_METADATA: Final[dict[str, dict[str, str]]] = {
    "dissolved_oxygen": {
        "ten_hien_thi": "Oxy hòa tan (DO)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Lượng dưỡng khí oxy tự do hòa tan trong nước cần thiết cho sinh vật thở.",
        "nguong_an_toan_text": "Lớn hơn hoặc bằng 6.0 mg/L (Mức A), tối thiểu 4.0 mg/L (Mức B)",
        "tac_dong_doi_song": "Khi DO giảm dưới 4.0 mg/L gây ngạt cá; dưới 2.0 mg/L dẫn đến hiện tượng cá chết hàng loạt và bốc mùi hôi thối do phân hủy kỵ khí.",
    },
    "ph": {
        "ten_hien_thi": "Độ kiềm / Axit (pH)",
        "don_vi": "pH",
        "giai_thich_ngan": "Chỉ số đo mức độ tính axit hoặc kiềm tương đối của môi trường nước.",
        "nguong_an_toan_text": "Dao động trong khoảng an toàn từ 6.5 đến 8.5",
        "tac_dong_doi_song": "pH quá thấp gây ăn mòn đường ống dẫn và giải phóng ion kim loại nặng; pH quá cao làm tăng độc tính của hợp chất amoni đối với thủy sinh vật.",
    },
    "temperature": {
        "ten_hien_thi": "Nhiệt độ nguồn nước",
        "don_vi": "°C",
        "giai_thich_ngan": "Mức nhiệt lượng bề mặt dòng sông ảnh hưởng trực tiếp đến tốc độ phản ứng hóa sinh.",
        "nguong_an_toan_text": "Phù hợp điều kiện khí hậu nhiệt đới tự nhiên (22.0 - 32.0 °C)",
        "tac_dong_doi_song": "Nhiệt độ nước tăng cao làm giảm mạnh độ tan của oxy tự do, đẩy nhanh tốc độ phân hủy hữu cơ và thúc đẩy tảo bùng phát độc hại.",
    },
    "conductivity": {
        "ten_hien_thi": "Độ dẫn điện riêng (EC)",
        "don_vi": "µS/cm",
        "giai_thich_ngan": "Khả năng truyền dẫn dòng điện của nước, biểu thị tổng lượng ion khoáng hòa tan.",
        "nguong_an_toan_text": "Nước ngọt tự nhiên thường dưới 1.000 µS/cm",
        "tac_dong_doi_song": "Chỉ số dẫn điện tăng đột biến là dấu hiệu cảnh báo nước bị nhiễm mặn do triều cường hoặc nhận dòng xả thải chứa muối công nghiệp chưa qua xử lý.",
    },
    "ammonia": {
        "ten_hien_thi": "Amoni tổng số (NH4-N)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Hợp chất nitơ vô cơ hình thành từ quá trình phân rã chất thải hữu cơ và nước thải sinh hoạt.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 0.3 mg/L (Cấp sinh hoạt), tối đa 0.9 mg/L (Cấp nông nghiệp)",
        "tac_dong_doi_song": "Trong môi trường kiềm, amoni chuyển hóa thành khí NH3 cực kỳ độc hại làm tổn thương mang cá, giảm khả năng kháng bệnh và gây tử vong thủy sinh.",
    },
    "bod5": {
        "ten_hien_thi": "Nhu cầu oxy sinh hóa 5 ngày (BOD5)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Lượng oxy vi sinh vật tiêu thụ trong 5 ngày ở 20°C để phân hủy sinh học chất hữu cơ.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 4.0 mg/L (Mức A), tối đa 15.0 mg/L (Mức B)",
        "tac_dong_doi_song": "BOD5 cao chứng tỏ nguồn nước bị ô nhiễm nặng bởi rác thải sinh hoạt, phân bón nông nghiệp hoặc bùn hữu cơ đáy sông trôi dạt.",
    },
    "chloride": {
        "ten_hien_thi": "Hàm lượng Clorua (Cl-)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Hợp chất muối hòa tan phản ánh mức độ xâm nhập mặn hoặc dấu vết xả thải công nghiệp.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 250 mg/L cho mục đích ăn uống, sinh hoạt",
        "tac_dong_doi_song": "Nồng độ clorua vượt ngưỡng gây vị chát mặn cho nước, làm hư hại mùa màng nhạy cảm với mặn và ăn mòn nhanh chóng trạm bơm, công trình bê tông.",
    },
    "total_hardness": {
        "ten_hien_thi": "Độ cứng toàn phần (CaCO3)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Tổng nồng độ của các ion kim loại hóa trị hai hòa tan, chủ yếu là canxi và magie.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 300 mg/L đối với nước cấp sinh hoạt",
        "tac_dong_doi_song": "Nước có độ cứng cao gây đóng cặn dày trong đường ống và nồi hơi, tiêu tốn xà phòng trong giặt giũ và làm giảm hiệu suất trao đổi nhiệt.",
    },
    "turbidity_ntu": {
        "ten_hien_thi": "Độ đục quang học",
        "don_vi": "NTU",
        "giai_thich_ngan": "Độ suy giảm độ trong suốt của nước do các hạt phù sa, đất sét và vi sinh vật lơ lửng.",
        "nguong_an_toan_text": "Nước tự nhiên dưới 20 NTU; nước nguồn sau lắng dưới 5 NTU",
        "tac_dong_doi_song": "Độ đục cao cản trở ánh sáng mặt trời thâm nhập xuống đáy sông làm suy giảm quá trình quang hợp của thực vật thủy sinh và làm bồi lắng lòng hồ.",
    },
    "flow_rate_m3s": {
        "ten_hien_thi": "Lưu lượng dòng chảy sông",
        "don_vi": "m³/s",
        "giai_thich_ngan": "Thể tích khối nước chảy qua mặt cắt ngang lòng sông trong một giây.",
        "nguong_an_toan_text": "Duy trì dòng chảy môi trường tối thiểu theo quy định phân bổ tài nguyên lưu vực",
        "tac_dong_doi_song": "Lưu lượng kiệt làm giảm khả năng tự làm sạch tự nhiên của dòng sông, tạo điều kiện cho nước mặn từ biển ăn sâu vào nội đồng nội đô.",
    },
    "cod": {
        "ten_hien_thi": "Nhu cầu oxy hóa học (COD)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Lượng oxy cần thiết để oxy hóa toàn bộ các hợp chất hữu cơ và vô cơ dễ bị oxy hóa bằng tác nhân hóa học mạnh.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 15.0 mg/L (Mức A), tối đa 30.0 mg/L (Mức B)",
        "tac_dong_doi_song": "Chỉ số COD tăng cao thể hiện nguồn nước tiếp nhận nước thải công nghiệp chứa nhiều hóa chất độc hại khó phân hủy sinh học tự nhiên.",
    },
    "tss": {
        "ten_hien_thi": "Tổng chất rắn lơ lửng (TSS)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Khối lượng phần tử hạt rắn không hòa tan được giữ lại trên màng lọc chuẩn kích thước 0.45 micron.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 25.0 mg/L (Mức A), tối đa 50.0 mg/L (Mức B)",
        "tac_dong_doi_song": "Chất rắn lơ lửng bám vào mang cá cản trở hô hấp, ngăn cản ấu trùng sinh trưởng và gây tốn kém chi phí lắng lọc trong sản xuất nước sạch.",
    },
    "nitrate_no3": {
        "ten_hien_thi": "Hàm lượng Nitrat (NO3-N)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Sản phẩm oxy hóa cuối cùng của quá trình phân giải hợp chất chứa nitơ trong chu trình nitơ.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 2.0 mg/L (Mức A), tối đa 10.0 mg/L (Mức B)",
        "tac_dong_doi_song": "Nitrat kết hợp với phosphat gây hiện tượng phú dưỡng hóa làm bùng phát tảo độc nở hoa; dùng nước có nitrat cao gây hội chứng thiếu oxy máu ở trẻ nhỏ.",
    },
    "phosphate_po4": {
        "ten_hien_thi": "Hàm lượng Phosphat (PO4-P)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Hợp chất phospho hòa tan bắt nguồn từ phân bón nông nghiệp chảy tràn và chất tẩy rửa gia dụng.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 0.1 mg/L (Mức A), tối đa 0.3 mg/L (Mức B)",
        "tac_dong_doi_song": "Phosphat là yếu tố dinh dưỡng giới hạn chính thúc đẩy hiện tượng nở hoa nước làm cạn kiệt oxy hòa tan và suy thoái hệ thủy sinh.",
    },
    "coliform": {
        "ten_hien_thi": "Vi khuẩn Coliform tổng số",
        "don_vi": "MPN/100mL",
        "giai_thich_ngan": "Nhóm vi khuẩn chỉ thị sự nhiễm bẩn vi sinh vật gây bệnh bắt nguồn từ phân người và động vật máu nóng.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 2.500 MPN/100mL (Mức A), tối đa 7.500 MPN/100mL (Mức B)",
        "tac_dong_doi_song": "Coliform tăng cao phản ánh nguy cơ bùng phát dịch bệnh đường ruột nguy hiểm như tiêu chảy, dịch tả, thương hàn khi tiếp xúc hoặc dùng nguồn nước.",
    },
    "salinity": {
        "ten_hien_thi": "Độ mặn của nước",
        "don_vi": "ppt (phần nghìn)",
        "giai_thich_ngan": "Tổng khối lượng muối khoáng hòa tan tính bằng gam trong một kilôgam nước sông.",
        "nguong_an_toan_text": "Nước ngọt tuyệt đối dưới 0.25 ppt; ngưỡng cảnh báo ngắt bơm là 1.0 ppt",
        "tac_dong_doi_song": "Nước mặn vượt 1.0 ppt làm cháy rễ cây ăn trái vùng đồng bằng, vượt 4.0 ppt buộc các nhà máy nước sinh hoạt phải đóng cửa cống ngắt thu nước thô.",
    },
    "alkalinity": {
        "ten_hien_thi": "Độ kiềm tổng (CaCO3)",
        "don_vi": "mg/L",
        "giai_thich_ngan": "Khả năng trung hòa axit của môi trường nước nhờ hệ đệm bicarbonat và cacbonat tự nhiên.",
        "nguong_an_toan_text": "Khoảng tối ưu cho sinh thái lưu vực sông từ 60 đến 180 mg/L",
        "tac_dong_doi_song": "Độ kiềm ổn định giúp giữ vững độ pH của dòng sông khi có mưa axit hoặc nguồn nước thải axit xâm nhập bất ngờ, bảo vệ an toàn cho vỏ thủy sản.",
    },
    "true_colour": {
        "ten_hien_thi": "Độ màu thực tế",
        "don_vi": "Pt-Co",
        "giai_thich_ngan": "Mức độ màu của nước sinh ra từ các hợp chất axit humic hữu cơ hòa tan sau khi đã lọc sạch chất rắn lơ lửng.",
        "nguong_an_toan_text": "Nhỏ hơn hoặc bằng 15 Pt-Co đối với nguồn nước cấp sinh hoạt",
        "tac_dong_doi_song": "Độ màu cao làm giảm đáng kể tính thẩm mỹ cảnh quan du lịch sông nước và tạo ra các tiền chất độc hại như trihalomethane khi khử trùng bằng clo.",
    },
}

# ---------------------------------------------------------------------------
# 2. 5-Tier Water Quality Index (VN_WQI Decision 1460/QD-TCMT)
# ---------------------------------------------------------------------------
WQI_TIERS_VI: Final[dict[str, dict[str, Any]]] = {
    "VERY_GOOD": {
        "tier_key": "VERY_GOOD",
        "nhan_xep_loai": "Rất tốt",
        "dai_diem": "91 - 100",
        "diem_toi_thieu": 91.0,
        "mau_hex": "#10B981",
        "nhan_xet_chung": "Nguồn nước trong sạch, đạt chuẩn sinh thái cao nhất, hầu như không bị ảnh hưởng bởi ô nhiễm.",
        "sinh_hoat": "Sử dụng rất tốt cho mục đích cấp nước sinh hoạt sau khi thực hiện các bước xử lý thông thường.",
        "thuy_san": "Môi trường lý tưởng cho bảo tồn hệ sinh thái thủy sinh và nuôi trồng thủy hải sản giá trị cao.",
        "nong_nghiep": "Rất thích hợp cho tưới tiêu, trồng trọt nông nghiệp công nghệ cao và chăn nuôi an toàn sinh học.",
        "giao_thong": "Hoàn toàn thuận lợi cho giao thông vận tải thủy và các hoạt động thể thao, du lịch dưới nước.",
    },
    "GOOD": {
        "tier_key": "GOOD",
        "nhan_xep_loai": "Tốt",
        "dai_diem": "76 - 90",
        "diem_toi_thieu": 76.0,
        "mau_hex": "#06B6D4",
        "nhan_xet_chung": "Chất lượng nước ở mức tốt, có dấu hiệu xáo trộn nhẹ nhưng vẫn nằm trong phạm vi tự phục hồi của tự nhiên.",
        "sinh_hoat": "Sử dụng được cho mục đích cấp nước sinh hoạt nhưng cần áp dụng quy trình công nghệ xử lý phù hợp.",
        "thuy_san": "Phù hợp để bảo vệ đời sống thủy sinh vật và nuôi trồng thủy sản nước ngọt truyền thống.",
        "nong_nghiep": "Rất tốt cho các hoạt động tưới tiêu nông nghiệp, thau chua rửa mặn và cung cấp nước đồng ruộng.",
        "giao_thong": "Hoạt động giao thông thủy bình thường, duy trì cảnh quan môi trường dòng sông sạch đẹp.",
    },
    "MODERATE": {
        "tier_key": "MODERATE",
        "nhan_xep_loai": "Trung bình",
        "dai_diem": "51 - 75",
        "diem_toi_thieu": 51.0,
        "mau_hex": "#F59E0B",
        "nhan_xet_chung": "Chất lượng nước ở mức trung bình, có biểu hiện suy giảm oxy hoặc gia tăng hàm lượng dinh dưỡng hòa tan.",
        "sinh_hoat": "Chỉ sử dụng cho cấp nước sinh hoạt sau khi qua hệ thống xử lý công nghệ cao và khử trùng nghiêm ngặt.",
        "thuy_san": "Thích hợp cho các loài thủy sinh có sức đề kháng cao; cần giám sát liên tục hàm lượng oxy hòa tan.",
        "nong_nghiep": "Sử dụng tưới tiêu nông nghiệp bình thường và các mục đích làm mát máy móc công nghiệp nhẹ.",
        "giao_thong": "Phục vụ tốt cho giao thông đường thủy và các mục đích sinh hoạt ngoại cảnh không tiếp xúc trực tiếp.",
    },
    "POOR": {
        "tier_key": "POOR",
        "nhan_xep_loai": "Kém",
        "dai_diem": "26 - 50",
        "diem_toi_thieu": 26.0,
        "mau_hex": "#F97316",
        "nhan_xet_chung": "Nguồn nước bị ô nhiễm đáng kể, nồng độ oxy hòa tan xuống thấp và tiềm ẩn nguy cơ ngạt thủy sinh vật.",
        "sinh_hoat": "Không được dùng cho cấp nước sinh hoạt; cần xử lý đặc biệt và tẩy rửa nếu buộc phải dùng lại.",
        "thuy_san": "Hạn chế tối đa nuôi trồng thủy sản; nguy cơ cao gây sốc độc và làm cá chết rải rác khi thời tiết bất lợi.",
        "nong_nghiep": "Cần thận trọng khi tưới rau màu ăn sống; chỉ nên dùng cho cây công nghiệp chịu ô nhiễm tốt.",
        "giao_thong": "Vẫn đáp ứng cho tàu bè qua lại nhưng dòng sông có thể phát sinh bọt khí và mùi hôi vào mùa kiệt.",
    },
    "POLLUTED": {
        "tier_key": "POLLUTED",
        "nhan_xep_loai": "Ô nhiễm nặng",
        "dai_diem": "0 - 25",
        "diem_toi_thieu": 0.0,
        "mau_hex": "#EF4444",
        "nhan_xet_chung": "Nguồn nước bị ô nhiễm nghiêm trọng, hệ sinh thái tự nhiên bị phá vỡ, tiềm ẩn độc tố hóa học và vi sinh vật.",
        "sinh_hoat": "Nghiêm cấm tuyệt đối lấy nguồn nước này phục vụ ăn uống, chế biến thực phẩm và sinh hoạt dân sinh.",
        "thuy_san": "Hệ sinh thái thủy sinh bị hủy hoại; cá và sinh vật đáy không thể sinh tồn bình thường trong môi trường này.",
        "nong_nghiep": "Không được sử dụng để tưới tiêu vì nguy cơ tích tụ độc chất kim loại và vi khuẩn vào nông sản.",
        "giao_thong": "Chỉ phục vụ giao thông thủy vận chuyển hàng hóa; cần kích hoạt khẩn cấp phương án khắc phục sự cố nguồn nước.",
    },
}

# ---------------------------------------------------------------------------
# 3. RBAC Persona Roles
# ---------------------------------------------------------------------------
ROLE_LABELS_VI: Final[dict[str, str]] = {
    "EXECUTIVE": "Lãnh đạo Điều hành",
    "ENV_ENGINEER": "Chuyên viên Môi trường",
    "ENVIRONMENTAL_ENGINEER": "Chuyên viên Môi trường",
    "FIELD_OFFICER": "Cán bộ Hiện trường",
    "MLOPS_ADMIN": "Quản trị Hệ thống & Dự báo",
    "MLOPS_ENGINEER": "Quản trị Hệ thống & Dự báo",
}

# ---------------------------------------------------------------------------
# 4. Incident Lifecycle Statuses
# ---------------------------------------------------------------------------
INCIDENT_STATUS_VI: Final[dict[str, str]] = {
    "NEW": "Mới phát hiện",
    "ACKNOWLEDGED": "Đã tiếp nhận",
    "IN_PROGRESS": "Đang xử lý hiện trường",
    "RESOLVED": "Đã khắc phục xong",
}

# ---------------------------------------------------------------------------
# 5. Severity Tiers
# ---------------------------------------------------------------------------
SEVERITY_LABELS_VI: Final[dict[str, str]] = {
    "CRITICAL": "Báo động khẩn cấp",
    "HIGH": "Cảnh báo mức cao",
    "MEDIUM": "Cần theo dõi",
    "NOMINAL": "Bình thường / An toàn",
    "LOW": "Bình thường / An toàn",
    "INFO": "Thông tin quan trắc",
}

# ---------------------------------------------------------------------------
# 6. Operational Actions & Cryptographic Audit
# ---------------------------------------------------------------------------
ACTION_LABELS_VI: Final[dict[str, str]] = {
    "ROLE_SWITCH": "Chuyển đổi vai trò làm việc",
    "ACK_INCIDENT": "Tiếp nhận sự cố",
    "ACKNOWLEDGE_INCIDENT": "Tiếp nhận sự cố",
    "DISPATCH_INCIDENT": "Điều động đội kiểm tra hiện trường",
    "RESOLVE_INCIDENT": "Nghiệm thu và đóng sự cố",
    "EXPORT_REPORT": "Xuất báo cáo quan trắc",
    "DLQ_HEAL": "Tự sửa chữa thông điệp hỏng",
    "RETRAIN_MODEL": "Kích hoạt huấn luyện lại mô hình",
}

# ---------------------------------------------------------------------------
# 7. Service Infrastructure Probing Status
# ---------------------------------------------------------------------------
SERVICE_STATUS_VI: Final[dict[str, str]] = {
    "ACTIVE": "Đang hoạt động",
    "DEGRADED": "Phản hồi chậm",
    "UNREACHABLE": "Mất kết nối",
}

# ---------------------------------------------------------------------------
# 8. Model Serving Modes
# ---------------------------------------------------------------------------
SERVING_MODE_VI: Final[dict[str, str]] = {
    "REMOTE_FASTAPI": "Kết nối máy chủ trực tiếp",
    "LOCAL_MOCK": "Chế độ dữ liệu dự phòng",
    "IN_PROCESS_FALLBACK": "Chế độ dữ liệu dự phòng",
    "UNKNOWN": "Không xác định",
}

# ---------------------------------------------------------------------------
# 9. Reference National River Monitoring Stations
# ---------------------------------------------------------------------------
STATION_NAMES_VI: Final[dict[str, str]] = {
    "ST_HONG_LB_01": "Trạm Cầu Long Biên - Sông Hồng (Mã: HB-01)",
    "ST_DA_HB_02": "Trạm Hạ Lưu Thủy Điện Hòa Bình - Sông Đà (Mã: HB-02)",
    "ST_LO_VT_03": "Trạm Ngã Ba Sông Lô - Sông Lô, Việt Trì (Mã: VT-03)",
    "ST_HUONG_TP_04": "Trạm Cầu Tràng Tiền - Sông Hương, Huế (Mã: TT-04)",
    "ST_HAN_DN_05": "Trạm Cầu Rồng - Sông Hàn, Đà Nẵng (Mã: DN-05)",
    "ST_SAIGON_BC_06": "Trạm Bến Bạch Đằng - Sông Sài Gòn (Mã: SG-06)",
    "ST_SAIGON_SG_06": "Trạm Bến Bạch Đằng - Sông Sài Gòn (Mã: SG-06)",
    "ST_DONGNAI_CL_07": "Trạm Cát Lái - Sông Đồng Nai (Mã: ĐN-07)",
    "ST_DONGNAI_BH_05": "Trạm Cầu Hóa An - Sông Đồng Nai, Biên Hòa (Mã: ĐN-05)",
    "ST_TIEN_MYTHO_08": "Trạm Thành Phố Mỹ Tho - Sông Tiền (Mã: MT-08)",
    "ST_HAU_CT_09": "Trạm Cầu Cần Thơ - Sông Hậu (Mã: CT-09)",
    "ST_MA_TH_10": "Trạm Cầu Hàm Rồng - Sông Mã, Thanh Hóa (Mã: TH-10)",
}

# ---------------------------------------------------------------------------
# 10. Screen Navigation Labels
# ---------------------------------------------------------------------------
SCREEN_NAMES_VI: Final[dict[str, str]] = {
    "[NOC-GIS] Tổng Quan": "Màn hình Bản đồ Giám sát Không gian GIS",
    "[TELEMETRY] Viễn Thám & Dự Báo": "Màn hình Dữ liệu Viễn thám & Dự báo Xu hướng",
    "[INCIDENTS] Tác Nghiệp Sự Cố": "Màn hình Quản lý & Điều phối Xử trị Sự cố",
    "[HYDRO-OPS] Kỹ Thuật Thủy Văn": "Màn hình Kỹ thuật Thủy văn & Quản trị Hệ thống",
}


# ---------------------------------------------------------------------------
# 11. Helper Functions
# ---------------------------------------------------------------------------
def format_human_label(raw_key: str) -> str:
    """Translates raw codes, enums, or snake_case identifiers into clear Vietnamese labels.

    Args:
        raw_key: String key such as 'EXECUTIVE', 'dissolved_oxygen', 'NEW', 'CRITICAL'.

    Returns:
        Readable, grammatically polished Vietnamese text.
    """
    if not raw_key or not isinstance(raw_key, str):
        return "Không xác định"

    clean_key = raw_key.strip()
    upper_key = clean_key.upper()
    lower_key = clean_key.lower()

    # 1. Parameter Metadata Match
    if lower_key in PARAMETER_METADATA:
        return PARAMETER_METADATA[lower_key]["ten_hien_thi"]

    # 2. Station Names Match
    if upper_key in STATION_NAMES_VI:
        return STATION_NAMES_VI[upper_key]
    if clean_key in STATION_NAMES_VI:
        return STATION_NAMES_VI[clean_key]

    # 3. User Roles Match
    if upper_key in ROLE_LABELS_VI:
        return ROLE_LABELS_VI[upper_key]

    # 4. Incident Statuses Match
    if upper_key in INCIDENT_STATUS_VI:
        return INCIDENT_STATUS_VI[upper_key]

    # 5. Severities Match
    if upper_key in SEVERITY_LABELS_VI:
        return SEVERITY_LABELS_VI[upper_key]

    # 6. Action Labels Match
    if upper_key in ACTION_LABELS_VI:
        return ACTION_LABELS_VI[upper_key]

    # 7. Service Statuses Match
    if upper_key in SERVICE_STATUS_VI:
        return SERVICE_STATUS_VI[upper_key]

    # 8. Serving Mode Match
    if upper_key in SERVING_MODE_VI:
        return SERVING_MODE_VI[upper_key]

    # 9. Screen Navigation Match
    if clean_key in SCREEN_NAMES_VI:
        return SCREEN_NAMES_VI[clean_key]

    # 10. Fallback: Humanize snake_case or clean dashes
    humanized = clean_key.replace("_", " ").replace("-", " ")
    return humanized.capitalize()


def explain_metric_status(param_key: str, value: float) -> str:
    """Generates an intuitive, natural-sounding Vietnamese comment on water parameter readings.

    Args:
        param_key: Physicochemical parameter key (e.g., 'dissolved_oxygen', 'ph').
        value: Numeric reading observed.

    Returns:
        Scientifically accurate and natural sentence describing safety and ecological impact.
    """
    val = float(value)
    p_key = param_key.lower().strip()

    if p_key == "dissolved_oxygen":
        if val >= 6.0:
            return (
                f"Oxy hòa tan đạt {val:.2f} mg/L - Mức an toàn cao, môi trường lý tưởng cho thủy sinh phát triển mạnh."
            )
        if val >= 4.0:
            return f"Oxy hòa tan đạt {val:.2f} mg/L - Mức chấp nhận được, cần tiếp tục theo dõi biến động."
        if val >= 2.0:
            return f"Oxy hòa tan giảm sâu còn {val:.2f} mg/L - Báo động thiếu oxy, nguy cơ cao gây ngạt thở cho cá và sinh vật thủy sinh."
        return f"Oxy hòa tan suy giảm nghiêm trọng còn {val:.2f} mg/L - Tình trạng thiếu dưỡng khí cấp tính, đe dọa trực tiếp sự sống thủy sinh."

    if p_key == "ph":
        if 6.5 <= val <= 8.5:
            return f"Độ pH đạt {val:.2f} - Trạng thái cân bằng kiềm-axit ổn định, an toàn cho nguồn nước mặt."
        if val < 6.5:
            return f"Độ pH giảm xuống {val:.2f} - Nước có tính axit, có nguy cơ gây ăn mòn đường ống và giải phóng ion kim loại."
        return f"Độ pH tăng lên {val:.2f} - Nước có tính kiềm cao, làm tăng độc tính sinh học của amoni đối với thủy sinh vật."

    if p_key == "temperature":
        if 20.0 <= val <= 30.0:
            return f"Nhiệt độ nước đo được {val:.1f} °C - Mức nhiệt tự nhiên thích hợp cho dòng sông nhiệt đới."
        if val > 30.0:
            return f"Nhiệt độ nước tăng cao {val:.1f} °C - Làm suy giảm độ tan của oxy tự do và kích thích vi sinh vật phân hủy mạnh."
        return f"Nhiệt độ nước xuống thấp {val:.1f} °C - Giảm nhẹ tốc độ trao đổi chất của hệ sinh vật dòng chảy."

    if p_key == "ammonia":
        if val <= 0.3:
            return f"Nồng độ amoni {val:.3f} mg/L - Nằm trong ngưỡng an toàn cho phép của quy chuẩn cấp nước sinh hoạt."
        if val <= 0.9:
            return (
                f"Nồng độ amoni đạt {val:.3f} mg/L - Có dấu hiệu tiếp nhận chất thải hữu cơ, cần theo dõi trạm hạ lưu."
            )
        return f"Nồng độ amoni tăng cao {val:.3f} mg/L - Vượt ngưỡng an toàn nghiêm trọng, nguy cơ phát sinh độc tố NH3 gây độc cho nguồn nước."

    if p_key == "cod":
        if val <= 15.0:
            return f"Nhu cầu oxy hóa học (COD) đạt {val:.1f} mg/L - Mức ô nhiễm chất hữu cơ thấp, nguồn nước an toàn."
        if val <= 30.0:
            return f"Nhu cầu oxy hóa học (COD) đạt {val:.1f} mg/L - Mức ô nhiễm trung bình, đáp ứng cho tưới tiêu nông nghiệp."
        return f"Nhu cầu oxy hóa học (COD) tăng cao {val:.1f} mg/L - Nguồn nước có dấu hiệu tiếp nhận lượng lớn chất thải khó phân hủy sinh học."

    if p_key == "salinity":
        if val <= 0.25:
            return f"Độ mặn {val:.2f} ppt - Nguồn nước ngọt tự nhiên hoàn toàn trong lành, an toàn tuyệt đối cho cây trồng và sinh hoạt."
        if val <= 1.0:
            return f"Độ mặn {val:.2f} ppt - Nước có dấu hiệu nhiễm mặn nhẹ, các nhà máy nước cần tăng cường tần suất kiểm tra."
        if val <= 4.0:
            return f"Độ mặn lên tới {val:.2f} ppt - Xâm nhập mặn diện rộng, khuyến cáo không dùng tưới cho rau màu và cây ăn trái mẫn cảm."
        return f"Độ mặn tăng vọt {val:.2f} ppt - Tình trạng xâm nhập mặn nghiêm trọng, các nhà máy nước phải kích hoạt quy trình ngắt thu nước thô khẩn cấp."

    if p_key == "turbidity_ntu":
        if val <= 20.0:
            return f"Độ đục {val:.1f} NTU - Nước sông trong, hàm lượng phù sa và hạt cặn ở mức thấp."
        if val <= 100.0:
            return f"Độ đục {val:.1f} NTU - Nước mang lượng phù sa tự nhiên vừa phải, hệ sinh thái dòng chảy phát triển ổn định."
        return f"Độ đục tăng vọt {val:.1f} NTU - Nước có nhiều bùn cát lơ lửng, cần thời gian lắng trước khi đưa vào dây chuyền cấp nước."

    # General Fallback
    meta = PARAMETER_METADATA.get(p_key)
    if meta:
        return f"{meta['ten_hien_thi']} đo được {val:.2f} {meta['don_vi']} - {meta['giai_thich_ngan']}"
    return f"Thông số {format_human_label(p_key)} đo được {val:.2f} - Trạng thái đang được giám sát tự động."


def get_wqi_plain_description(score: float | None) -> dict[str, Any]:
    """Provides a comprehensive, easily understandable assessment of a Water Quality Index (WQI) score.

    Args:
        score: WQI numeric score on a 0 - 100 point scale.

    Returns:
        Dictionary containing tier label, hex color, plain summary, and clear recommendations
        for 4 primary water usage purposes (household, aquaculture, agriculture, navigation).
    """
    if score is None:
        return {
            "tier_key": "UNKNOWN",
            "nhan_xep_loai": "Chưa xác định",
            "dai_diem": "N/A",
            "diem_so": 0.0,
            "mau_hex": "#64748B",
            "nhan_xet_chung": "Chưa đủ dữ liệu quan trắc viễn thám để kết luận chỉ số chất lượng nước.",
            "sinh_hoat": "Tạm thời không sử dụng cho ăn uống hoặc sinh hoạt khi chưa có số liệu quan trắc đối chứng.",
            "thuy_san": "Cần lấy mẫu kiểm định độc lập trước khi thả giống hoặc thu hoạch thủy sản.",
            "nong_nghiep": "Chỉ lấy nước tưới khi cảm quan dòng chảy không có dấu hiệu nổi váng hoặc mùi lạ.",
            "giao_thong": "Phương tiện thủy lưu thông bình thường theo quy chế an toàn luồng lạch.",
        }

    sc = max(0.0, min(100.0, float(score)))

    if sc >= 91.0:
        tier_data = WQI_TIERS_VI["VERY_GOOD"]
    elif sc >= 76.0:
        tier_data = WQI_TIERS_VI["GOOD"]
    elif sc >= 51.0:
        tier_data = WQI_TIERS_VI["MODERATE"]
    elif sc >= 26.0:
        tier_data = WQI_TIERS_VI["POOR"]
    else:
        tier_data = WQI_TIERS_VI["POLLUTED"]

    result = dict(tier_data)
    result["diem_so"] = round(sc, 1)
    return result
