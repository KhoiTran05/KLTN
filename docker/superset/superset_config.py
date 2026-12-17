"""Cấu hình Superset cho môi trường demo local; phần không khai báo dùng mặc định (metadata SQLite trong /app/superset_home)."""

SECRET_KEY = "kltn-local-demo-secret-key"

# Số viết kiểu Việt Nam: 247.741.310 và 85,6%
D3_FORMAT = {"decimal": ",", "thousands": ".", "grouping": [3], "currency": ["", " ₫"]}

# Bảng màu chung của hai dashboard: 8 màu theo thứ tự cố định, đã kiểm tra phân biệt được với người mù màu
EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    {
        "id": "kltn",
        "label": "KLTN",
        "description": "",
        "isDefault": True,
        "colors": ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"],
    }
]
EXTRA_SEQUENTIAL_COLOR_SCHEMES = [
    {
        "id": "kltn_blue",
        "label": "KLTN xanh",
        "description": "",
        "isDiverging": False,
        "isDefault": True,
        "colors": ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"],
    }
]
