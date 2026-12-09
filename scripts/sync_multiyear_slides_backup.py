"""Keep the local slide source aligned with the 33-month Spaces deck."""
import json
from pathlib import Path

path = Path(__file__).resolve().parents[1] / "docs/slides-data.json"
deck = json.loads(path.read_text(encoding="utf-8"))
pages = deck["pages"]
deck["title"] = "Phân tích chuyến xe NYC Taxi · 2024–09/2026"

pages[0]["notes"] = "Tập chính: 33 tháng Yellow Taxi 01/2024–09/2026. HDFS giữ file; Spark/YARN xử lý; DuckDB phục vụ API. Nguồn: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page"
p = pages[1]
p["title"] = "Dữ liệu NYC Yellow Taxi · 33 tháng"
p["metrics"] = [
    {"value": "123,47 triệu", "label": "bản ghi gốc · 33 file tháng"},
    {"value": "2,10 GB", "label": "Parquet gốc · 2.101.801.510 byte"},
    {"value": "2024–2026", "label": "2024, 2025 đủ năm; 2026 đến tháng 09"},
    {"value": "3 schema", "label": "2025 thêm CBD fee; 06/2026 thêm request source"},
]
p["footnote"] = "Nguồn NYC TLC; manifest ghi số dòng, byte và SHA256 từng file."
p["notes"] = "33 file 01/2024–09/2026; raw 123.471.721 dòng, 2.101.801.510 byte. data/raw/manifest-multi.json có SHA256 từng file."
p = pages[2]
for row, body in zip(p["rows"], [
    "33 Parquet gốc + zone lookup; manifest SHA256",
    "Một application xử lý từng tháng và chuẩn hóa cột chung",
    "33 thư mục tháng: clean, quality và metrics",
    "Mart theo giờ/tháng, dashboard và CSV",
]):
    row["body"] = body
p["footnote"] = "Tháng 01/2024 được giữ làm ca kiểm chứng chi tiết."
p["notes"] = "Spark application_1795806830644_0002 trên YARN SUCCEEDED; audit multi passed."
pages[4]["title"] = "Chất lượng dữ liệu · ca 01/2024"
pages[4]["subtitle"] = "01/2024: 92.774 dòng loại · 3,13% nguồn"
p = pages[5]
p["title"] = "Spark SQL ETL · 33 tháng"
p["body"] = "spark-submit --master yarn --deploy-mode cluster\n  pipeline/spark_etl_multi.py\n\n33 kỳ: đọc Parquet → quality_reason\naccepted → broadcast join zones\npartitionBy(trip_date) → clean Parquet\nquality counts + metrics từng tháng"
p["footnote"] = "Một YARN application; schema được chuẩn hóa bằng các cột nghiệp vụ chung."
p["notes"] = "Lệnh chạy scripts/run_hadoop_multi.ps1. 2025 và 2026 có schema khác 2024; Spark chọn các cột chung."
p = pages[6]
p["columns"][0]["body"] = "trips: view đọc Parquet sạch.\n\nhourly: ngày × giờ × zone × payment.\n\nmonthly, quality, metadata: tổng hợp và dấu vết."
p["notes"] = "Mart do pipeline/build_mart_multi.py dựng từ đầu ra HDFS. Trung bình = tổng measure / tổng chuyến."
pages[7]["rows"][0]["body"] = "KPI, xu hướng ngày/tháng, so sánh năm, giờ và zone"
pages[7]["notes"] = "API hỗ trợ phạm vi 01/2024–09/2026; 2026 chỉ có 9 tháng. Truy vấn parameter binding."
p = pages[8]
p["title"] = "117,62 triệu chuyến hợp lệ trong 33 tháng"
p["metrics"] = [
    {"value": "39,83 triệu", "label": "chuyến hợp lệ năm 2024 · 12 tháng"},
    {"value": "45,88 triệu", "label": "chuyến hợp lệ năm 2025 · 12 tháng"},
    {"value": "31,91 triệu", "label": "chuyến hợp lệ 01–09/2026"},
    {"value": "117,62 triệu", "label": "chuyến hợp lệ · toàn bộ 33 tháng"},
]
p["footnote"] = "Tổng tiền ghi nhận 3,392 tỷ USD; 2026 mới có 9 tháng."
p["notes"] = "Nguồn data/build_report_multi.json. Chính xác: 2024 39.828.791; 2025 45.881.678; 2026 31.908.977; tổng 117.619.446. Gross 3.391.587.309,53 USD."
pages[9]["title"] = "Giờ cao điểm · ca 01/2024"
pages[9]["subtitle"] = "Riêng 01/2024: 206.502 chuyến tại 18:00–19:00"
pages[10]["title"] = "Top khu vực đón · ca 01/2024"
pages[10]["subtitle"] = "Top 5 taxi zones trong tháng 01/2024 sau lọc"
p = pages[11]
p["title"] = "Dashboard nhiều năm và kịch bản demo"
p["columns"][0]["body"] = "Chọn toàn kỳ: 117.619.446 chuyến.\n\nChọn 2024, 2025, 2026; xem xu hướng tháng.\n\nLọc khu vực/thanh toán, phân trang, tải CSV."
p["columns"][1]["heading"] = "Dữ liệu đối chiếu"
p["columns"][1]["body"] = "2024: 39.828.791 chuyến.\n\n2025: 45.881.678 chuyến.\n\n2026 đến tháng 09: 31.908.977 chuyến."
p["notes"] = "Demo theo docs/DEMO.md; chọn toàn kỳ, từng năm, lọc và mở HDFS/YARN audit."
p = pages[12]
p["title"] = "Kiểm chứng Spark/YARN trên 33 tháng"
p["columns"][0]["body"] = "13 kiểm thử tự động thành công.\n\n33 file có SHA256 và số dòng nguồn.\n\nMỗi tháng: raw = quality; clean = metrics."
p["columns"][1]["body"] = "YARN FINISHED/SUCCEEDED · app _0002.\n\nHDFS có 33 thư mục silver.\n\nAudit passed: 117.619.446 chuyến sạch."
p["notes"] = "data/cluster-run-multi-20261128-022826.log; data/cluster_audit_multi.json. application_1795806830644_0002 SUCCEEDED."
p = pages[13]
p["columns"][0]["body"] = "Một DataNode, replication = 1.\n\n2026 mới có 9 tháng.\n\nTổng tiền ghi nhận không phải lợi nhuận."
p["columns"][1]["body"] = "Cập nhật tháng mới và kiểm tra schema.\n\nIngest tăng dần, quarantine đầy đủ.\n\nĐo hiệu năng, chịu lỗi trên nhiều node."
p["notes"] = "Spark/DuckDB hiện chạy CPU. Docker nhận NVIDIA RTX 4050 nhưng chưa có RAPIDS Accelerator. Xem docs/GPU.md."
p = pages[14]
p["rows"][0]["body"] = "README · mã nguồn · Docker · ZIP dữ liệu theo năm"
p["rows"][1]["body"] = "REPORT · DEMO · VALIDATION · GPU"
p["footnote"] = "API/dashboard: 127.0.0.1:8000 · audit: data/cluster_audit_multi.json"
p["notes"] = "Bàn giao source ZIP, ba ZIP dữ liệu theo năm, manifest SHA256 và kết quả audit."

path.write_text(json.dumps(deck, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
outline = path.with_name("slides-outline.md")
lines = ["# Nội dung slide và ghi chú diễn giả", "", "Slide Spaces: page_4f8b77fa7e60819195f47b506cd09535. Bản dự phòng khớp deck 33 tháng.", "", "## 1. Trang bìa", "", "Phân tích chuyến xe NYC Taxi · 01/2024–09/2026. Hadoop · Spark · DuckDB.", ""]
for index, page in enumerate(pages, 2):
    lines.extend([f"## {index}. {page['title']}", ""])
    if "metrics" in page:
        lines.extend(f"- {m['value']}: {m['label']}" for m in page["metrics"])
    elif "columns" in page:
        for column in page["columns"]:
            lines.extend([f"**{column['heading']}**", "", column["body"], ""])
    elif "rows" in page:
        lines.extend(f"- **{row['label']}**: {row['body']}" for row in page["rows"])
    elif "body" in page:
        lines.append(page["body"])
    if page.get("subtitle"):
        lines.extend(["", page["subtitle"]])
    if page.get("footnote"):
        lines.extend(["", page["footnote"]])
    lines.extend(["", f"**Ghi chú:** {page.get('notes','')}", ""])
outline.write_text("\n".join(lines) + "\n", encoding="utf-8")
