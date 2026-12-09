# Điều kiện hoàn thành đồ án Big Data

Project có ba mức kiểm chứng. Chỉ đánh dấu mức cuối khi có kết quả chạy thật trên máy hoặc VPS được dùng để bảo vệ.

| Mức | Điều kiện | Trạng thái 28/11/2026 |
|---|---|---|
| Dữ liệu và ứng dụng | NYC TLC Parquet được kiểm tra SHA256; dữ liệu được làm sạch; API và dashboard chạy với bộ lọc, CSV | Đạt |
| Spark SQL | Job Spark đọc đủ 33 file, phân loại, join zone, tổng hợp theo tháng; đối chiếu DuckDB | Đạt trên YARN; 01/2024 còn đối chiếu `local[2]` |
| Hadoop end-to-end | HDFS lưu raw và silver; Spark chạy `--master yarn --deploy-mode cluster`; YARN báo `SUCCEEDED`; audit mart báo `passed` | Đạt: application_1795806830644_0002, 28/11/2026 |

## Bằng chứng bắt buộc cho mức Hadoop end-to-end

1. `data/cluster-run-multi-20261128-022826.log` có application ID và trạng thái cuối `SUCCEEDED`.
2. `data/cluster_audit_multi.json` có `status: passed`, 33 tháng, 123.471.721 dòng nguồn và 117.619.446 dòng sạch.
3. Dashboard `/api/metadata` có `engine: spark-yarn-multi`; KPI toàn kỳ khớp mart và audit.
4. NameNode (9870) có `/taxi/raw` và `/taxi/silver-multi` với 33 thư mục; ResourceManager (8088) có application tương ứng.
5. `python -m pytest -q` ra 13 passed; test logic không thay thế bằng chứng cluster.

## Trước khi nộp

- Kiểm tra Docker Desktop đang chạy, mở `/api/metadata` để xác nhận `engine=spark-yarn-multi`.
- Chạy lại `scripts/package_project.py` sau khi chỉnh sửa; giữ thêm ba ZIP dữ liệu theo năm và SHA256SUMS.
- Đọc lại quy định môn học nếu giảng viên yêu cầu báo cáo `.docx`, video demo, benchmark hoặc mã nguồn Git; các đầu ra đó hiện chưa được yêu cầu và chưa có.
