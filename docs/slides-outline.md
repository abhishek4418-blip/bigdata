# Nội dung slide và ghi chú diễn giả

Slide Spaces: page_4f8b77fa7e60819195f47b506cd09535. Bản dự phòng khớp deck 33 tháng.

## 1. Trang bìa

Phân tích chuyến xe NYC Taxi · 01/2024–09/2026. Hadoop · Spark · DuckDB.

## 2. Bài toán và phạm vi

**Câu hỏi phân tích**

Nhu cầu thay đổi theo ngày, giờ như thế nào?

Khu vực nào có nhiều chuyến đón?

Tổng tiền và hành trình trung bình là bao nhiêu?

**Sản phẩm của đồ án**

Pipeline batch có quy tắc làm sạch rõ ràng.

API và dashboard lọc dữ liệu thực.

Hai luồng chạy: laptop và cụm Hadoop.


**Ghi chú:** Tập chính: 33 tháng Yellow Taxi 01/2024–09/2026. HDFS giữ file; Spark/YARN xử lý; DuckDB phục vụ API. Nguồn: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

## 3. Dữ liệu NYC Yellow Taxi · 33 tháng

- 123,47 triệu: bản ghi gốc · 33 file tháng
- 2,10 GB: Parquet gốc · 2.101.801.510 byte
- 2024–2026: 2024, 2025 đủ năm; 2026 đến tháng 09
- 3 schema: 2025 thêm CBD fee; 06/2026 thêm request source

Nguồn NYC TLC; manifest ghi số dòng, byte và SHA256 từng file.

**Ghi chú:** 33 file 01/2024–09/2026; raw 123.471.721 dòng, 2.101.801.510 byte. data/raw/manifest-multi.json có SHA256 từng file.

## 4. Kiến trúc xử lý và phục vụ

- **Nguồn → HDFS bronze**: 33 Parquet gốc + zone lookup; manifest SHA256
- **Spark trên YARN**: Một application xử lý từng tháng và chuẩn hóa cột chung
- **HDFS silver**: 33 thư mục tháng: clean, quality và metrics
- **DuckDB → API → UI**: Mart theo giờ/tháng, dashboard và CSV

Tháng 01/2024 được giữ làm ca kiểm chứng chi tiết.

**Ghi chú:** Spark application_1795806830644_0002 trên YARN SUCCEEDED; audit multi passed.

## 5. Vai trò từng công nghệ

**Tầng xử lý theo lô**

HDFS: namespace và block dữ liệu.

YARN: cấp tài nguyên cho application.

Spark SQL: xử lý dữ liệu bằng DataFrame, không dùng Python UDF.

**Tầng tương tác**

DuckDB: lưu mart và truy vấn tổng hợp.

FastAPI: kiểm tra tham số, trả JSON/CSV.

HTML/CSS/JS: dashboard cùng nguồn với API.


**Ghi chú:** Nhấn mạnh khác biệt giữa lưu trữ, quản lý tài nguyên và tính toán. Spark không thay thế HDFS hoặc YARN. Trong chế độ cluster, driver chạy tại ApplicationMaster. DuckDB không được mô tả là máy chủ phân tán hay đang trực tiếp đọc HDFS trong project này. API không submit Spark mỗi lần người dùng bấm bộ lọc, vì chi phí khởi chạy job sẽ làm thao tác tương tác chậm. Nguồn: https://spark.apache.org/docs/3.5.3/running-on-yarn.html ; https://duckdb.org/docs/stable/clients/python/overview .

## 6. Chất lượng dữ liệu · ca 01/2024


01/2024: 92.774 dòng loại · 3,13% nguồn

Mỗi dòng nhận lý do lỗi đầu tiên. Invalid zone: 0 dòng.

**Ghi chú:** Nguồn dữ liệu: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page ; file yellow_tripdata_2024-01.parquet, SHA256 c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510. Số liệu sau lọc hợp đồng v1, tính từ data/dashboard_snapshot.json và data/build_report.json. Thứ tự xét: pickup thuộc kỳ; thời lượng trên 0 đến 24 giờ; quãng đường trên 0 đến 200 dặm; tổng tiền trên 0 đến 2.000 USD; ID khu vực 1–265. Số liệu trong chart theo nhóm, không theo thứ tự kiểm tra. Nhóm không chồng lấn. Ngưỡng là lựa chọn đồ án, không phải chuẩn TLC. Dòng có tổng tiền âm có thể là hoàn/điều chỉnh, bị loại vì không thuộc phạm vi chuyến có tổng tiền dương. Không xóa trùng khi không có khóa chuyến duy nhất.

## 7. Spark SQL ETL · 33 tháng

spark-submit --master yarn --deploy-mode cluster
  pipeline/spark_etl_multi.py

33 kỳ: đọc Parquet → quality_reason
accepted → broadcast join zones
partitionBy(trip_date) → clean Parquet
quality counts + metrics từng tháng

Một YARN application; schema được chuẩn hóa bằng các cột nghiệp vụ chung.

**Ghi chú:** Lệnh chạy scripts/run_hadoop_multi.ps1. 2025 và 2026 có schema khác 2024; Spark chọn các cột chung.

## 8. DuckDB mart và cách tính KPI

**Mô hình phục vụ**

trips: view đọc Parquet sạch.

hourly: ngày × giờ × zone × payment.

monthly, quality, metadata: tổng hợp và dấu vết.

**Trung bình có trọng số**

Tiền trung bình = tổng tiền / tổng chuyến.

Quãng đường, thời lượng dùng cùng nguyên tắc.

Tập rỗng: count = 0; trung bình = null.


Bảng hourly giữ các tổng cộng gộp; không lấy trung bình của các trung bình.

**Ghi chú:** Mart do pipeline/build_mart_multi.py dựng từ đầu ra HDFS. Trung bình = tổng measure / tổng chuyến.

## 9. API và luồng sử dụng

- **/api/dashboard**: KPI, xu hướng ngày/tháng, so sánh năm, giờ và zone
- **/api/trips**: Chi tiết chuyến; phân trang tối đa 100 dòng/request
- **/api/export**: CSV tổng hợp ngày theo cùng bộ lọc
- **/api/metadata**: Engine, số dòng, quy tắc, nguồn và checksum

Tham số ngày, borough, payment được kiểm tra; truy vấn dùng parameter binding.

**Ghi chú:** API hỗ trợ phạm vi 01/2024–09/2026; 2026 chỉ có 9 tháng. Truy vấn parameter binding.

## 10. 117,62 triệu chuyến hợp lệ trong 33 tháng

- 39,83 triệu: chuyến hợp lệ năm 2024 · 12 tháng
- 45,88 triệu: chuyến hợp lệ năm 2025 · 12 tháng
- 31,91 triệu: chuyến hợp lệ 01–09/2026
- 117,62 triệu: chuyến hợp lệ · toàn bộ 33 tháng

Tổng tiền ghi nhận 3,392 tỷ USD; 2026 mới có 9 tháng.

**Ghi chú:** Nguồn data/build_report_multi.json. Chính xác: 2024 39.828.791; 2025 45.881.678; 2026 31.908.977; tổng 117.619.446. Gross 3.391.587.309,53 USD.

## 11. Giờ cao điểm · ca 01/2024


Riêng 01/2024: 206.502 chuyến tại 18:00–19:00

Trục ngang: giờ đón tại New York · trục dọc: số chuyến sau lọc

**Ghi chú:** Nguồn dữ liệu: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page ; file yellow_tripdata_2024-01.parquet, SHA256 c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510. Số liệu sau lọc hợp đồng v1, tính từ data/dashboard_snapshot.json và data/build_report.json. Mỗi cột cộng tất cả chuyến có giờ pickup tương ứng trong toàn bộ 31 ngày. Đây không phải số xe đang chạy hoặc số chuyến đồng thời. Chưa kết hợp biến thời tiết, sự kiện hoặc nhu cầu không được đáp ứng; không suy ra nguyên nhân từ chart. Có thể dùng kết quả để đặt giả thuyết về nhu cầu cuối ngày rồi kiểm định bằng dữ liệu nhiều tháng.

## 12. Top khu vực đón · ca 01/2024


Top 5 taxi zones trong tháng 01/2024 sau lọc

Midtown Center và Upper East Side South chỉ chênh 74 chuyến.

**Ghi chú:** Nguồn dữ liệu: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page ; file yellow_tripdata_2024-01.parquet, SHA256 c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510. Số liệu sau lọc hợp đồng v1, tính từ data/dashboard_snapshot.json và data/build_report.json. Midtown Center 140.241, Upper East Side South 140.167, JFK Airport 138.473, Upper East Side North 134.036, Midtown East 104.387. Chart dùng taxi zone theo nơi đón, không phải vùng điểm đến. Hai vị trí đầu gần nhau, tránh mô tả một vị trí dẫn đầu vượt trội. Dữ liệu dùng bảng lookup chính thức.

## 13. Dashboard nhiều năm và kịch bản demo

**Thao tác trên dashboard**

Chọn toàn kỳ: 117.619.446 chuyến.

Chọn 2024, 2025, 2026; xem xu hướng tháng.

Lọc khu vực/thanh toán, phân trang, tải CSV.

**Dữ liệu đối chiếu**

2024: 39.828.791 chuyến.

2025: 45.881.678 chuyến.

2026 đến tháng 09: 31.908.977 chuyến.


Demo tại http://127.0.0.1:8000 · ảnh chụp giao diện đi kèm mã nguồn.

**Ghi chú:** Demo theo docs/DEMO.md; chọn toàn kỳ, từng năm, lọc và mở HDFS/YARN audit.

## 14. Kiểm chứng Spark/YARN trên 33 tháng

**Đã thực thi**

13 kiểm thử tự động thành công.

33 file có SHA256 và số dòng nguồn.

Mỗi tháng: raw = quality; clean = metrics.

**Bằng chứng cụm**

YARN FINISHED/SUCCEEDED · app _0002.

HDFS có 33 thư mục silver.

Audit passed: 117.619.446 chuyến sạch.


**Ghi chú:** data/cluster-run-multi-20261128-022826.log; data/cluster_audit_multi.json. application_1795806830644_0002 SUCCEEDED.

## 15. Giới hạn và hướng phát triển

**Giới hạn hiện tại**

Một DataNode, replication = 1.

2026 mới có 9 tháng.

Tổng tiền ghi nhận không phải lợi nhuận.

**Các bước tiếp theo**

Cập nhật tháng mới và kiểm tra schema.

Ingest tăng dần, quarantine đầy đủ.

Đo hiệu năng, chịu lỗi trên nhiều node.


**Ghi chú:** Spark/DuckDB hiện chạy CPU. Docker nhận NVIDIA RTX 4050 nhưng chưa có RAPIDS Accelerator. Xem docs/GPU.md.

## 16. Tài liệu và bàn giao

- **Mã nguồn / demo**: README · mã nguồn · Docker · ZIP dữ liệu theo năm
- **Hướng dẫn bảo vệ**: REPORT · DEMO · VALIDATION · GPU
- **Nguồn dữ liệu**: NYC TLC Trip Record Data và Yellow Taxi Dictionary
- **Nguồn kỹ thuật**: Apache Spark on YARN · HDFS Architecture · DuckDB Python

API/dashboard: 127.0.0.1:8000 · audit: data/cluster_audit_multi.json

**Ghi chú:** Bàn giao source ZIP, ba ZIP dữ liệu theo năm, manifest SHA256 và kết quả audit.

