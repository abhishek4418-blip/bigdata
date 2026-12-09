# Kịch bản demo và bảo vệ (10–12 phút)

## Kịch bản chính: dữ liệu 33 tháng

1. Chạy `./scripts/start_demo.ps1`, mở `http://127.0.0.1:8000` và `/docs`. Kiểm tra `/api/health` có `engine=spark-yarn-multi`.
2. Chọn **Toàn kỳ 2024–09/2026** hoặc đặt ngày 01/01/2024–30/09/2026. KPI kỳ vọng: **117.619.446 chuyến**, **3.391.587.309,53 USD**. Biểu đồ xu hướng đổi sang tháng, bảng so sánh năm hiện 2024, 2025 và 2026 (9 tháng).
3. Chọn **2024**, KPI **39.828.791 chuyến**; chọn **2025**, **45.881.678**; chọn **2026**, **31.908.977**. Giải thích 2026 chỉ đến tháng 09. Nếu đối chiếu công bằng, đặt cùng kỳ 01–09 cho từng năm: 29.086.250; 33.800.766; 31.908.977 chuyến.
4. Mở NameNode `http://127.0.0.1:9870`, chỉ `/taxi/raw` và `/taxi/silver-multi`; mở YARN `http://127.0.0.1:8088`, tìm `application_1795806830644_0002` trạng thái `SUCCEEDED`.
5. Mở `data/cluster_audit_multi.json`: `status=passed`, 33 tháng, số dòng raw/clean và gross. Nêu quy tắc phân loại đầu tiên, schema 2025/2026 khác 2024, mart phục vụ từ đầu ra Spark.
6. Thử lọc Borough hoặc payment, phân trang `/api/trips`, xuất CSV. Sau đó chọn riêng 01/2024 để nêu ca kiểm chứng: **2.871.850 chuyến**, **78.477.579,47 USD**.
7. Nếu được hỏi GPU: NVIDIA RTX 4050 hiện diện trong Docker, nhưng Spark SQL và DuckDB chạy CPU. `./scripts/check_gpu.ps1` chỉ chứng minh GPU passthrough; muốn tăng tốc ETL cần cấu hình RAPIDS Accelerator tương thích và đo lại.

Đoạn hướng dẫn phía dưới ghi chi tiết ca 01/2024 để dùng khi cần đi sâu quy tắc và kết quả. Khi trình bày phạm vi chính, dùng số 33 tháng ở trên; không gọi tổng 2026 chín tháng là kết quả cả năm.

## Chuẩn bị trước buổi trình bày

1. Sạc laptop, kiểm tra mạng nếu cần mở nguồn dữ liệu hoặc cài thư viện lần đầu.
2. Chạy `./scripts/start_demo.ps1`; mở dashboard và `/docs`.
3. Đảm bảo chọn toàn tháng, tất cả khu vực và tất cả thanh toán.
4. Kiểm tra tổng chuyến **2.871.850** và tổng tiền **78.477.579,47 USD** trước khi làm tròn.
5. Chuẩn bị slide đã xuất PowerPoint từ Spaces; xem ghi chú diễn giả.
6. Mở sẵn `data/cluster_audit.json`, `data/cluster-run-20261128-021441.log`, `pipeline/spark_etl.py`, `docs/VALIDATION.md`.
7. Kiểm tra Docker Desktop đang chạy; mở HDFS UI 9870 và YARN UI 8088. Application ID có thể đổi nếu chạy lại.

## Phút 0–2: Đặt vấn đề và dữ liệu

“Đề tài xây dựng hệ thống phân tích chuyến xe taxi theo hệ sinh thái Hadoop. Nhóm dùng Yellow Taxi tháng 01/2024 do NYC TLC công bố, gần 2,96 triệu dòng. Mục tiêu là phân tích nhu cầu theo thời gian, khu vực và tổng tiền ghi nhận qua một pipeline có thể tái tạo.”

Nêu file Parquet 49,96 MB, bảng tra zone, các trường thời gian, LocationID, số dặm, thanh toán. Giải thích đây là phân tích một tháng, không theo dõi xe thời gian thực.

## Phút 2–4: Kiến trúc và chất lượng

Đi theo luồng: HDFS giữ nguồn; YARN cấp tài nguyên; Spark làm sạch/tổng hợp; HDFS giữ Parquet sạch; DuckDB phục vụ API; dashboard gọi API.

“API không submit Spark theo mỗi request. Spark xử lý theo lô trên YARN; DuckDB phục vụ truy vấn tương tác. Chế độ chạy nhanh và Spark local dùng để đối chiếu quy tắc trên laptop.”

Giải thích một dòng nhận lý do lỗi đầu tiên. Minh họa 59.640 dòng bị loại vì quãng đường, 32.230 vì tổng tiền. Có 18 pickup ngoài kỳ và 886 thời lượng không hợp lệ. Các ngưỡng là lựa chọn của đồ án, có thể thay đổi khi nghiệp vụ đổi.

## Phút 4–7: Dashboard

1. Hiển thị toàn tháng: **2.871.850 chuyến**, **78,48 triệu USD**, trung bình **27,33 USD** và **15,74 phút**.
2. Trỏ biểu đồ giờ: đỉnh **18:00–19:00**, **206.502 chuyến** tổng cộng cả tháng.
3. Trỏ top zones: **Midtown Center 140.241**, Upper East Side South 140.167, JFK 138.473. Không nói hai vị trí đầu chênh lệch lớn.
4. Chọn **Queens** và **Thẻ tín dụng**, bấm **Áp dụng bộ lọc**. Kết quả: **198.774 chuyến**, xấp xỉ **15,39 triệu USD**, trung bình **77,45 USD/chuyến**; đỉnh 16:00–17:00. Đây là quan sát trong dữ liệu, không kết luận nguyên nhân.
5. Cuộn bảng, bấm **Trang sau** để chứng minh phân trang.
6. Bấm **Tải báo cáo CSV**; file tổng hợp theo ngày vẫn giữ bộ lọc Queens/thẻ.
7. Bấm **Đặt lại** để trở về toàn tháng.
8. Nếu còn thời gian, lọc riêng ngày **01/01/2024**: **75.638 chuyến** hợp lệ. Sau đó đặt lại.

## Phút 7–9: API và Spark

Mở `/docs`, thực thi `GET /api/dashboard` với `borough=Queens&payment=1`. Chỉ ra response có summary, daily, hourly, zones, payments, heatmap. Thử `start=2024-01-31&end=2024-01-01`, API trả 422.

Mở `data/cluster_audit.json`, nêu `status=passed`, raw 2.964.624, clean 2.871.850 và application ID. Mở `/api/metadata`, chỉ `engine=spark-yarn`. `data/spark_verification.json` là kết quả đối chiếu Spark local độc lập, không phải bằng chứng YARN.

Mở NameNode 9870, chỉ ra `/taxi/raw`, `/taxi/silver`; mở YARN 8088, xem application trạng thái FINISHED/SUCCEEDED và log. Có thể chạy `docker compose exec client hdfs dfs -ls /taxi/silver/2024-01` nếu UI chậm.

## Phút 9–12: Kiểm thử và giới hạn

Nêu 12 kiểm thử đã chạy và đối chiếu độc lập Spark/DuckDB. Chốt giới hạn: một tháng dữ liệu; một DataNode; chưa đo mở rộng nhiều máy; tip tiền mặt thiếu; tổng tiền là gross, không phải lợi nhuận. Hướng mở rộng là thêm tháng, ingest tăng dần, quarantine, giám sát job và kiểm thử trên cụm nhiều node.

## Câu hỏi thường gặp

**Vì sao dùng Hadoop khi file chỉ khoảng 50 MB?**

Quy mô hiện tại không đòi hỏi Hadoop. Hadoop được dùng để minh họa kiến trúc lưu trữ/xử lý phân tán và quy trình có thể mở rộng nhiều tháng. Không khẳng định Hadoop nhanh hơn trên file nhỏ nếu chưa benchmark cùng workload.

**HDFS, YARN và Spark khác nhau thế nào?**

HDFS giữ file/block, YARN quản lý tài nguyên và container, Spark là engine thực thi xử lý dữ liệu. Spark chạy trên YARN và đọc/ghi HDFS.

**DuckDB có thay Spark không?**

Trong luồng Hadoop, Spark làm ETL theo lô, DuckDB phục vụ truy vấn đã vật hóa. Bản chạy nhanh dùng DuckDB cả ETL và serving để demo trên laptop; engine được hiển thị rõ.

**Có chạy Hadoop trên máy hiện tại chưa?**

Có. Ngày 28/11/2026, Spark 3.5.3 xử lý toàn bộ dữ liệu trên YARN/HDFS trong Docker Desktop; application `application_1795806830644_0001` báo `SUCCEEDED`, audit báo `passed`. Cụm một DataNode là môi trường học tập, chưa kiểm thử chịu lỗi hay mở rộng nhiều node.

**Vì sao không dropDuplicates?**

Nguồn không có khóa chuyến duy nhất; các dòng trông giống nhau có thể là chuyến khác. Xóa tự động có thể làm mất dữ liệu thật. Chính sách hiện tại giữ dòng và ghi rõ hạn chế.

**Giá trị âm có thật sự là lỗi không?**

Có thể là điều chỉnh/hoàn tiền. Đồ án phân tích chuyến có tổng tiền dương nên loại khỏi tập phục vụ. Gọi là không đạt quy tắc phạm vi thay vì khẳng định mọi dòng âm là sai nguồn.

**Trung bình được tính thế nào?**

Tổng tiền chia tổng số chuyến sau bộ lọc; tương tự với tổng số dặm và phút. Không lấy trung bình các trung bình theo giờ vì số chuyến từng giờ khác nhau.

**Vì sao không hiển thị bản đồ vị trí xe?**

Dữ liệu 2024 cung cấp LocationID theo taxi zone, không phải tọa độ GPS từng chuyến. Project hiện hiển thị tên zone và số chuyến; muốn bản đồ choropleth cần thêm geometry zone chính thức.

**Vì sao tip không đại diện toàn bộ tiền tip?**

Tip tiền mặt không được ghi đầy đủ theo dictionary. Không dùng trường đó để đánh giá chính xác chênh lệch hành vi giữa khách tiền mặt và thẻ.

## Sự cố thường gặp

- HDFS Preview báo không truy cập được `datanode:9864`: dùng bản Compose mới có `hdfs-web`, chạy `docker compose --profile web up -d`, rồi mở lại `http://127.0.0.1:9870/explorer.html#/taxi/raw`. Proxy giữ yêu cầu trong localhost. Parquet là file nhị phân; xem bảng bản ghi qua dashboard hoặc DuckDB.

- Cổng 8000 bận: dừng API cũ hoặc dùng `./scripts/start_demo.ps1 -Port 8001`.
- Mart bị khóa trên Windows: dừng server trước `--Rebuild`.
- Python chưa cài trên máy khác: cài Python 3.10+ rồi tạo `.venv`.
- PowerShell chặn script: mở `start-demo.cmd` để chạy script của project trong process riêng.
- Chưa có Java: `./scripts/install_java.ps1`, chỉ dùng cho Spark local.
- Spark báo thiếu winutils: chế độ verify-only không ghi Hadoop local nên vẫn có thể chạy; không tự tải DLL từ repo lạ.
- Docker chưa hoạt động: mở Docker Desktop/Linux containers; cấp đủ RAM; xem `docker compose logs`.
- Lần build Docker đầu có thể chậm do tải Hadoop/Spark; chuẩn bị trước buổi bảo vệ.
