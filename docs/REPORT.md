# Báo cáo đồ án: Xây dựng hệ thống phân tích chuyến xe taxi dựa trên hệ sinh thái Hadoop

## Cập nhật phạm vi: 33 tháng 01/2024–09/2026

Phạm vi chính hiện gồm 33 file NYC TLC Yellow Taxi đã công bố đến thời điểm thu thập 28/11/2026: toàn bộ 2024 và 2025, cùng tháng 01–09/2026. Tổng **123.471.721 dòng nguồn** trong **2.101.801.510 byte Parquet**. Tháng 01/2024 trong các phần chi tiết dưới đây là ca kiểm chứng nền, không còn là toàn bộ phạm vi đồ án. File 2024 có 19 cột; 2025 thêm `cbd_congestion_fee`; từ 06/2026 có thêm `request_source`. `pipeline/download_multi.py` giữ URL, SHA256, kích thước, số dòng từng tháng trong `data/raw/manifest-multi.json`.

Luồng chính: 33 file → HDFS `/taxi/raw` → một Spark application trên YARN chạy ETL theo từng kỳ → HDFS `/taxi/silver-multi/YYYY-MM/{clean,quality,metrics}` → lấy Parquet sạch về → `pipeline/build_mart_multi.py` tạo DuckDB mart → FastAPI và dashboard. `trips` là view chi tiết, `hourly` và `monthly` là các bảng tổng hợp. Bộ lọc dashboard mở từ 01/01/2024 đến 30/09/2026; xu hướng dùng tháng khi chọn khoảng dài và có so sánh năm. Năm 2026 mới có 9 tháng nên cần so cùng kỳ 01–09 nếu đối chiếu với 2024/2025.

Hợp đồng chất lượng v1 áp dụng riêng cho ranh giới mỗi tháng, cùng thứ tự: ngoài kỳ → thời lượng → quãng đường → tổng tiền → zone → accepted. Không tự gộp schema khác nhau mà chọn các cột chung. Kết quả Spark/YARN và audit:

| Trạng thái 33 tháng | Dòng |
|---|---:|
| accepted | 117.619.446 |
| outside_period | 802 |
| invalid_duration | 980.561 |
| invalid_distance | 3.243.728 |
| invalid_total | 1.627.184 |
| **Tổng** | **123.471.721** |

Tổng loại **5.852.275 dòng (4,7398%)**. Audit đối chiếu từng tháng raw = tổng quality, accepted = số dòng Parquet sạch = metrics; đồng thời đối chiếu tổng chuyến và tiền trong mart. YARN application `application_1795806830644_0002` kết thúc `FINISHED/SUCCEEDED`; `data/cluster_audit_multi.json` báo `passed`; API trả `engine=spark-yarn-multi`. Đây là kết quả cụm một DataNode trong Docker Desktop, không phải phép đo tốc độ mở rộng nhiều node.

| Kỳ | Chuyến hợp lệ | Tổng tiền ghi nhận USD | Độ dài |
|---|---:|---:|---|
| 2024 | 39.828.791 | 1.137.498.893,45 | 12 tháng |
| 2025 | 45.881.678 | 1.281.721.522,33 | 12 tháng |
| 2026 | 31.908.977 | 972.366.893,75 | 9 tháng |
| **Tổng** | **117.619.446** | **3.391.587.309,53** | **33 tháng** |

Theo cùng kỳ 01–09, số chuyến hợp lệ lần lượt là **29.086.250 (2024)**, **33.800.766 (2025)** và **31.908.977 (2026)**. Tháng cao nhất trong tập là 05/2025 với 4.285.036 chuyến. Đây là số quan sát sau quy tắc lọc, chưa điều chỉnh theo số ngày, ngày nghỉ hoặc các yếu tố bên ngoài; không suy luận nguyên nhân biến động từ bảng này. Tổng tiền là tiền ghi nhận, không phải lợi nhuận.

Spark SQL và DuckDB chạy CPU. Card NVIDIA RTX 4050 đã được Docker nhận qua GPU passthrough, nhưng project chưa cài RAPIDS Accelerator nên không tuyên bố ETL dùng GPU. Xem `docs/GPU.md` và `scripts/check_gpu.ps1`.

Các mục tiếp theo trình bày chi tiết logic và kết quả tháng 01/2024 làm mốc đối chiếu. Những câu mô tả giới hạn một tháng trong phần cũ chỉ áp dụng cho mốc này; kiến trúc chính và phạm vi đã được cập nhật ở mục trên.

## 1. Bài toán

Dữ liệu chuyến xe cho phép quan sát nhu cầu theo thời gian và khu vực, đặc điểm quãng đường và tổng tiền ghi nhận. Mục tiêu của đồ án là xây dựng một quy trình có thể tái tạo, từ dữ liệu công khai đến dashboard có bộ lọc, đồng thời thể hiện vai trò lưu trữ của HDFS và xử lý phân tán của Spark trên YARN.

Ca chi tiết trong các mục 1–9 dưới đây là Yellow Taxi tháng 01/2024; phạm vi chính 33 tháng nằm ở phần cập nhật trên. Hệ thống phân tích theo lô, không phải hệ thống GPS hoặc điều phối thời gian thực. Bản demo có luồng chạy nhanh tháng 01 trên laptop và luồng cụm Hadoop nhiều năm bằng Docker. Cụm chưa được benchmark trên nhiều máy.

## 2. Dữ liệu và nguồn gốc

File `yellow_tripdata_2024-01.parquet` được tải từ liên kết do NYC Taxi & Limousine Commission công bố. File có **2.964.624 dòng, 19 cột**, dung lượng **49.961.641 byte**. Bảng `taxi_zone_lookup.csv` dùng để ánh xạ LocationID sang Borough và Zone.

SHA256 file taxi: `c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510`.

Manifest lưu đường dẫn nguồn, số byte và SHA256. Script tải dùng file `.partial` rồi đổi tên sau khi thành công. Parquet được đọc trực tiếp, không chuyển toàn bộ sang CSV. Định dạng dạng cột cho phép engine chọn cột và hỗ trợ predicate pushdown tùy kế hoạch truy vấn và metadata file.

Các trường trọng tâm:

| Nhóm | Trường gốc | Ý nghĩa |
|---|---|---|
| Thời gian | tpep_pickup_datetime, tpep_dropoff_datetime | Thời điểm đón/trả khách |
| Không gian | PULocationID, DOLocationID | Mã khu vực đón/trả, không phải GPS |
| Hành trình | trip_distance, passenger_count | Số dặm, số hành khách được khai báo |
| Thanh toán | payment_type | Mã phương thức thanh toán |
| Tiền | fare_amount, tip_amount, total_amount | Tiền cước, tip được ghi nhận, tổng tiền |

Thời điểm trong nguồn là thời gian địa phương dạng wall clock, không có múi giờ. Spark session đặt UTC nhằm giữ nguyên giờ ghi trong dữ liệu khi xử lý timestamp, không diễn giải rằng sự kiện xảy ra theo UTC. Tháng 01 không có chuyển đổi DST nhưng cần xem xét riêng khi mở rộng nhiều tháng.

## 3. Kiến trúc

Luồng đầy đủ: NYC TLC → HDFS bronze → Spark trên YARN → HDFS silver Parquet → DuckDB mart → FastAPI → dashboard.

HDFS lưu file gốc và kết quả đã xử lý. NameNode quản lý namespace, DataNode giữ block. YARN ResourceManager cấp tài nguyên, NodeManager khởi chạy container; Spark sử dụng các container đó để chạy driver/executor. Spark không thay thế HDFS hoặc YARN.

Spark được submit bằng `--master yarn --deploy-mode cluster`; driver nằm trong ApplicationMaster của YARN. Script ETL sử dụng Spark SQL DataFrame, không dùng Python UDF. Bảng zone nhỏ được broadcast join. Kết quả sạch được phân vùng theo ngày để phục vụ mở rộng và kiểm tra đầu ra.

DuckDB là lớp phục vụ phân tích cục bộ: API không đọc HDFS trực tiếp và không submit Spark khi nhận HTTP request. Sau batch, script lấy Parquet từ HDFS về vùng staging rồi dựng mart. Cách tách này giúp dashboard tương tác nhanh và vẫn giữ quy trình ETL trên Spark.

Bản chạy nhanh trên Windows áp dụng cùng quy tắc trực tiếp trong DuckDB. Đối chiếu độc lập bằng Spark local trên toàn bộ nguồn xác nhận số lượng và KPI. Luồng chạy nhanh có nhãn engine riêng để người xem biết dữ liệu được tạo bằng cách nào.

## 4. Hợp đồng chất lượng dữ liệu v1

Mỗi dòng nhận một trạng thái. Khi vi phạm nhiều điều kiện, chỉ lấy lý do đầu tiên theo thứ tự sau:

| Thứ tự | Trạng thái loại | Quy tắc |
|---:|---|---|
| 1 | outside_period | Pickup thiếu hoặc không thuộc [01/01/2024, 01/02/2024) |
| 2 | invalid_duration | Dropoff thiếu; thời lượng ≤ 0 hoặc > 86.400 giây |
| 3 | invalid_distance | Khoảng cách thiếu/không hữu hạn; ≤ 0 hoặc > 200 dặm |
| 4 | invalid_total | Tổng tiền thiếu/không hữu hạn; ≤ 0 hoặc > 2.000 USD |
| 5 | invalid_zone | Một trong hai ID khu vực thiếu hoặc ngoài 1–265 |
| 6 | accepted | Không vi phạm các điều kiện trên |

Ngưỡng 200 dặm, 24 giờ và 2.000 USD là lựa chọn của đồ án để khoanh vùng hành trình hợp lý, không phải chuẩn chính thức của TLC. Dòng loại không đồng nghĩa chắc chắn là dữ liệu sai; ví dụ khoản âm có thể là điều chỉnh/hoàn tiền nhưng không phù hợp phạm vi phân tích chuyến có tổng tiền dương.

Không xóa dòng trùng vì nguồn không có ID chuyến duy nhất để xác định chắc chắn hai dòng là cùng một sự kiện. Không loại toàn bộ dòng có passenger_count thiếu vì trường này không cần cho KPI chính. Zone 264/265 vẫn được giữ và hiển thị Unknown/N/A theo bảng tra. Không tự điền giờ, khoảng cách hoặc tiền cho các trường trọng tâm.

Kết quả phân loại thực tế:

| Trạng thái | Số dòng |
|---|---:|
| accepted | 2.871.850 |
| outside_period | 18 |
| invalid_duration | 886 |
| invalid_distance | 59.640 |
| invalid_total | 32.230 |
| invalid_zone | 0 |
| **Tổng** | **2.964.624** |

Tổng loại 92.774 dòng, tương ứng khoảng 3,1294%; chấp nhận khoảng 96,8706%. Các nhóm loại không chồng lấn.

## 5. Mô hình dữ liệu phục vụ

`trips` lưu một dòng cho mỗi bản ghi được chấp nhận, với thời gian, ID khu vực, tên khu vực, phương thức, số dặm, số phút và số tiền. Bảng không công bố ID giả như ID nghiệp vụ của TLC.

`hourly` có grain: **trip_date × pickup_hour × weekday × borough × pu_id × pickup_zone × payment_type**. Các measure gồm `trips`, `total_amount`, `distance_mi`, `duration_min`, `tip_amount`, đều là số đếm hoặc tổng có tính cộng gộp. Tổng hợp ngày/giờ/zone/payment dùng lại bảng này. `zones`, `quality`, `metadata` lưu bảng tra và nguồn gốc pipeline.

Trung bình được tính bằng tổng tử số chia tổng số chuyến, không lấy trung bình của các trung bình theo nhóm. Công thức:

```sql
SELECT sum(total_amount) / nullif(sum(trips), 0) AS avg_total_usd
FROM hourly
WHERE trip_date BETWEEN ? AND ?;
```

Khi không có chuyến, số chuyến và tổng tiền trả 0; các giá trị trung bình là null và giao diện hiển thị dấu gạch. Với mart nhiều năm, bộ lọc kiểm tra ngày trong phạm vi 01/2024–09/2026, danh sách quận và payment 0–6. Giá trị lọc truyền qua parameter binding, không nối trực tiếp vào SQL.

## 6. API và giao diện

| Endpoint | Mục đích |
|---|---|
| GET /api/health | Kiểm tra mart có sẵn và engine |
| GET /api/metadata | Dòng nguồn, chất lượng, manifest, thời điểm dựng |
| GET /api/dashboard | KPI và tổng hợp ngày, giờ, zone, payment, heatmap |
| GET /api/trips | Phân trang tối đa 100 dòng mỗi request |
| GET /api/export | CSV tổng hợp theo ngày, áp dụng cùng bộ lọc |

Frontend không cần npm hoặc dịch vụ bản đồ. Cùng nguồn với API nên không cần mở CORS. Các biểu đồ được dựng từ response API; không hardcode số liệu vào dashboard. Text từ dữ liệu được escape trước khi đưa vào HTML. Luồng request dùng số phiên để bỏ kết quả cũ khi bộ lọc mới đã được áp dụng.

Dashboard có KPI, biểu đồ đường theo ngày, cột theo giờ, top zone, heatmap và chi tiết chuyến. Heatmap là tổng trong kỳ, không chuẩn hóa theo số lần xuất hiện của từng thứ; cần lưu ý điều này khi so sánh thứ Hai với Chủ nhật. CSV là bảng tổng hợp ngày, không phải trích xuất toàn bộ 2,87 triệu chuyến.

## 7. Kết quả phân tích

Từ 2.871.850 chuyến được chấp nhận, tổng tiền ghi nhận là **78.477.579,47 USD**. Trung bình một chuyến **27,3265 USD**, **3,2937 dặm**, **15,7427 phút**.

Tổng nhu cầu theo giờ cao nhất ở **18:00–19:00**, với **206.502 chuyến** trong tháng. Đây là tổng cộng của các ngày, không phải số chuyến của một giờ cụ thể. Khu vực đón nhiều nhất là **Midtown Center, 140.241 chuyến**, tiếp theo **Upper East Side South, 140.167 chuyến** và **JFK Airport, 138.473 chuyến**. Khoảng cách giữa hai vị trí đầu nhỏ, không nên mô tả là vượt trội.

Thanh toán thẻ tín dụng chiếm khoảng **80,03%** số chuyến sau lọc. Không sử dụng tip để so sánh hành vi tiền mặt với thẻ vì tip tiền mặt không được ghi nhận đầy đủ trong nguồn. Tổng tiền không phải doanh thu ròng hay lợi nhuận của tài xế.

Không suy luận rằng thời tiết, sự kiện hoặc chính sách là nguyên nhân của thay đổi số chuyến vì đồ án chưa tích hợp các biến đó. Cũng không dùng một tháng để kết luận tính mùa vụ của cả năm.

## 8. Kiểm thử và tái lập

13 kiểm thử tự động chạy thành công trên fixture độc lập: tổng hợp và trung bình có trọng số; bộ lọc kết hợp; tập rỗng; input sai; chuỗi SQL injection; phân trang; CSV; phân chia lý do lỗi; health; mart thiếu; nhập Parquet phân vùng từ Spark, phát hiện đầu ra thiếu dòng và phạm vi nhiều năm. Fixture có dữ liệu có chủ đích để biết kết quả đúng trước khi thực thi.

Spark 3.5.3 trên Java 17 thực thi `local[2]` với toàn bộ dữ liệu, đối chiếu kết quả quality, count, gross, mean distance, mean duration với DuckDB. Sai số cho phép với tổng/mean floating point được đặt nhỏ; phép cộng double có thể khác vài phần triệu USD vì thứ tự cộng, không có nghĩa mất chuyến.

Đã chạy kiểm tra trực quan trên Chrome, thử lọc kết hợp Queens/thẻ và chuyển trang. Ngày 28/11/2026, Docker Desktop đã dựng cụm Hadoop 3.3.6/Spark 3.5.3 gồm một NameNode, DataNode, ResourceManager, NodeManager và client. Spark job `application_1795806830644_0001` chạy YARN cluster mode và kết thúc `FINISHED/SUCCEEDED`. HDFS giữ raw, clean Parquet phân vùng và quality Parquet; audit sau khi lấy dữ liệu về báo `passed` với 2.964.624 dòng nguồn, 2.871.850 dòng sạch và 78.477.579,47 USD. API `/api/metadata` trả `engine=spark-yarn`; dashboard trả KPI tương ứng. Xem `data/cluster-run-20261128-021441.log` và `data/cluster_audit.json`.

Báo cáo Spark local trước đó có `write_verified=false` vì chỉ kiểm tra phần tính toán trên Windows; kết quả HDFS/YARN là lần chạy riêng nêu trên. Không dùng thời gian Spark local và thời gian build mart DuckDB làm benchmark trực tiếp vì khối lượng công việc, startup, cache và đường ghi khác nhau.

## 9. Hạn chế và phát triển

Cụm Docker hiện là mô hình một DataNode, replication=1. Muốn thể hiện khả năng chịu lỗi cần nhiều DataNode, replication phù hợp, thử nghiệm node failure và đo khôi phục. Muốn phục vụ nhiều người dùng nên nghiên cứu lớp serving chia sẻ và phân quyền thay vì mở file DuckDB cục bộ cho nhiều writer.

Các hướng phát triển phù hợp: cập nhật catalog khi TLC công bố thêm tháng; xử lý tăng dần và lưu run ID; giữ quarantine đầy đủ thay vì chỉ đếm; kiểm thử chất lượng bằng bộ quy tắc có phiên bản; giám sát thời gian job và lỗi; phân tích cặp đón/trả; tích hợp thời tiết nếu muốn kiểm định giả thuyết. Mỗi tháng mới cần kiểm tra schema và hợp đồng kỳ trước khi nhập.

## 10. Tài liệu tham khảo

- NYC TLC Trip Record Data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Yellow Taxi Dictionary: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf
- Apache Spark 3.5.3 on YARN: https://spark.apache.org/docs/3.5.3/running-on-yarn.html
- Hadoop HDFS Architecture: https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
- DuckDB Python: https://duckdb.org/docs/stable/clients/python/overview

Nguồn dictionary hiện tại có thể chứa các trường được thêm sau 2024. Mart nhiều năm chọn các trường chung; trường mới vẫn giữ trong file raw để mở rộng sau này.
