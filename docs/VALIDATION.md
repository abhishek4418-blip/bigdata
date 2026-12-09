# Bằng chứng và phạm vi kiểm chứng

## Kết quả chính: 33 tháng (28/11/2026)

| Hạng mục | Kết quả | Bằng chứng |
|---|---|---|
| NYC TLC raw | 33 file 01/2024–09/2026; 123.471.721 dòng; 2.101.801.510 byte | `data/raw/manifest-multi.json`, SHA256 từng file |
| Spark/YARN | `application_1795806830644_0002`, `FINISHED/SUCCEEDED` | `data/cluster-run-multi-20261128-022826.log` |
| HDFS silver | 33 thư mục tháng, mỗi tháng có clean/quality/metrics | `/taxi/silver-multi` |
| DuckDB mart | 117.619.446 chuyến hợp lệ; 3.391.587.309,53 USD | `data/build_report_multi.json`, `data/taxi_multi.duckdb` |
| Audit từng tháng | `passed`; raw = tổng quality; accepted = clean = metrics; tổng hợp mart khớp | `data/cluster_audit_multi.json` |
| API Docker | `/api/health`: `engine=spark-yarn-multi` | API tại 127.0.0.1:8000 |
| Kiểm thử | 13 passed | `python -m pytest -q` |

Quality 33 tháng: 802 ngoài kỳ, 980.561 thời lượng, 3.243.728 quãng đường, 1.627.184 tổng tiền, 117.619.446 accepted. 2024 và 2025 đủ 12 tháng; 2026 chỉ đến tháng 09. Bảng dưới là kiểm chứng riêng của tháng 01/2024 đã chạy trước đó và vẫn dùng làm mốc đối chiếu.

Ngày ghi nhận theo múi giờ người dùng: **28/11/2026 (Asia/Bangkok)**. Đây là ngày dựng lại project, không phải ngày dữ liệu taxi phát sinh. Phần dưới mô tả ca tháng 01/2024.

## Đã thực thi

| Hạng mục | Kết quả | Bằng chứng |
|---|---|---|
| Tải dữ liệu NYC TLC | Thành công, Parquet gốc 49.961.641 byte | data/raw/manifest.json, SHA256 |
| Xây DuckDB mart | 2.964.624 dòng nguồn, 2.871.850 accepted | data/build_report.json |
| Spark SQL đọc/lọc/join/tổng hợp | Thành công trên toàn bộ nguồn, Spark 3.5.3 local[2], Java 17 | data/spark_verification.json, data/spark-run.log |
| Spark / DuckDB parity | Quality counts, count, gross, average distance/duration khớp trong tolerance | pipeline/verify_results.py, cuối spark-run.log |
| Docker HDFS/YARN | Hadoop 3.3.6 + Spark 3.5.3; 5 container; Spark cluster mode `SUCCEEDED` | data/cluster-run-20261128-021441.log, application_1795806830644_0001 |
| HDFS raw/silver | 2 file raw; clean Parquet 64.558.764 byte trong 32 file; quality 847 byte | `hdfs dfs -ls /taxi/raw`, `hdfs dfs -count /taxi/silver/2024-01/{clean,quality}` |
| Audit end-to-end | `passed`: checksum, 2.964.624 raw, 2.871.850 clean, quality counts, gross 78.477.579,47 USD | data/cluster_audit.json; mart `engine=spark-yarn` |
| Test tự động | 13 passed: logic API, phạm vi nhiều năm và handoff Parquet từ Spark | tests/test_analytics.py, tests/test_multiyear_api.py, tests/test_spark_handoff.py; lệnh python -m pytest -q |
| HTTP/API | Server khởi động và trả dashboard dữ liệu thực | backend/main.py; dashboard Chrome |
| API sau YARN | `/api/health` trả `engine=spark-yarn`; `/api/metadata` trả 2.964.624 raw, 2.871.850 accepted; toàn tháng 2.871.850 chuyến | API Docker tại 127.0.0.1:8000 |
| Bộ lọc giao diện | Queens + payment=1: 198.774 chuyến | Kiểm tra Chrome với control thật |
| Phân trang | Chuyển từ trang 1 sang 2, record thay đổi | Kiểm tra Chrome |
| Đặt lại bộ lọc | Trở về toàn tháng, 2.871.850 chuyến, trang 1 | Kiểm tra Chrome sau sửa lỗi tên control reset |
| Bố cục responsive | Quan sát desktop và viewport 390 × 844 | Kiểm tra Chrome |

Kết quả double Spark gross: 78.477.579,47000337 USD; API từ rollup DuckDB: 78.477.579,4699998 USD. Chênh lệch khoảng 0,0000036 USD do thứ tự cộng floating point, cùng làm tròn thành 78.477.579,47 USD. Không tuyên bố bit-identical với dữ liệu double.

## Bằng chứng chạy cụm

Docker Desktop 4.100.1, Engine 29.9.3, Compose v5.7.1 trên Windows/WSL 2. Image được build với Hadoop 3.3.6 và Spark 3.5.3. Script `scripts/run_hadoop.ps1` nạp Parquet gốc lên HDFS, submit Spark với `--master yarn --deploy-mode cluster`, chờ `Final-State: SUCCEEDED`, tải Parquet sạch về và dựng DuckDB mart. Application ID: `application_1795806830644_0001`.

`data/cluster_audit.json` có `status=passed`, xác nhận SHA256 nguồn và số liệu đầu ra. `data/build_report.json` có `engine=spark-yarn`. Dòng `write_verified=false` trong `data/spark_verification.json` chỉ mô tả lần kiểm tra Spark local trên Windows trước đó; bằng chứng ghi HDFS/YARN của lần chạy cụm nằm ở log và audit riêng.

## Giới hạn chưa kiểm chứng

Sửa truy cập WebHDFS từ Windows ngày 28/11/2026: thêm `hdfs-web` proxy tại cổng 9870, kiểm tra HTTP 307 và JSON `Location` (`noredirect=true`) đều dẫn về localhost; `OPEN&length=4` trả `200` và magic bytes `PAR1` của file 01/2024. Explorer trả 200; API health vẫn trả `spark-yarn-multi`. Thao tác này kiểm chứng truy cập bytes, không có nghĩa Preview văn bản giải mã được Parquet thành bảng.

- Chưa kiểm thử chịu lỗi, mở rộng nhiều node, tải nhiều người dùng hoặc bảo mật production.
- Chưa benchmark hai engine trên cùng workload, cache và cấu hình.
- Cụm có một DataNode và replication=1; không chứng minh high availability.

## Cách tái kiểm tra

```powershell
./.venv/Scripts/python.exe -m pytest -q
./scripts/verify_spark.ps1
```

```powershell
./scripts/run_hadoop_multi.ps1 -SkipBuild -SkipUpload
./scripts/run_hadoop.ps1
docker compose exec client hdfs dfs -ls -R /taxi/silver
docker compose exec client yarn application -list -appStates ALL
```

Kiểm tra trạng thái cuối của Spark application là SUCCEEDED, số lượng quality vẫn đúng, mart có engine=spark-yarn và dashboard vẫn ra KPI kỳ vọng. Application ID đổi sau mỗi lần chạy.
