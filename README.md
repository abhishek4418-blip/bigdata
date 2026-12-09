# Taxi Observatory — Phân tích chuyến xe NYC Taxi

Đồ án xây dựng hệ thống phân tích taxi theo hệ sinh thái Hadoop. Phạm vi chính: **NYC TLC Yellow Taxi, 33 tháng đã công bố từ 01/2024 đến 09/2026**, gồm **123.471.721 dòng nguồn** trong **2.101.801.510 byte Parquet**. Tháng 01/2024 (2.964.624 dòng, 49,96 MB) được giữ làm mốc đối chiếu chi tiết. Giao diện, tài liệu và slide bằng tiếng Việt.

## Lấy mã nguồn từ GitHub

```powershell
git clone https://github.com/abhishek4418-blip/bigdata.git
cd bigdata
```

Repository chứa mã nguồn, cấu hình Docker, tài liệu, nội dung slide và các bằng chứng của lần chạy đã kiểm toán. Dữ liệu Parquet nhiều GB, mart DuckDB, ZIP sao lưu, Python venv và Java portable được giữ ngoài Git. Các số trong báo cáo/audit là kết quả lần chạy trên máy ban đầu; clone repository không tự khởi động lại cụm hoặc khôi phục lịch sử YARN.

Để thử giao diện nhanh với tháng 01/2024, cài Python 3.10+ rồi mở `start-demo.cmd`: script chuẩn bị môi trường, tải file nguồn và dựng mart. Để tái tạo đầy đủ **33 tháng bằng Hadoop/Spark**, mở Docker Desktop ở chế độ Linux containers/WSL 2, rồi chạy:

```powershell
python -m venv .venv
./.venv/Scripts/python.exe -m pip install -r requirements.txt
./.venv/Scripts/python.exe -m pipeline.download_multi
./scripts/run_hadoop_multi.ps1
```

Script cuối khởi động cụm, chạy Spark/YARN, kiểm toán và mở API Docker tại `http://127.0.0.1:8000`. Cần Internet cho lần tải/build đầu và nên có ít nhất 25 GB đĩa trống. Không chạy API host và API Docker cùng cổng 8000. Danh mục dữ liệu cố định đến 09/2026 theo lần thu thập 28/11/2026.

Ảnh giao diện ca đối chiếu 01/2024 (dashboard hiện tại mở mặc định tháng mới nhất 09/2026):

![Dashboard ca 01/2024](docs/images/dashboard-top.jpg)

## Chạy ngay trên máy này

Mở `start-demo.cmd`, hoặc chạy PowerShell tại thư mục project:

```powershell
./scripts/start_demo.ps1
```

- Dashboard: http://127.0.0.1:8000
- Swagger API: http://127.0.0.1:8000/docs
- OpenAPI: http://127.0.0.1:8000/openapi.json

Đã có `.venv`, Java 17 portable trong `.runtime/java`, dữ liệu gốc và DuckDB mart trên máy hiện tại. Nhấn Ctrl+C tại terminal để dừng API. Không chạy hai API cùng cổng. Dừng API trước khi dựng lại mart trên Windows.

Máy khác cần Python 3.10+ (khuyên dùng 3.11 hoặc 3.12). Script tự tạo môi trường, cài thư viện, tải dữ liệu và dựng mart nếu thiếu. Sau lần chuẩn bị đầu tiên, chạy hoàn toàn bằng dữ liệu cục bộ:

```powershell
./.venv/Scripts/python.exe -m uvicorn backend.main:app --host 127.0.0.1 --port 8000
```

## Chức năng

- Bộ lọc khoảng ngày, quận đón khách, phương thức thanh toán.
- KPI số chuyến, tổng tiền ghi nhận, tiền trung bình, quãng đường và thời lượng trung bình.
- Biểu đồ ngày hoặc tháng theo khoảng lọc, so sánh năm, phân bố giờ, top 10 khu vực và heatmap thứ × giờ.
- Bảng chuyến xe có phân trang; tải tổng hợp theo ngày ra CSV.
- Báo cáo chất lượng dữ liệu và nguồn có SHA256.
- API đọc DuckDB theo tham số; không chạy Spark lại mỗi lần bấm bộ lọc.

## Luồng Hadoop/Spark

```text
NYC TLC Parquet + zone CSV
          ↓ tải / ghi nhận SHA256
HDFS /taxi/raw (bronze, 33 file tháng)
          ↓ spark-submit --master yarn --deploy-mode cluster
Spark SQL: phân loại lỗi → làm sạch → broadcast join zones
          ↓ Parquet phân vùng theo trip_date
HDFS /taxi/silver-multi/YYYY-MM/{clean,quality,metrics}
          ↓ hdfs dfs -get
DuckDB: trips view + hourly + monthly + quality + metadata
          ↓ FastAPI
Dashboard HTML/CSS/JS + CSV
```

Luồng chạy nhanh tháng 01/2024 dùng DuckDB trực tiếp trên cùng nguồn và cùng quy tắc. Mart nhiều năm chỉ được dựng từ Parquet đầu ra Spark/YARN. Nhãn trên giao diện phản ánh engine tạo mart thực tế.

## Kiểm chứng Spark trên Windows

Java đã cài riêng, không đổi PATH toàn máy. Kiểm thử Spark đọc, làm sạch, join và tổng hợp toàn bộ 2,96 triệu dòng:

```powershell
./scripts/install_java.ps1
./.venv/Scripts/python.exe -m pip install pyspark==3.5.3
./scripts/verify_spark.ps1
```

Script dùng `local[2]`, lưu `data/spark_verification.json` rồi đối chiếu với DuckDB. Trên Windows dùng `--verify-only` để không phụ thuộc winutils khi ghi hệ thống file Hadoop. Không tải winutils từ nguồn không rõ. Kết quả thực tế: tất cả số lượng phân loại và KPI đối chiếu đều khớp; xem [kết quả kiểm chứng](docs/VALIDATION.md).

## Chạy cụm HDFS/YARN bằng Docker

Cần Docker Desktop chạy Linux containers qua WSL 2, nên còn ít nhất **25 GB đĩa trống** khi tải, xử lý và đóng ZIP đầy đủ 33 tháng; cần Internet cho lần tải/build đầu. Máy hiện tại có khoảng 11,7 GB RAM; cấu hình YARN đặt 4 GB và job dùng một executor 1 GB. Đóng ứng dụng nặng trước khi chạy cụm. Không cần cài Java trên host khi chạy Docker. Build tải Hadoop 3.3.6 và Spark 3.5.3 từ các mirror, kiểm tra SHA512 với checksum công bố trên Apache Archive.

```powershell
./.venv/Scripts/python.exe -m pipeline.download_multi
./scripts/run_hadoop_multi.ps1
./scripts/start_demo.ps1
```

Script dựng NameNode, DataNode, ResourceManager, NodeManager, client; chờ cụm sẵn sàng; nạp 33 file HDFS; submit một Spark application chạy cluster mode; xác nhận YARN `SUCCEEDED`; lấy Parquet sạch từ HDFS; dựng DuckDB; đối chiếu SHA256, số dòng, quality counts và KPI từng tháng. Dừng API trước bước dựng lại. Khi image và raw HDFS đã có, dùng `./scripts/run_hadoop_multi.ps1 -SkipBuild -SkipUpload`. Log và audit nhiều năm lưu tại `data/cluster-run-multi-*.log`, `data/cluster_audit_multi.json`. Luồng cũ tháng 01 vẫn chạy được qua `./scripts/run_hadoop.ps1`.

Giao diện cụm:

| Dịch vụ | Địa chỉ |
|---|---|
| HDFS NameNode | http://127.0.0.1:9870 |
| YARN ResourceManager | http://127.0.0.1:8088 |
| YARN NodeManager | http://127.0.0.1:8042 |

Giao diện HDFS cổng 9870 đi qua container `hdfs-web`. Proxy chuyển cả HTTP redirect và JSON Location của WebHDFS về cùng địa chỉ localhost, giúp trình duyệt Windows tải file mà không cần phân giải tên Docker `datanode`. File `.parquet` là định dạng nhị phân: chức năng Preview văn bản của HDFS không hiển thị thành bảng. Xem bản ghi sạch ở phần Chi tiết chuyến xe trên dashboard; muốn đọc raw bằng bảng, dùng DuckDB trên file `data/raw/*.parquet`.

```powershell
docker compose exec client hdfs dfs -ls -R /taxi
docker compose exec client yarn application -list -appStates ALL
docker compose logs --tail 100 nodemanager
docker compose down
```

`docker compose down` giữ volumes HDFS. Cấu hình là cụm học tập một DataNode, replication=1, không có HA/Kerberos; các cổng quản trị chỉ bind localhost. Xem [bằng chứng kiểm chứng](docs/VALIDATION.md).

## Tái tạo dữ liệu / kiểm thử

```powershell
./.venv/Scripts/python.exe -m pipeline.download
./.venv/Scripts/python.exe -m pipeline.build_mart
./.venv/Scripts/python.exe -m pip install -r requirements-dev.txt
./.venv/Scripts/python.exe -m pytest -q
```

`requirements-lock.txt` ghi phiên bản môi trường Python 3.12/Windows đã kiểm thử, gồm Spark. `requirements.txt` là thư viện chạy API/ETL DuckDB; `requirements-dev.txt` thêm thư viện kiểm thử. Trên Linux Docker dùng requirements tối thiểu, không dùng bản lock của Windows.

## Kết quả dữ liệu tháng 01/2024 (mốc đối chiếu)

| Chỉ số | Kết quả |
|---|---:|
| Dòng nguồn | 2.964.624 |
| Chuyến hợp lệ | 2.871.850 |
| Dòng loại | 92.774 (3,1294%) |
| Tổng tiền ghi nhận | 78.477.579,47 USD |
| Trung bình / chuyến | 27,3265 USD |
| Quãng đường trung bình | 3,2937 dặm |
| Thời lượng trung bình | 15,7427 phút |
| Khung giờ có nhiều chuyến nhất | 18:00–19:00: 206.502 chuyến |
| Khu vực đón nhiều nhất | Midtown Center: 140.241 chuyến |

Các số trên là kết quả sau lọc theo hợp đồng v1 của project, không phải toàn bộ tổng tiền thô. Tổng tiền ghi nhận không phải lợi nhuận.

## Dữ liệu nhiều năm và GPU

`pipeline/download_multi.py` dùng danh mục 33 tháng cố định và ghi manifest SHA256. Schema gốc thay đổi: 2024 có 19 cột; từ 2025 thêm `cbd_congestion_fee`; từ 06/2026 thêm `request_source`. Spark chọn các cột nghiệp vụ chung và phân loại theo ranh giới từng tháng. Mart nhiều năm gồm `monthly` và `hourly` để dashboard lọc toàn khoảng; Parquet sạch vẫn giữ chi tiết chuyến. Năm 2026 chỉ có dữ liệu đến tháng 09 trong lần tải này, nên không so tổng 2026 chín tháng với cả năm trước như một mức tăng/giảm năm.

Spark SQL và DuckDB hiện chạy trên CPU. Có thể kiểm tra card NVIDIA qua `./scripts/check_gpu.ps1`; xem [giải thích GPU](docs/GPU.md). GPU passthrough của Docker hoạt động không có nghĩa job Spark tự dùng GPU. Cần cấu hình thêm RAPIDS Accelerator tương thích và kiểm thử riêng trước khi gọi đây là pipeline GPU.

## Cấu trúc

```text
backend/main.py            API và phục vụ dashboard
frontend/                  HTML/CSS/JS, không cần npm
pipeline/download_multi.py tải 33 file nguồn và manifest SHA256
pipeline/spark_etl_multi.py Spark SQL ETL từng tháng trên HDFS/YARN
pipeline/build_mart_multi.py nhập Parquet Spark vào DuckDB
pipeline/verify_results.py  đối chiếu Spark/DuckDB local
pipeline/audit_cluster.py   kiểm toán lần chạy YARN/HDFS và mart
docker/                    Dockerfile Hadoop/Spark, XML, entrypoint
scripts/                   chạy demo, cài Java, chạy Hadoop, kiểm chứng
tests/                     kiểm thử tính đúng dữ liệu và API
docs/REPORT.md             báo cáo đồ án
docs/DEMO.md               kịch bản demo và câu hỏi bảo vệ
docs/VALIDATION.md         phạm vi và bằng chứng kiểm thử
docs/ACCEPTANCE.md         điều kiện để xác nhận bài Hadoop hoàn chỉnh
docs/slides-outline.md     nội dung slide và lời dẫn dự phòng
data/                      dữ liệu tải về, mart và log (không commit dữ liệu lớn)
```

## Tài liệu nguồn

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [NYC TLC Yellow Taxi Data Dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
- [Apache Spark — Running on YARN](https://spark.apache.org/docs/3.5.3/running-on-yarn.html)
- [DuckDB — Python API](https://duckdb.org/docs/stable/clients/python/overview)

Xem báo cáo, kịch bản demo và [slide 16 trang trong Spaces](https://chatgpt.com/space/page_4f8b77fa7e60819195f47b506cd09535) để thuyết trình. Có thể xuất PowerPoint từ trình xem; bản nội dung dự phòng nằm trong `docs/slides-outline.md` và `docs/slides-data.json`.

## Bản sao lưu

`artifacts/taxi-observatory-project.zip` chứa mã nguồn, tài liệu và bản demo tháng 01 nhỏ gọn. Dữ liệu nhiều năm được đóng riêng theo năm bằng `scripts/package_multiyear_data.py` sau khi audit đạt. Không chứa `.venv` hoặc JDK vì các thư mục này phụ thuộc máy. Giữ bản ZIP ở nơi lưu trữ riêng để tránh mất project lần nữa.

Tạo lại bản sao lưu sau khi chỉnh sửa:

```powershell
./.venv/Scripts/python.exe scripts/package_project.py
```

### Khôi phục đầy đủ 33 tháng trên máy khác

Giải nén `taxi-observatory-project.zip` và cả ba file `taxi-observatory-data-2024.zip`, `taxi-observatory-data-2025.zip`, `taxi-observatory-data-2026.zip` vào **cùng thư mục cha** để các file nhập chung vào cây `taxi-observatory/`. Không đổi tên hoặc di chuyển riêng thư mục `data/processed_multi/20261128-022826`, vì view `trips` trong mart tham chiếu Parquet bằng đường dẫn tương đối đó. Kiểm tra SHA256 bằng `artifacts/SHA256SUMS.txt` và `artifacts/SHA256SUMS-multiyear.txt` trước khi chuyển/lưu. Trên máy mới cần Python 3.10+; chạy `./scripts/start_demo.ps1` để cài thư viện và mở API. Bộ ba ZIP dữ liệu có tổng khoảng 4,95 GB, cần đủ đĩa để giải nén.
