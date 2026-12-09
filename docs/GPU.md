# Vì sao job taxi hiện không dùng RTX 4050?

Ngày 28/11/2026, máy được kiểm tra bằng `nvidia-smi`: **NVIDIA GeForce RTX 4050 Laptop GPU, 6.141 MiB VRAM**, driver 581.86. Lệnh `docker run --rm --gpus all nvidia/cuda:12.4.1-base-ubuntu22.04 nvidia-smi ...` cũng thấy cùng GPU. Như vậy Windows, WSL 2 và Docker Desktop đã truyền được card vào container.

ETL hiện dùng **Spark SQL 3.5.3 chạy trên YARN bằng CPU**. DuckDB serving cũng chạy CPU. Spark có thể *cấp phát* tài nguyên GPU cho job, nhưng việc cấp phát không tự chuyển DataFrame SQL sang CUDA. Muốn tăng tốc các toán tử SQL trên GPU cần cấu hình thêm một bộ tăng tốc tương thích như NVIDIA RAPIDS Accelerator, cấp GPU cho NodeManager/executor, kiểm tra toán tử nào được offload và đối chiếu lại số liệu. Dashboard trong trình duyệt có thể dùng GPU để vẽ giao diện; đó không phải GPU đang xử lý Parquet.

Với 123 triệu bản ghi và 6 GB VRAM, không thể giả định GPU sẽ nhanh hơn CPU nếu chưa đo cùng workload, bao gồm thời gian đọc/ghi HDFS và chuyển dữ liệu. Bài Big Data vẫn minh họa HDFS, YARN, Spark và xử lý phân tán hợp lệ khi GPU chưa tham gia. Không ghi “GPU accelerated” trong báo cáo hoặc slide khi chưa có phép đo và execution plan chứng minh.

Tài liệu: [Docker GPU trên Windows/WSL 2](https://docs.docker.com/desktop/features/gpu/), [Spark custom resource scheduling](https://spark.apache.org/docs/3.5.6/configuration.html#custom-resource-scheduling-and-configuration-overview), [NVIDIA RAPIDS Accelerator](https://docs.nvidia.com/cudf-spark/latest/getting-started/overview.html).
