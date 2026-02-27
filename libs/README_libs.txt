THƯ VIỆN VÀ THÀNH PHẦN HỖ TRỢ DỰ ÁN BIG DATA

Thư mục này chứa toàn bộ các gói phần mềm, thư viện, và môi trường cần thiết
cho việc triển khai hệ sinh thái Hadoop – Spark – Hive – Pig – Sqoop – MySQL trong dự án.

───────────────────────────────────────────────
1. openjdk-11.0.1_linux-x64_bin.tar
2. hadoop-3.3.4.tar
3. spark-3.5.3-bin-hadoop3.tgz
4. apache-hive-4.0.0-bin.tar.gz
5. apache-pig-0.17.0.tar.gz
6. apache-sqoop-1.4.7.bin__hadoop-3.3.4.tar.gz
7. mysql_connector_python-9.4.0.dist-info/
8. requirements(Danh sách các thư viện Python cần thiết cho phần ứng dụng và xử lý dữ liệu)
httpx==0.27.0
requests==2.31.0
certifi==2024.8.30
pandas==2.2.2
numpy==1.26.4
mysql-connector-python==9.0.0
urllib3==2.2.2
1. httpx – Thư viện gửi request HTTP/HTTPS hiệu năng cao, hỗ trợ async.
2. requests – Thư viện phổ biến để gửi và nhận dữ liệu từ web/API (Tiki, Lazada).
3. certifi – Chứa chứng chỉ SSL giúp kết nối web an toàn.
4. pandas – Dùng để xử lý và làm sạch dữ liệu lớn (ETL).
5. numpy – Hỗ trợ tính toán số học và mảng hiệu suất cao.
6. mysql-connector-python – Kết nối và thao tác dữ liệu với MySQL từ Python.
7. urllib3 – Thư viện nền tảng giúp quản lý kết nối HTTP.
Lưu ý cấu hình tổng thể:
- Giải nén toàn bộ file .tar hoặc .tgz trước khi cấu hình.
- Thêm tất cả biến môi trường vào ~/.bashrc để tự động khởi tạo.
- Đảm bảo JDK được cài trước Hadoop.
- Kiểm tra các công cụ bằng lệnh:
    hadoop version
    spark-shell
    hive --version
    pig --version
    sqoop version

