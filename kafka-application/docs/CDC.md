# CDC của Inventory

Nguồn là `inventory_db.public.products(product_id, stock, version)`. Debezium đọc snapshot
nhất quán, tiếp tục từ WAL bằng publication `nt132_products_pub` và slot
`nt132_products_slot`. Chỉ bảng sản phẩm được publish. Mỗi key là JSON
`{"product_id":"…"}`. Topic `nt132_inventory.public.products` dùng một partition.

| Thao tác | Giá trị Kafka | Tác động trong `stock_view_db.public.cdc_products` |
| --- | --- | --- |
| Snapshot lần đầu | `op=r`, có `after` | Upsert theo khóa chính |
| INSERT | `op=c`, có `after` | Upsert cả stock và version |
| UPDATE | `op=u`, có `after` | Ghi ảnh mới, kể cả khi SQL giữ nguyên version |
| DELETE | `op=d`, khóa cũ trong `before` | Xóa đúng khóa |
| Tombstone sau DELETE | Key cũ, value Kafka null | Ghi nhận offset |

Order phát `orders.created`. Inventory xử lý giữ/hoàn hàng và ghi outbox. Outbox phát
`inventory.results` và `inventory.updated`. Payment phát `payments.results`, Notification
ghi log, Stock View chiếu `StockUpdated` vào `stock_levels`. CDC dùng consumer group
`nt132-products-mirror` và bảng đích riêng để SQL trực tiếp và replay không ghi đè luồng nghiệp vụ.

## Phiên bản

| Thành phần | Cấu hình |
| --- | --- |
| Kafka broker local / Connect distributed | Apache Kafka 4.1.2 theo kafka-infrastructure / Connect 4.1.0 |
| Debezium PostgreSQL | `quay.io/debezium/connect:3.3.2.Final`, plugin tích hợp `pgoutput` |
| PostgreSQL local nguồn và đích | `postgres:17.6-bookworm` theo Compose Stock View |
| Ứng dụng | Python 3.14.5, confluent-kafka 2.16.1, psycopg 3.3.7, python-dotenv 1.2.4 theo Dockerfile và requirements |

Debezium ghi nhận bản này được build với Connect 4.1.0 và thử với broker 4.1.0.
VM1 dùng [Kafka KRaft của repo](../../kafka-infrastructure/README.md). Cấu hình broker tắt auto-create.
Connect dùng Admin API để tạo topic dữ liệu và các topic nội bộ. [Release notes](https://debezium.io/releases/3.3/release-notes/)
và [ma trận PostgreSQL](https://debezium.io/releases/3.3/).

## Khởi động local

Chạy trong PowerShell tại `kafka-application`. Docker Desktop cần chạy Linux containers.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
$files = @('-f','docker-compose.yml','-f','docker-compose.local.yml',
           '-f','docker-compose.cdc.yml','-f','docker-compose.cdc.local.yml')
```

Điền mật khẩu riêng vào `LOCAL_POSTGRES_ADMIN_PASSWORD`, `INVENTORY_DB_PASSWORD`,
`CDC_DB_PASSWORD` và `STOCK_VIEW_DB_PASSWORD` trong `.env`. Nếu tái sử dụng volume,
dùng đúng thông tin đã cấp cho volume đó. Bootstrap chỉ chạy khi tạo volume PostgreSQL mới.

```powershell
docker compose @files config --quiet
docker compose @files up --build -d cdc-consumer
docker compose @files ps -a
docker compose @files exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --list
$status = Invoke-RestMethod http://localhost:8083/connectors/nt132-products/status
$status.connector.state
$status.tasks | Select-Object id,state
docker compose @files logs --tail 20 cdc-register cdc-consumer
```

Connector và task 0 phải cùng `RUNNING`. Job `cdc-register` kết thúc với mã 0.
Khi đổi `CDC_CONNECT_PORT`, đổi cổng trong URL tương ứng. Connect tạo topic dữ liệu khi có
bản ghi đầu tiên. Broker local dùng DNS nội bộ `broker:9092`, Stock View dùng lại service
`stock-view-postgres`. Để dừng stack local và giữ các volume, dùng `docker compose @files stop`.

## Kiểm tra dữ liệu và restart

```powershell
python -m scripts.test_cdc
```

Bài E2E dùng thư viện chuẩn Python trên host và Docker CLI. Nó tạo project riêng
`nt132-cdc-e2e`, file mật khẩu ngẫu nhiên `.env.cdc-test` được Git và Docker build bỏ qua,
REST ở `127.0.0.1:18083` và Stock View ở `127.0.0.1:15433`. Có thể thay hai cổng
trong file này khi bị trùng. Khi đã có slot, lần chạy tiếp theo kiểm tra luồng streaming.
Bài test thực hiện các thao tác sau trên dữ liệu có UUID riêng:

1. Kiểm tra broker. Ở lần đầu, INSERT một dòng trước khi đăng ký connector và chờ snapshot.
2. INSERT sản phẩm có stock 12, UPDATE xuống 8, đọc cả stock và version trong database đích.
3. Dừng Connect và CDC consumer. UPDATE xuống 6, giữ nguyên version. Restart broker và cả hai
   PostgreSQL, khởi động lại Connect, kiểm tra trạng thái rồi khởi động consumer. Chờ đích nhận 6.
4. DELETE sản phẩm vừa tạo, xác nhận dòng đã biến mất. Một consumer độc lập đọc các record
   đã commit và kiểm tra thứ tự, key, stock, tombstone. Replay INSERT cũ sau DELETE phải bị
   checkpoint từ chối. Test in partition/offset để đối chiếu và trả mã khác 0 nếu lỗi.

Xem trực tiếp topic local ở một terminal riêng; Ctrl+C để kết thúc:

```powershell
docker compose @files exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic nt132_inventory.public.products --from-beginning --isolation-level read_committed --property print.key=true --property print.offset=true
```

Để thử bằng tay trên stack local với tên database/account mặc định, mở psql nguồn bằng
`docker compose @files exec inventory-postgres psql -U inventory_user -d inventory_db`.
Các lệnh dưới đây dùng chung phiên psql để giữ biến `product`. Sau mỗi câu lệnh ghi,
quan sát Kafka và chạy câu SELECT ở đích trước khi thực hiện câu tiếp theo.

```sql
SELECT 'check-' || gen_random_uuid() AS product \gset
\echo :product
INSERT INTO products(product_id, stock) VALUES (:'product', 12);
UPDATE products SET stock = 8, version = version + 1 WHERE product_id = :'product';
DELETE FROM products WHERE product_id = :'product';
```

Mở psql đích bằng `docker compose @files exec stock-view-postgres psql -U stock_view_user -d stock_view_db`.
Nhập UUID có cả tiền tố do phiên nguồn in ra, rồi chạy SELECT sau từng thao tác.
Kết quả lần lượt là `12 | 0`, `8 | 1` và 0 dòng.

```sql
\prompt 'product_id: ' product
SELECT stock, version FROM public.cdc_products WHERE product_id = :'product';
```

Để kiểm tra/dừng riêng các service E2E, thêm `--env-file .env.cdc-test -p nt132-cdc-e2e`
vào lệnh Compose trước `@files`. Giữ file mật khẩu cùng volume cho lần chạy sau.

## Triển khai với database và broker ngoài

1. DBA kiểm tra `SHOW wal_level`, `SHOW max_replication_slots`, `SHOW max_wal_senders` trên
   PostgreSQL nguồn. Cần `wal_level=logical` và còn ít nhất một slot và một WAL sender.
   Việc đổi các tham số này cần restart PostgreSQL theo lịch bảo trì. Cho phép kết nối từ worker
   qua mạng và `pg_hba.conf` đến database nguồn bằng tài khoản replication.
2. Kiểm tra bảng Inventory đã được khởi tạo đúng schema của repo và có PK `product_id`.
   DBA thực hiện SQL sau trong **inventory_db** cho triển khai mới. Với role/publication có sẵn,
   đối chiếu quyền và `pg_publication_tables` trước khi dùng. Đổi tên trong SQL nếu đổi tên ở `.env`.

```sql
CREATE ROLE inventory_cdc LOGIN REPLICATION;
\password inventory_cdc
GRANT CONNECT ON DATABASE inventory_db TO inventory_cdc;
GRANT USAGE ON SCHEMA public TO inventory_cdc;
GRANT SELECT ON public.products TO inventory_cdc;
CREATE PUBLICATION nt132_products_pub FOR TABLE public.products;
```

3. Chuẩn bị `stock_view_db` với account riêng có quyền tạo bảng trong `public`, như phần
   Stock View của README. Đặt địa chỉ VM có thể truy cập từ container vào
   `KAFKA_BOOTSTRAP_SERVERS`, `DOCKER_INVENTORY_DB_HOST/PORT`, `DOCKER_STOCK_VIEW_DB_HOST/PORT`
   (các cặp biến có hậu tố `_HOST` và `_PORT`), cùng tên database, tài khoản và mật khẩu.
   Worker lấy password từ biến môi trường qua ConfigProvider. JSON đăng ký chỉ chứa tham chiếu.
4. Trên broker ngoài, chuẩn bị quyền tạo/đọc/ghi topic, consumer group và transactional ID
   cho Connect; cấu hình replication factor và min ISR phù hợp số broker cho transaction state log.
   `CDC_REPLICATION_FACTOR` điều khiển ba topic nội bộ của Connect. Topic dữ liệu lấy replication
   factor mặc định của broker. Cụm local một broker dùng replication factor và min ISR bằng 1.
   [Kafka Connect source transactions](https://kafka.apache.org/41/kafka-connect/user-guide/).

```powershell
$vm = @('-f','docker-compose.yml','-f','docker-compose.cdc.yml')
docker compose @vm config --quiet
docker compose @vm up --build -d cdc-consumer
docker compose @vm logs --tail 50 connect cdc-register cdc-consumer
```

## Retry và khôi phục

Connect ghi sự kiện và source offset trong cùng Kafka transaction. Consumer dùng
`read_committed`, ghi thay đổi và checkpoint `(topic, partition, last_offset)` trong cùng
transaction PostgreSQL, rồi mới commit Kafka offset đồng bộ. Nhờ đó, nếu tiến trình chết
sau khi DB commit, một lần đọc lại offset cũ sẽ không tạo lại dòng đã bị xóa.

- Lỗi Kafka hoặc mất kết nối DB được retry với thời gian chờ tăng từ 1 đến 30 giây.
  Record sai schema làm consumer dừng tại offset lỗi; Compose restart tiến trình.
  Xem `docker compose @files logs --tail 100 cdc-consumer connect` để chẩn đoán.
- Khi task báo `FAILED`, đọc `/connectors/nt132-products/status`, sửa quyền/kết nối/cấu hình,
  rồi chạy `Invoke-RestMethod -Method Post 'http://localhost:8083/connectors/nt132-products/restart?includeTasks=true&onlyFailed=true'`.
  Thay đổi JSON connector được áp dụng bằng `docker compose @files run --rm cdc-register` sau khi build.
- Theo dõi dung lượng WAL bằng `pg_replication_slots` và
  `pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)`. Slot giữ WAL khi Connect dừng.
  Topic CDC mặc định giữ lịch sử đầy đủ; theo dõi dung lượng broker và lên kế hoạch retention
  theo thời gian downtime tối đa và cách phục hồi từ backup.
- Kafka ghi thêm bản ghi điều khiển COMMIT cho từng transaction. Ví dụ nếu tombstone ở offset 9,
  consumer commit vị trí 10 và Kafka lưu COMMIT ở 10 thì log end là 11. Khi đó lag 1 có thể
  chỉ là bản ghi điều khiển. Đối chiếu log consumer với `public.cdc_offsets` và dữ liệu đích.
- Giữ nguyên tên connector, slot, topic, số partition, volume broker, DB đích và checkpoint
  trong quá trình restart. Khi mất lịch sử WAL/Kafka hoặc restore một thành phần từ bản cũ,
  cần đối chiếu và dựng snapshot vào đích sạch riêng trước khi chuyển consumer. Snapshot ban đầu
  chỉ liệt kê các dòng đang tồn tại. [PostgreSQL connector](https://debezium.io/documentation/reference/3.3/connectors/postgresql.html).
