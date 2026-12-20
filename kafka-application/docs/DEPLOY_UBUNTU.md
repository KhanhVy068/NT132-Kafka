# Triển khai NT132 Kafka trên một VM Ubuntu

Hướng dẫn này dành cho một máy. Để chạy Windows hoặc tách Kafka và Application trên hai VM, xem [hướng dẫn chọn môi trường](../../docs/deployment-two-vms.md).

Hướng dẫn này dùng Docker Compose một broker KRaft, PostgreSQL 17, Debezium và CDC Adapter. Mô hình phù hợp cho demo, không có dự phòng broker. Clone **toàn bộ repository** vì Compose mount script từ thư mục bên cạnh `kafka-infrastructure/topics`. Không chạy Compose riêng của `kafka-infrastructure` (project `nt132-broker`) trong quy trình này.

## 1. Chuẩn bị VM

- Gợi ý cho demo nhỏ: Ubuntu 22.04 hoặc 24.04, 4 vCPU, RAM 8 GB, SSD trống 25 GB. Đây là cấu hình đề xuất, chưa đo tải lớn.
- Cần Git, Bash, coreutils (có `timeout`), Docker Engine và plugin `docker compose` hỗ trợ profiles, extends và depends_on theo điều kiện. Tài khoản vận hành cần chạy được `docker info`.
- Cần mạng để tải image và thư viện khi build. Python 3 trên VM chỉ cần cho phần tạo mật khẩu tự động và chạy E2E. Ứng dụng Python chạy trong image, không cần sao chép .venv.
- Các lệnh sau chạy từ `kafka-application`. Gọi script bằng `bash` để dùng được cả khi Git checkout quyền 0644.

```bash
docker info >/dev/null
docker compose version
command -v git bash timeout
git clone https://github.com/KhanhVy068/NT132-Kafka.git
cd NT132-Kafka/kafka-application
```

Dùng nhánh đã chứa các file triển khai. Nếu chưa thấy `scripts/setup.sh` hoặc `docker/init-local-dbs.sh`, kiểm tra nhánh và phiên bản đã push.

## 2. Cấu hình lần đầu

Chỉ tạo `.env` cho bản cài mới. Trên máy đã có volume, giữ lại đúng tài khoản và mật khẩu ban đầu.

```bash
umask 077
cp -n .env.example .env
chmod 600 .env
nano .env
```

Điền sáu biến trống bằng các mật khẩu riêng. Có thể dùng đoạn sau thay cho chỉnh tay trên máy mới. Đoạn này chỉ điền các dòng mật khẩu còn trống và không in giá trị ra terminal.

```bash
python3 - <<'PY'
from pathlib import Path
import re, secrets
p = Path(".env")
s = re.sub(r"(?m)^([A-Z_]+_PASSWORD)=$", lambda m: m[0] + secrets.token_hex(24), p.read_text())
p.write_text(s)
PY
```

| Biến | Vai trò |
|---|---|
| LOCAL_POSTGRES_ADMIN_PASSWORD | Khởi tạo hai tài khoản quản trị PostgreSQL trên volume mới |
| INVENTORY_DB_PASSWORD, PAYMENT_DB_PASSWORD, NOTIFICATION_DB_PASSWORD | Ba tài khoản riêng trên inventory-postgres |
| STOCK_VIEW_DB_PASSWORD | Tài khoản Stock View trên stock-view-postgres |
| CDC_DB_PASSWORD, CDC_DB_USER | Role có LOGIN, REPLICATION và SELECT hai bảng nguồn |
| KAFKA_BOOTSTRAP_SERVERS | Dùng broker:9092 trong network Compose |
| GROUP_INVENTORY, GROUP_PAYMENT, GROUP_NOTIFICATION, GROUP_STOCK_VIEW, GROUP_CDC_ADAPTER | Năm group riêng. Giữ mặc định khi chạy script E2E |
| CDC_CONNECT_PORT, LOCAL_STOCK_VIEW_DB_PORT | Cổng loopback của VM, mặc định 8083 và 5433 |
| APP_IMAGE | Tag dùng chung cho các tiến trình Python trong project |
| PAYMENT_MODE, PAYMENT_SUCCESS_RATE, PAYMENT_SEED | Dùng random và 0.9 cho bộ E2E |

Giữ tên database, role, TOPIC_*, CDC_TOPIC_PREFIX, CDC_REPLICATION_FACTOR=1 và AUTO_OFFSET_RESET=earliest như mẫu. Tên topic được dùng chung với script khởi tạo và cấu hình connector. Không bật legacy-outbox. Không commit .env hoặc gửi output đầy đủ của `docker compose config`, vì các biến có thể đã được thay thế bằng mật khẩu.

## 3. Khởi tạo và vận hành

```bash
bash scripts/setup.sh
bash scripts/status.sh
bash scripts/verify.sh
```

Setup kiểm tra Docker và Compose, build image, khởi động broker và hai PostgreSQL, chạy db-init, topic-init, Connect, cdc-register, CDC Adapter và bốn consumer. Script chờ connector, task và assignment của năm group trước khi seed. Sau đó chờ P01–P10 khớp stock và version. Lần đầu có thể mất vài phút. Khi setup lỗi, xác định bước thất bại rồi chạy lại. Script không reset dữ liệu. Build lại có thể khiến Compose tạo lại các container ứng dụng.

- Volume trống: PostgreSQL chạy entrypoint để tạo Inventory, role CDC, publication và Stock View. db-init bổ sung Payment, Notification, áp dụng schema và migration của bốn database.
- Volume hiện hữu: db-init tái sử dụng role và DB có sẵn. Các entrypoint tạo publication và role ban đầu không chạy lại. Kiểm tra riêng nếu dùng volume cũ chưa có CDC.
- topic-init gọi `../kafka-infrastructure/topics/init_topics.sh` để tạo và kiểm tra bốn topic nghiệp vụ với hai partition và RF 1. Hai topic nguồn CDC có một partition để adapter có thể subscribe ngay khi bảng trống. Không tự sửa topic sai cấu hình.
- db-init, topic-init và cdc-register phải hoàn thành với mã 0. Đây là các tác vụ chạy một lần. Seed chỉ thêm mã còn thiếu.
- verify chỉ đọc. Script không tạo đơn, không commit offset, không thay đổi database. Nó kiểm tra topic, ISR, connector, task, group, assignment, kết nối DB, bảng, WAL, publication, slot, replica identity và so sánh 10 mã demo. Tồn kho sau demo có thể khác số ban đầu.

```bash
bash scripts/stop.sh      # dừng project, giữ container và volume
bash scripts/start.sh     # dùng image đã build, chờ sẵn sàng, không seed
bash scripts/verify.sh
```

Các script dùng project `nt132-kafka` mặc định. Nếu chạy bản thử riêng, đặt cả `COMPOSE_PROJECT_NAME=nt132-kafka-test-<tên>` và `STACK_ENV=.env.test` trong cùng shell cho **mọi** lệnh. File thử cần mật khẩu mới, APP_IMAGE riêng và hai cổng host khác. Kiểm tra tên project, network và volume trước khi setup. Không dùng tên thử trùng với project đang có dữ liệu.

## 4. Địa chỉ, cổng và kiểm tra thủ công

| Thành phần | Trong Docker | Trên chính VM |
|---|---|---|
| Broker | broker:9092 | Không publish |
| KRaft | broker:9093 | Không publish |
| Inventory, Payment, Notification | inventory-postgres:5432 | Không publish |
| Stock View | stock-view-postgres:5432 | 127.0.0.1:5433 |
| Kafka Connect | connect:8083 | 127.0.0.1:8083 |

Tên service chỉ phân giải trong network Compose. Địa chỉ loopback trên laptop là laptop, không phải VM. Dùng SSH vào VM để chạy lệnh. Nếu cần xem Connect từ laptop, mở tunnel `ssh -L 18083:127.0.0.1:8083 user@VM` rồi truy cập `http://127.0.0.1:18083/`. Điều chỉnh cổng khi đổi .env.

Tạo hàm hỗ trợ trong Bash với đúng bốn file và cùng project:

```bash
kc() {
  docker compose -p "${COMPOSE_PROJECT_NAME:-nt132-kafka}" --env-file "${STACK_ENV:-.env}" \
    -f docker-compose.yml -f docker-compose.local.yml \
    -f docker-compose.cdc.yml -f docker-compose.cdc.local.yml --profile inventory "$@"
}
kc config -q
kc ps -a
kc exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --describe
kc exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --all-groups
kc exec -T connect curl -fsS http://connect:8083/connectors/nt132-inventory/status
kc exec -T inventory-postgres psql -U inventory_admin -d inventory_db -c 'SHOW wal_level' \
  -c 'SELECT slot_name, active FROM pg_replication_slots' \
  -c 'SELECT pubname, tablename FROM pg_publication_tables' \
  -c 'SELECT product_id, stock, version FROM products ORDER BY product_id'
kc exec -T stock-view-postgres psql -U stock_view_admin -d stock_view_db \
  -c 'SELECT product_id, stock_after, version FROM stock_levels ORDER BY product_id'
```

## 5. Kiểm thử E2E có ghi dữ liệu

Chỉ chạy trên project được phép thêm dữ liệu thử. Dừng các luồng phát đơn khác trước khi chạy. E2E thêm 5 sản phẩm, 24 đơn và phát 26 sự kiện OrderCreated có tiền tố E2E, giữ nguyên dữ liệu sau khi chạy.

```bash
bash scripts/verify.sh
python3 scripts/test_e2e.py --timeout 120
```

Kỳ vọng TC01–TC07 PASS và exit code 0. Mỗi lần chạy tự sinh run ID mới.

## 6. Cập nhật từ Git

Kiểm tra thay đổi cục bộ trước khi cập nhật. Sao lưu .env và database ở nơi riêng trước khi áp dụng migration. Nếu có thay đổi chưa lưu, xử lý chúng trước khi pull.

```bash
git status --short
git pull --ff-only
bash scripts/setup.sh
bash scripts/verify.sh
```

So sánh các tên biến mới trong .env.example với .env hiện có. Không thay toàn bộ .env của volume cũ.

## 7. Xử lý lỗi

| Triệu chứng | Cách kiểm tra và xử lý |
|---|---|
| Docker không truy cập được | Kiểm tra daemon, quyền tài khoản, `docker info` và `docker compose version` |
| Thiếu biến hoặc port bị chiếm | Chạy `kc config -q`, kiểm tra `ss -ltn`, đổi cổng host trong .env |
| db-init thất bại xác thực | Kiểm tra DB/role đích và mật khẩu đã dùng lúc tạo volume. Đổi .env không đổi mật khẩu role đã lưu. Kết nối qua Unix socket hay loopback có thể khác TCP qua DNS service |
| Cần kiểm tra TCP admin | Chạy lệnh bên dưới. Nếu lỗi, đối chiếu thông tin quản trị ban đầu. Không tự xóa volume hoặc đổi mật khẩu |
| topic-init thất bại | Xem `kc logs --tail 60 topic-init` và mô tả topic. Nếu partition/RF sai, lập phương án migration riêng trước khi tiếp tục |
| Connector chưa RUNNING | Kiểm tra trạng thái task, logical WAL, publication nt132_inventory_pub, slot nt132_products_slot và quyền REPLICATION/SELECT của inventory_cdc |
| Group chưa Stable | Xem status, chờ rebalance rồi verify lại. Kiểm tra consumer nào đã dừng. Lag 1 trên CDC có thể là COMMIT marker, cần xác nhận trước khi kết luận backlog |
| P01–P10 chưa khớp | Kiểm tra slot active, adapter và stock-view. Chạy lại verify sau khi consumer bắt kịp. Không reset offset để che lỗi |
| Lỗi đường dẫn hoặc CRLF | Clone đủ hai thư mục, kiểm tra `git ls-files --eol`, dùng Bash và giữ LF cho .sh |

```bash
kc exec -T inventory-postgres sh -c 'PGPASSWORD="$POSTGRES_PASSWORD" psql -XAt -h inventory-postgres -U "$POSTGRES_USER" -d postgres -c "SELECT current_user"'
```

Chỉ xem log tại máy vận hành và che thông tin nhạy cảm trước khi chia sẻ.
