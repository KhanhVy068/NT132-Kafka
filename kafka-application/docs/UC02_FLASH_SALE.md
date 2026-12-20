# UC02 – Flash Sale qua Kafka

## Mục tiêu và luồng dữ liệu

Phát nhanh hơn tốc độ Inventory xử lý, quan sát Kafka giữ backlog rồi theo dõi Inventory xử lý tiếp khi Producer đã dừng. Kiểm tra số đơn và tồn kho bằng dữ liệu thực. Không cần Kafka Streams.

```text
UC02 → orders.created → inventory-group → products, reservations
                                            ↓ WAL
                                      Debezium → CDC Adapter
                                         ├ inventory.updated → Stock View
                                         └ inventory.results → Payment → payments.results
                                                                       ├ Inventory
                                                                       └ Notification
```

- `load_testing/flash_sale.py` là Producer bất đồng bộ tái sử dụng envelope OrderCreated. CLI benchmark cũ vẫn có thể chạy riêng, không có khóa và lịch sử UC02. Không chạy nó cùng phiên demo.
- `flash_sale_controller.py` quản lý phiên và CLI. `flash_sale_metrics.py` đọc delivery callback, Kafka Admin và các bảng nghiệp vụ. Hai bảng lịch sử trong Inventory không nằm trong publication.
- `scripts/test_flash_sale_e2e.py` dùng sản phẩm FS-TEST riêng trong project thử nghiệm với Payment success.

## Chuẩn bị

Đọc [hướng dẫn Ubuntu](DEPLOY_UBUNTU.md). Từ `kafka-application`, chạy `bash scripts/setup.sh` khi cài mới hoặc cập nhật image và migration. Setup có thể tạo lại container. Nếu đã cài phiên bản UC02 thì dùng `bash scripts/start.sh` và `bash scripts/verify.sh`. Dùng cùng project và file môi trường trong mọi terminal.

Trên Ubuntu hoặc Git Bash, khai báo hàm sau ở mỗi terminal:

```bash
export MSYS_NO_PATHCONV=1
kc() {
  docker compose -p "${COMPOSE_PROJECT_NAME:-nt132-kafka}" --env-file "${STACK_ENV:-.env}" \
    -f docker-compose.yml -f docker-compose.local.yml \
    -f docker-compose.cdc.yml -f docker-compose.cdc.local.yml --profile inventory "$@"
}
sale() { kc run --rm --no-deps -T uc02 "$@"; }
sale products
```

Trên PowerShell:

```powershell
function Invoke-Sale {
  docker compose -f docker-compose.yml -f docker-compose.local.yml -f docker-compose.cdc.yml -f docker-compose.cdc.local.yml --profile inventory run --rm --no-deps -T uc02 @args
}
Invoke-Sale products
```

Thay `sale` bằng `Invoke-Sale` trong các ví dụ dưới đây nếu dùng PowerShell. Các lệnh chạy trong network Docker, không cần publish Kafka lên host.

## Kịch bản trình bày

1. Dùng sản phẩm riêng để tránh thay đổi P01–P10. Lệnh dưới tạo một sản phẩm mới, không cập nhật nếu đã tồn tại. Mỗi lần trình bày dùng một ID mới ở cả lệnh tạo và lệnh phát.
2. Chỉ ra stock và version ban đầu. Mở terminal thứ hai để xem lag.
3. Bắt đầu phát. So sánh tốc độ ACK của Kafka với tốc độ xuất hiện reservation. Chỉ ra phân phối P0/P1 và Consumer ID.
4. Khi Producer kết thúc hoặc sau lệnh stop, quan sát sent ổn định và processed tiếp tục tăng. Đợi DRAINING kết thúc, kiểm tra Stock View, Payment và Notification.
5. Xem lại lịch sử, giải thích vì sao lag của topic có thể lệch pending của phiên. Dùng phiên mới nếu muốn trình bày dừng giữa chừng.

```bash
kc exec -T inventory python -c 'from services.inventory.database import get_connection,seed_product
with get_connection() as c:
    print(seed_product(c,"FS-DEMO-001",8000))'
# Terminal 1, giữ tiến trình mở cho đến khi kết thúc
sale start --product FS-DEMO-001 --count 10000 --quantity 1 --rate 500 --run-id FS-001
# Terminal 2
sale status --run-id FS-001
sale watch --run-id FS-001
# Terminal 3, tùy chọn khi Producer còn phát
sale stop --run-id FS-001
sale result --run-id FS-001
sale result --run-id FS-001 --timeline
sale history --limit 10
```

Nếu không truyền run ID, đọc giá trị tự sinh ở dòng JSON đầu tiên. ID gồm 1–64 chữ cái ASCII, số hoặc dấu gạch ngang. Rate 0 là không giới hạn. Payment mặc định random nên có thể hoàn hàng. Kết quả chính xác 8.000 giữ và 2.000 từ chối chỉ áp dụng cho kịch bản success với một sản phẩm mới 8.000 đơn vị, mỗi đơn 1 đơn vị, không có thao tác kho khác.

## Đọc kết quả

- PENDING → RUNNING → DRAINING → COMPLETED. Nếu stop được nhận khi đang phát, đi qua STOPPING, flush các message đã enqueue, DRAINING rồi STOPPED. Nếu Producer đã phát xong, stop không hủy backlog. FAILED báo lỗi gửi, kết quả chưa xác định sau flush, lỗi worker hoặc hết thời gian chờ. `--drain-timeout` mặc định 3.600 giây sau khi phát xong.
- `attempted` gồm các lần gửi được enqueue và lỗi tức thời. `sent` chỉ đếm ACK thành công. `unconfirmed` gồm message đang chờ callback. `pending_orders` là sent trừ processed, trả null khi chưa xác định hoặc số đọc không khớp. Tốc độ là chênh lệch giữa hai mẫu chia cho thời gian thực, trung bình phát dùng thời gian của Producer.
- `processed` đếm reservation theo đúng mẫu ORD-{run_id}-{số} và mã sản phẩm. RESERVED + RELEASED là số từng giữ hàng. REJECTED cũng bao gồm trường hợp sản phẩm bị ngừng hoạt động giữa phiên. Chỉ diễn giải là hết hàng nếu sản phẩm vẫn hoạt động. Tỷ lệ chia cho số đơn đã xử lý.
- `inventory_ended_at` là thời điểm đầu tiên quan sát đủ reservation sau khi flush. `drain_seconds` đo từ lúc Producer kết thúc tới mốc đó. `settlement_seconds` tính đến khi có đủ kết quả thanh toán, xử lý PaymentResult ở Inventory, thông báo và Stock View khớp. Các DB được đọc lần lượt, số đo có sai số lấy mẫu.
- `consumer_lag` chỉ lấy orders.created thuộc inventory-group. Với mỗi partition lấy LEO trừ committed. Thiếu commit, ngoài retention, Kafka lỗi hoặc thiếu metadata thì lag chưa xác định. Không có thành viên thì consumer_id=null, group_state phản ánh trạng thái Kafka. Peak là cực đại quan sát, không phải cực đại liên tục. Các producer khác có thể làm tăng lag toàn topic.
- Tiến trình start ghi JSON khoảng mỗi giây. Status, watch và result đọc PostgreSQL, không ghi offset. Không dùng Ctrl+C để thay cho stop. Worker mất kết nối đột ngột có thể để lại snapshot cũ. Khi phiên mới lấy được khóa, nó đánh dấu phiên mất worker là FAILED. Đối chiếu trước khi phát phiên mới, không phát lại cùng mã đơn.

## Kiểm tra thủ công

```bash
kc exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 \
  --describe --group inventory-group | grep -E 'GROUP|orders[.]created'
kc exec -T inventory-postgres psql -U inventory_admin -d inventory_db -c "
 SELECT status, count(*), sum(quantity) FROM reservations
 WHERE order_id ~ '^ORD-FS-001-[1-9][0-9]*$' GROUP BY status;
 SELECT product_id,stock,version FROM products WHERE product_id='FS-DEMO-001';
 SELECT snapshot->>'elapsed_seconds' AS seconds,snapshot->>'consumer_lag' AS lag,
        snapshot->>'sent' AS sent,snapshot->>'processed' AS processed
 FROM flash_sale_snapshots WHERE run_id='FS-001' ORDER BY id;"
kc exec -T stock-view-postgres psql -U stock_view_admin -d stock_view_db \
  -c "SELECT * FROM stock_levels WHERE product_id='FS-DEMO-001';"
```

**Kafbat UI** là tùy chọn. Chọn đúng cluster trong UI, mở Topics → orders.created → Partitions và Consumer Groups → inventory-group. Lọc orders.created, xem Current Offset, End Offset, Lag và member từng partition. Tổng của group còn có payments.results. Với broker nội bộ, Kafbat phải cùng Docker network và sử dụng broker:9092. Không dùng địa chỉ broker VM khác. Ví dụ sau khi cấu hình KAFKA_BOOTSTRAP_SERVER=broker:9092 cho Kafbat, gắn container UI đang chạy vào network đúng project bằng `docker network connect nt132-kafka_default <tên-container-ui>` nếu chưa kết nối. Không reset offset.

## Kiểm thử cô lập

Chỉ dùng project thử đã xác minh có volume, network, cổng, image tag và .env riêng. Không đổi Payment trong lúc có phiên chạy. Với stack thử 4B đã có .env.test4b, từ một cửa sổ Bash mới:

```bash
export COMPOSE_PROJECT_NAME=nt132-kafka-test-4b STACK_ENV=.env.test4b
export PAYMENT_MODE=success
bash scripts/setup.sh
# Khai báo lại hàm kc ở trên nếu cần. Kiểm tra mode thực tế trước khi ghi.
kc exec -T payment python -c 'import os; assert os.environ["PAYMENT_MODE"]=="success"'
kc run --rm --no-deps -T --entrypoint python uc02 -Bu -m scripts.test_flash_sale_e2e
# Chỉ sau khi test nhỏ thành công và kiểm tra tài nguyên
docker stats --no-stream
kc exec -T broker df -h /var/lib/kafka/data
kc run --rm --no-deps -T --entrypoint python uc02 -Bu -m scripts.test_flash_sale_e2e --large
# Khôi phục mode ban đầu từ file cấu hình thử
unset PAYMENT_MODE
kc up -d --no-deps --no-build payment
bash scripts/verify.sh
# Nếu trước đó stack thử đang dừng
bash scripts/stop.sh
```

## Tích hợp Python và xử lý lỗi

Trong worker có cùng biến môi trường với uc02, gọi `start_flash_sale(product_id, count, quantity=1, rate=0, run_id=None)`. Hàm chặn đến trạng thái cuối, hỗ trợ callback `on_sample`. Để tránh khóa luồng HTTP, chạy trong job riêng. Các hàm đọc và stop nhận run_id, history nhận limit, result hỗ trợ timeline=True. `get_partition_lag()` đọc Kafka trực tiếp, chỉ có số sent theo phiên khi truyền bộ đếm partition của Producer. Dùng snapshot cho biểu đồ lịch sử.

| Triệu chứng | Kiểm tra |
|---|---|
| Thiếu bảng hoặc không tìm thấy module | Chạy setup sau khi cập nhật source và kiểm tra đúng project |
| Mã sản phẩm không tồn tại hoặc ngừng hoạt động | Dùng products, chọn mã khác đang hoạt động |
| Trùng run ID hoặc đang có phiên khác | Kiểm tra history, đợi phiên đang chạy hoặc stop rồi đợi hết DRAINING |
| Không thấy lag tăng | Tăng rate hoặc count trên sản phẩm thử. Phiên ngắn có thể kết thúc giữa hai mẫu |
| DRAINING dù lag bằng 0 | Kiểm tra payments.results, notification, CDC Adapter, connector và stock-view bằng status.sh |
| Kết quả gửi không xác định | Kiểm tra broker và reservation theo order_id trước khi quyết định xử lý tiếp |
