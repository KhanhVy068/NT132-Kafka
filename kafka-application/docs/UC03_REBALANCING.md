# UC03 – Duy trì xử lý đơn hàng khi có sự cố

## Mục tiêu và kiến trúc

Theo dõi ai đang giữ từng partition, khoảng gián đoạn khi thay đổi thành viên và kết quả của từng đơn. Mô hình thử nghiệm dùng một broker KRaft. Kịch bản chỉ mô phỏng lỗi Consumer.

- UC02 → orders.created → inventory-group → PostgreSQL Inventory → Debezium → CDC Adapter → inventory.results và inventory.updated.
- Payment quyết định thanh toán rồi gửi payments.results. Inventory cũng đọc topic này để hoàn hàng khi cần. Notification và Stock View dùng group riêng.
- Mỗi replica chạy cùng service inventory, chung database và group.id. client.id ghép inventory- với hostname do Docker cấp. member_id do Kafka cấp có thể thay đổi khi khởi động lại. Không cấu hình static membership hay thay đổi chiến lược phân công.
- Trong nhóm ổn định, mỗi partition chỉ có một chủ sở hữu. Hai partition của orders.created phục vụ tối đa hai member cùng lúc. Xem riêng payments.results trước khi kết luận member rảnh.
- Host chạy Python và gọi Docker bằng danh sách đối số. Container tools chạy AdminClient trong mạng nội bộ qua broker:9092, kể cả khi số Inventory đang chạy bằng 0. Không mount Docker socket. Chỉ dùng trên máy vận hành tin cậy.

## Chuẩn bị trên Ubuntu hoặc Git Bash

Từ kafka-application, dùng Python 3.10+ trên host (Windows có thể thay python3 bằng python). Mỗi terminal cần thiết lập cùng hai biến sau.

```bash
export COMPOSE_PROJECT_NAME=nt132-kafka-test-4b
export STACK_ENV=.env.test4b
```

Dùng lại file bí mật riêng của project nếu đã có volume. Trên máy mới, làm theo [hướng dẫn Ubuntu](DEPLOY_UBUNTU.md) với file .env.test4b thay cho .env. Chọn tag APP_IMAGE riêng như nt132-kafka-app:test-4b, CDC_CONNECT_PORT=18083 và LOCAL_STOCK_VIEW_DB_PORT=15433 nếu các cổng này còn trống. Giữ PAYMENT_MODE=random và PAYMENT_SUCCESS_RATE=0.9. Kiểm tra project, network, volume và container trước khi chạy.

```bash
docker ps -a --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME"
docker network ls --filter "name=$COMPOSE_PROJECT_NAME"
docker volume ls --filter "name=$COMPOSE_PROJECT_NAME"
bash scripts/setup.sh
bash scripts/verify.sh
python3 -m demo.rebalancing status
```

setup build image, áp dụng schema lặp lại an toàn, khởi động mặc định một Inventory và seed những mã demo còn thiếu. Dùng start.sh cho các lần sau nếu image đã cập nhật. CLI yêu cầu project dạng nt132-kafka-test-* và file .env.* riêng. Ghi lại số replica lúc đầu.

## Trình bày trước giảng viên

Terminal A mở quan sát liên tục. Mỗi dòng là một mẫu JSON. Ctrl+C kết thúc theo dõi.

```bash
python3 -m demo.rebalancing --session demo01 watch
```

Terminal B tăng từ một lên hai Consumer. Đợi STABLE, đối chiếu client_id với member_id và chỉ ra hai đường nối của orders.created theo dữ liệu hiện tại.

```bash
python3 -m demo.rebalancing --session demo01 scale --count 2
python3 -m demo.rebalancing list
python3 -m demo.rebalancing assignment
```

Terminal C tạo sản phẩm mới và chạy Flash Sale UC02 với 2.000 đơn, 200 đơn/giây. Lệnh này cũng tự đối chiếu sau khi xử lý xong. Dùng ID mới mỗi lần.

```bash
source scripts/stack.sh
rid=RB-TEST-05-$(python3 -c 'import secrets; print(secrets.token_hex(6))')
echo "$rid"
LIMIT=420 dc run --rm --no-deps -T --entrypoint python uc02 -Bu -m scripts.rb_orders "$rid"
dc run --rm --no-deps -T uc02 result --run-id "$rid"
```

Terminal B dừng một replica khi lag đang tăng. Quan sát member còn lại nhận cả hai partition, xác minh committed_offset tiếp tục tăng rồi mới khởi động lại.

```bash
python3 -m demo.rebalancing --session demo01 stop --consumer inventory-1
python3 -m demo.rebalancing assignment
python3 -m demo.rebalancing --session demo01 start --consumer inventory-1
python3 -m demo.rebalancing history --limit 60
```

Giải thích vì sao Kafka có thể phân chia khác lần đầu. Sau khi đối chiếu xong, có thể minh họa thêm các thao tác sau trên cụm test.

```bash
python3 -m demo.rebalancing restart --consumer inventory-2
python3 -m demo.rebalancing scale --count 3
python3 -m demo.rebalancing stop-all
python3 -m demo.rebalancing scale --count 1
bash scripts/verify.sh
```

stop-all giữ lại container đã dừng. Scale xuống số dương nhỏ hơn số replica sẽ để Compose thu gọn replica. Khôi phục số ban đầu trước khi kết thúc. Nếu ban đầu stack đã dừng, chạy bash scripts/stop.sh.

## Đọc dữ liệu

- consumers chứa container_status, process_status, connection (mẫu thống kê broker gần nhất), member_status, assignment từng topic. Docker RUNNING có thể đi cùng ABSENT. Sau khi chết đột ngột, một container ERROR vẫn có thể xuất hiện trong nhóm đến khi Kafka loại member.
- partitions và total_lag chỉ dành cho orders.created. topics chứa bảng riêng cho từng topic. committed_offset là vị trí kế tiếp. Lag bằng log_end_offset trừ committed_offset khi offset nằm trong khoảng hợp lệ. Thiếu commit, lỗi Kafka hoặc thiếu dữ liệu trả null hay UNKNOWN. Offset và assignment được lấy qua các yêu cầu riêng nên có thể lệch thời điểm.
- PostgreSQL Inventory lưu rebalance_events. source phân biệt user, docker, process, callback, stats và admin. session_id cho tiến trình Inventory là UUID riêng mỗi lần chạy. Lọc --session demo01 history để xem hành động và quan sát cùng phiên. Xem history không lọc để ghép callback theo client_id và timestamp. Giữ watch chạy để ghi nhận thay đổi giữa các mẫu ổn định. Có thể bỏ qua trạng thái chuyển tiếp ngắn. TAKEOVER ghi sự đổi member sở hữu, không xác định nguyên nhân.
- Callback chỉ xếp hàng trong bộ nhớ. Có thể mất một số sự kiện khi SIGKILL, đầy hàng đợi hoặc DB lỗi. Không diễn giải việc thiếu LOST là không có sự cố.
- Kafbat UI nếu có cần cùng network test và đúng bootstrap broker:9092. Chọn Consumer Groups → inventory-group → Members và lọc orders.created. So Current Offset, End Offset và Lag với Topics → orders.created → Partitions. Tổng lag nhóm còn gồm payments.results. Không reset offset.

## Kiểm thử và đối chiếu

Chỉ chạy khi project test có một Inventory ổn định, không có producer khác. Bộ test có cả SIGTERM và SIGKILL cho inventory-1, đưa số replica về một trong finally.

```bash
python3 -Bu -m scripts.test_rebalancing_e2e
```

TC01–04 kiểm tra 1 → 2 → 1 → 2 member. TC05 tạo 2.000 đơn khi có chuyển giao. TC06 phát 100 đơn lúc nhóm EMPTY. TC07 kiểm tra ba member trên từng topic. TC08 đo từ lúc gọi thao tác đến mẫu STABLE đầu tiên thỏa assignment, gồm cả độ trễ Docker và polling.

Với từng mã RB-TEST, scripts/rb_orders.py so tập ID mong đợi và số bản ghi ở reservations, payment_decisions, notifications. Kiểm tra event_id, kết quả thanh toán, processed_events và trạng thái RESERVED hoặc RELEASED. Mỗi đơn một đơn vị, tồn ban đầu bằng số đơn. Tồn cuối phải bằng số đơn hoàn, version bằng số đơn cộng số đơn hoàn và Stock View khớp Inventory. Lag 0 riêng lẻ chưa đủ chứng minh. Commit đồng bộ sau giao dịch DB cho phép đọc lại khi lỗi giữa hai bước. Dedup và reservation bảo vệ nghiệp vụ, không suy ra exactly-once toàn hệ thống.

## Xử lý lỗi

- Scope hoặc network sai → kiểm tra biến trong từng terminal, tên project, volume dữ liệu, trạng thái broker và hai PostgreSQL. Không trỏ CLI vào project chính.
- Thiếu bảng hoặc module → chạy lại setup.sh trong project test với đúng tag và bí mật cũ.
- Member chưa có partition → xem group_state, assignment cả hai topic và log Inventory. Đợi Kafka hoàn tất rebalancing. Khi ngắt đột ngột, thời gian chờ có thể dài hơn dừng chủ động.
- Lag không giảm → dùng bash scripts/status.sh, kiểm tra lỗi database, consumer_errors, connector, task và CDC Adapter. Xem UC02 result --run-id với mã đã in. Khôi phục Inventory trước khi chạy lại với ID mới.
