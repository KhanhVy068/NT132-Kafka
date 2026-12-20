# NT132 Kafka trên máy cá nhân và hai VM

Dùng Bash, Git và Docker Compose có hỗ trợ `!override`, `!reset` và `up --wait` (v2.24.4 trở lên, đã kiểm tra config bằng v5.1.1). Ứng dụng dùng Python 3.11–3.14 với venv, Node 22.12+ hoặc 24 và npm. Cần quyền dùng Docker CLI tại máy đang chạy. Clone cả repository, giữ đúng tên thư mục trên Linux. Gọi script bằng bash, không cần chmod. Các lệnh dưới đây bắt đầu từ gốc repository trong terminal mới.

## Chọn môi trường

- Local dùng `source scripts/select.sh local` trong kafka-application. Mặc định chọn nt132-kafka-test-4b và .env.test4b. Local cũ dùng `source scripts/select.sh local nt132-kafka .env`.
- VM Application dùng `source scripts/select.sh distributed`. Mặc định chọn nt132-kafka và .env.vm. Có thể truyền thêm tên project và tên file như `source scripts/select.sh distributed nt132-kafka-vm .env.vm`. Giữ nguyên project cũ nếu đang dùng volume. Không dùng chung project giữa hai chế độ trên cùng Docker Engine.
- Chạy lại lệnh chọn trong **mỗi terminal** trước khi gọi các script, kể cả Dashboard. Dùng source để biến môi trường có hiệu lực. Khi chưa chọn, các script stack cũ giữ mặc định nt132-kafka/.env, Dashboard giữ mặc định test-4b. Không dùng mặc định trên VM Application.
- Kiểm tra `docker compose ls -a`, `docker volume ls` và `docker ps -a` trước khi triển khai. VM Application dùng PostgreSQL trong Compose, volume cdc_inventory_data và stock_view_postgres_data của project. Nếu dữ liệu cũ thuộc DB ngoài Docker hoặc volume tên khác, dừng trước setup và lập kế hoạch sao lưu/chuyển dữ liệu. Không tự trỏ kho mới vào topic chứa lịch sử của DB khác.

## Windows, Docker Desktop và Git Bash

```bash
cd kafka-application
source scripts/select.sh local
# Chỉ trên máy mới, điền các biến trước khi chạy setup.
cp -n .env.example .env.test4b
bash scripts/setup.sh
bash scripts/status.sh
bash scripts/verify.sh
bash dashboard/backend/run.sh install
(cd dashboard/frontend && npm ci && npm run build)
bash dashboard/frontend/run.sh
```

Nếu đã có .env.test4b, giữ nguyên file, image và mật khẩu. Trên máy mới chọn APP_IMAGE riêng, ví dụ nt132-kafka-app:test-4b. Đặt CDC_CONNECT_PORT=18083 và LOCAL_STOCK_VIEW_DB_PORT=15433 nếu cổng mặc định đã dùng. Giữ KAFKA_BOOTSTRAP_SERVERS=broker:9092 cho Local. Mở http://127.0.0.1:18001/ui/ hoặc /docs. Có thể chạy riêng API bằng `bash dashboard/backend/run.sh start` thay cho frontend/run.sh.

## VM Kafka

```bash
cd kafka-infrastructure
umask 077
cp -n .env.example .env
nano .env
docker compose config -q
bash scripts/stack.sh setup
bash scripts/stack.sh verify
bash scripts/stack.sh status
```

Đặt KAFKA_ADVERTISED_HOST bằng IP riêng hoặc DNS của VM Kafka mà container trên VM Application truy cập được, không kèm giao thức hay port. Giữ KAFKA_CLUSTER_ID đúng với volume hiện tại. Với cluster mới có thể sinh ID bằng `docker run --rm --entrypoint /opt/kafka/bin/kafka-storage.sh apache/kafka:4.1.2 random-uuid`. Giữ project nt132-broker hoặc tên project cũ trong .env. Mở TCP 9092 chỉ trong mạng lab cho VM Application. Listener EXTERNAL dùng PLAINTEXT. INTERNAL kafka:19092 và controller 9093 chỉ dùng trong VM Kafka.

`bash scripts/stack.sh topics` tạo topic còn thiếu. `verify` chỉ kiểm tra. Bốn topic nghiệp vụ có 2 partition, hai topic CDC products và reservations có 1 partition, tất cả RF1. Không thay đổi topic sẵn có. Kafka Connect quản lý các topic nội bộ riêng.

## VM Application

```bash
cd kafka-application
source scripts/select.sh distributed
umask 077
cp -n .env.example .env.vm
nano .env.vm
# Thay tên mẫu bằng IP hoặc DNS của VM Kafka
read -rp "IP hoặc DNS VM Kafka: " kafka_host
nc -vz "$kafka_host" 9092
bash scripts/setup.sh
bash scripts/status.sh
bash scripts/verify.sh
bash dashboard/backend/run.sh install
(cd dashboard/frontend && npm ci && npm run build)
bash dashboard/frontend/run.sh
```

Trong .env.vm đặt **VM_KAFKA_BOOTSTRAP=<KAFKA_HOST>:9092**. Lớp docker-compose.distributed.yml ghi đè bootstrap Local cho tất cả client, tools và Connect, loại broker và topic-init. Không chạy compose up bằng riêng bộ file Local trên VM này. start/setup kiểm tra metadata và đọc offset qua địa chỉ broker quảng bá từ trong network Application trước khi khởi động các service. Không cần mạng Docker liên máy.

Cả hai môi trường Application cần điền LOCAL_POSTGRES_ADMIN_PASSWORD, INVENTORY_DB_PASSWORD, STOCK_VIEW_DB_PASSWORD, PAYMENT_DB_PASSWORD, NOTIFICATION_DB_PASSWORD và CDC_DB_PASSWORD. Dùng mật khẩu riêng cho cài mới, giữ đúng mật khẩu trên volume cũ. Giữ nguyên tên DB, role, group, topic, CDC_TOPIC_PREFIX, RF và cấu hình Payment của môi trường. Không đưa file .env thật lên Git hay chia sẻ kết quả compose config chứa bí mật. setup build image, áp dụng schema lặp lại an toàn và thêm sản phẩm demo còn thiếu.

## SSH tunnel từ máy cá nhân

```bash
ssh -N -L 127.0.0.1:18001:127.0.0.1:18001 <USER>@<APP_HOST>
```

Thay các giá trị trong dấu ngoặc trước khi chạy. Giữ terminal SSH mở và truy cập http://127.0.0.1:18001/ui/. Nếu Dashboard Windows đang dùng cổng này, dừng tiến trình Dashboard đó trước. Backend giữ kiểm tra Host/Origin, WebSocket cùng origin, bind loopback. Không mở Docker API, Connect hoặc PostgreSQL ra LAN. Broker từ xa chỉ có trạng thái kiểm tra kết nối và sáu topic. Thao tác broker chạy trực tiếp ở VM Kafka.

## Cập nhật, dừng và phục hồi

- Chỉ sau khi thay đổi đã có trên remote, kiểm tra `git status`, chạy `git pull --ff-only` trên từng VM. Chọn lại môi trường Application. Khi code container hoặc Compose đổi chạy `bash scripts/setup.sh`. Thay đổi riêng Dashboard chỉ cần dừng Dashboard bằng Ctrl+C, build lại Frontend nếu đổi giao diện và chạy lại frontend/run.sh. Chỉ chạy lại install hoặc npm ci khi dependency đổi. Ở VM Kafka chạy setup nếu cấu hình broker/topic đổi.
- Sau khi reboot, VM Kafka chạy `bash scripts/stack.sh start` và `bash scripts/stack.sh verify`. Tiếp theo VM Application hoặc máy Local chọn môi trường và chạy `bash scripts/start.sh`, `bash scripts/verify.sh`, `bash dashboard/frontend/run.sh`. Không cần cài lại. Trên terminal khác có thể dùng `bash dashboard/backend/run.sh verify` khi Dashboard đang chạy.
- Khi dừng, Ctrl+C Dashboard, chọn môi trường rồi `bash scripts/stop.sh` ở Application. Sau đó `bash scripts/stack.sh stop` ở VM Kafka. Giữ nguyên volume và offset.

## Chẩn đoán

- Timeout Kafka dù nc thành công thường do advertised host không phân giải được trong container. Kiểm tra DNS, routing, firewall và KAFKA_ADVERTISED_HOST. Nếu báo thiếu topic, chạy topics rồi verify ở VM Kafka. Không dùng localhost hoặc broker làm host liên VM.
- Nếu Compose báo lỗi YAML hoặc broker còn trong cấu hình VM, cập nhật Compose và xác nhận đã source đúng môi trường. Không tự bỏ overlay để chạy tiếp.
- Nếu verify lỗi, kiểm tra status, connector nt132-inventory và task 0, trạng thái 5 group, log db-init và thông tin đăng nhập đúng volume. Chờ group ổn định sau khi khởi động. Không xóa connector hay reset offset.
- Nếu Dashboard lỗi 403, kiểm tra URL loopback, cổng 18001 và tunnel. Nếu thiếu static files hãy build Frontend. Nếu .venv được chép từ hệ điều hành khác, tạo venv mới đúng nền tảng, giữ bản cũ riêng.
