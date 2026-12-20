# NT132 · Thực hành Backend 9A–9I

Bộ này bổ sung thư mục dashboard/backend cho nhánh feature/direct-cdc đã hoàn tất UC02–UC05. Mọi lệnh chạy từ kafka-application bằng Git Bash hoặc Bash trên Ubuntu. Bản 9A cũ (Docker, cổng 18000) có thể giữ nguyên. Bản đầy đủ dùng một tiến trình Python 3.11–3.14 trên máy chạy Docker, ở cổng 18001. Không cần khởi động bản cũ. Để điều khiển Docker, tài khoản chạy Python cần dùng được docker ps. Chỉ chạy trong lab cá nhân trên máy tin cậy. API chưa xác thực người dùng, không mở ra LAN hay Internet.

## 9A · Cài đặt và khởi động

Giải nén sao cho có dashboard/backend/main.py. Các tệp gốc scripts/uc04_controller.py, scripts/uc05_distribution.py, demo/rebalancing.py, .env.test4b và bốn file Compose vẫn ở vị trí cũ. Đây là phần bổ sung, không chứa lại repository hoặc mật khẩu. Trên Windows nên dùng Python đã chạy UC04 và UC05. Bản mới tạo môi trường riêng trong dashboard/backend/.venv.

Terminal A

```bash
cd /e/UIT/QTM-NT132/NT132-Kafka/kafka-application
export COMPOSE_PROJECT_NAME=nt132-kafka-test-4b STACK_ENV=.env.test4b
bash scripts/verify.sh
bash dashboard/backend/run.sh install
bash dashboard/backend/run.sh test
bash dashboard/backend/run.sh start
```

Nếu stack đã dừng, dùng bash scripts/start.sh sau khi export, rồi verify lại. Giữ Terminal A mở. Vào http://127.0.0.1:18001/docs. Chọn endpoint → Try it out → điền tham số → Execute. Đường dẫn dưới đây có tiền tố /api/v1. Tên chương trình là NT132 · Dashboard API. Nếu chỉ thấy hai API, kiểm tra lại cổng.

Terminal B từ cùng thư mục

```bash
bash dashboard/backend/run.sh verify
```

Lệnh verify gọi API, kiểm tra P01, đọc trạng thái Kafka và nhận một bản tin WebSocket. Observer UC03 có thể ghi nhật ký quan sát. Lệnh không tạo đơn hoặc thay đổi dịch vụ. Không có Docker trong môi trường biên soạn, vì vậy cần thực hiện kiểm tra này trên máy chạy stack. Có thể dùng curl trong Git Bash như sau.

```bash
base=http://127.0.0.1:18001/api/v1
curl -sS "$base/health"
curl -sS "$base/services"
```

## 9B · Tổng quan

GET /services trả danh sách container của test-4b. Trạng thái running chỉ xác nhận tiến trình container. Dùng GET /rebalance/status để kiểm tra thành viên Kafka. POST /services/{name}/{action} nhận tên ngắn, ví dụ notification-1 và stop. Đọc lại danh sách rồi dùng start. Chỉ điều khiển các tên được phép. Container khởi tạo một lần có thể ở trạng thái exited bình thường. Khi demo, giữ broker, connect, cdc-adapter, PostgreSQL và stock-view chạy. Mọi lệnh điều khiển thật có thể làm gián đoạn phiên đang chạy.

## 9C · Sản phẩm

1. POST /images nhận tệp JPG, PNG, WebP tối đa 5 MiB và 16 MP. Sao chép image_url trả về, ví dụ /images/...jpg. Ảnh lưu trên host trong uploads, không tự xóa khi xóa mềm.
2. POST /products với JSON bên dưới. Có thể thêm image_url nhận từ bước 1. Dùng mã mới nếu đã tồn tại.

```json
{"product_id":"LAB901","product_name":"Tai nghe demo","stock":100}
```

3. GET /products?q=LAB901 hoặc GET /products/LAB901. Mặc định lọc sản phẩm đang hoạt động. Thử q=P0 để tìm nhóm sản phẩm demo, q=LAB để lọc sản phẩm tự tạo.
4. PATCH /products/LAB901 với product_name và expected_updated_at lấy nguyên giá trị updated_at của lần đọc mới nhất. Có thể gửi image_url thay cho tên, hoặc null để bỏ ảnh. Không dùng chuỗi mẫu mặc định của Swagger.
5. PUT /products/LAB901/stock với {"stock":120,"expected_version":0} nếu version hiện tại là 0. Lặp lại giá trị cũ phải nhận 409. Đọc lại trước khi sửa tiếp.
6. DELETE /products/LAB901 để xóa mềm. GET /products?active_only=false để xem. POST /products/LAB901/restore trước khi phát đơn.

## 9D · UC02

POST /sales, nhập {"product_id":"LAB901","count":50,"quantity":1,"rate":2}. Dùng sản phẩm mới, tránh làm thay đổi P01–P10. Mã 202 chỉ xác nhận đã nhận yêu cầu. Sao chép run_id.

- GET /sales/{rid} hiển thị trạng thái và số liệu. Đợi RUNNING trước khi thử POST /sales/{rid}/stop. Nếu đã DRAINING thì Producer đã kết thúc phát.
- GET /sales/{rid}/result trả cả timeline. GET /sales đọc lịch sử PostgreSQL. Nếu thấy WORKER_ERROR, kiểm tra lịch sử và CLI gốc trước khi chạy lại.
- Thử phiên khác không bấm stop để thấy COMPLETED. 50 đơn tốc độ thấp có thể không tạo lag đáng kể. Consumer Lag tính trên cả group và topic, còn pending tính theo phiên. Payment random có thể hoàn hàng.
- Giới hạn form demo từ 1 đến 10.000 đơn, rate dương tối đa 1.000 đơn/giây. Tránh tắt API khi còn worker. Không chạy nhiều tiến trình Uvicorn. Không chạy đồng thời producer CLI khác.

## 9E · UC03

1. GET /rebalance/status. Ghi số replica ban đầu. POST /rebalance/scale/2. Chờ STABLE rồi GET /rebalance/assignment. Xem riêng orders.created.
2. Tạo thêm một phiên 200 đơn, rate 5 để đủ thời gian thao tác. POST /rebalance/inventory-1/stop. Đợi nhóm ổn định, kiểm tra inventory-2 nhận cả hai partition.
3. POST /rebalance/inventory-1/start. Đợi phân chia lại. GET /rebalance/history. Trạng thái chuyển tiếp có thể quá nhanh để quan sát. Tránh khẳng định P0 luôn thuộc inventory-1.
4. Đợi xử lý xong rồi POST /rebalance/scale/1 nếu ban đầu có một replica. Compose có thể gỡ replica dư khi giảm scale. Không dùng scale/0 để giảm về một. Nếu để hai replica, TC03 của UC05 sẽ không đúng kịch bản.

## 9F · UC04

POST /replay/{sid}/{action}. Dùng sid mới, ví dụ web01, giữ nguyên trong cả 8 lần. Mỗi lần chờ HTTP thành công trước khi chuyển bước.

| action | phase | Inventory / UC04 |
|---|---|---|
| init | READY | 100 / 100 |
| order | BASELINE | 98 / 98 |
| fault-on | ARMED | 98 / 98 |
| order | FAULTY | 95 / 115 |
| fault-off | OFF | 95 / 115 |
| prepare | PREPARED | 95 / 98 |
| reset-offset | RESET | 95 / 98 |
| replay | DONE | 95 / 95 |

GET /replay/web01/status và GET /replay/web01/history. Quan sát last_verified_commit từ n+1 về n rồi trở lại n+1. Offset chỉ thuộc group UC04. Dữ liệu sai nằm trong schema uc04. Nếu kẹt ở CREATING hoặc SENDING, không tự phát lại đơn. Kiểm tra lịch sử, CDC, Payment và CLI gốc. Controller chưa tự khôi phục sau mọi trường hợp bị ngắt giữa thao tác.

## 9G · UC05

Dùng sid mới dist01, mỗi case chỉ tạo một lần. GET /distribution/dist01/{case} để đọc lại. Lệnh start chỉ khởi động container, hãy đợi Consumer xử lý xong.

- TC01. POST /distribution/dist01/tc01/success. Cả hai OK, stock 95.
- TC02. POST /services/notification-1/stop, POST /distribution/dist01/tc02/failure. Chờ Inventory OK, Notification WAIT và stock 100. POST /services/notification-1/start. Kiểm tra lại cùng event_id và cả hai OK.
- TC03. Kiểm tra đúng một Inventory. POST /services/payment-1/stop, POST /distribution/dist01/tc03/failure. Chờ RESERVED, stock 95. POST /services/inventory-1/stop rồi POST /services/payment-1/start. GET trạng thái đến khi Payment FAILURE, Inventory WAIT, Notification OK. POST /services/inventory-1/start. Kiểm tra RELEASED và stock 100.
- GET /distribution/dist01 trả kết quả hiện tại theo từng đơn. UC05 chưa lưu nhật ký từng chuyển trạng thái. Mỗi case dùng một sản phẩm riêng, tồn ban đầu 100, mua 5. Giữ PAYMENT_MODE=random với tỷ lệ giữa 0 và 1 như lần chạy CLI thành công.

Nếu dừng giữa chừng hãy start lại payment-1, inventory-1, notification-1 trong Swagger. Nếu API đã tắt và đang dùng đúng test-4b với một replica, có thể chạy trong Git Bash:

```bash
docker start nt132-kafka-test-4b-payment-1 nt132-kafka-test-4b-inventory-1 nt132-kafka-test-4b-notification-1
```

## 9H · WebSocket

Swagger không cung cấp giao diện chạy WebSocket. Bấm F12 ở trang /docs, mở Console. Tự nhập ví dụ dưới đây với run_id thật của 9D.

```js
const ws = new WebSocket("ws://127.0.0.1:18001/ws/sales?run_id=FS-THAY-MA");
ws.onmessage = e => console.log(JSON.parse(e.data));
```

Dùng ws.close() khi xem xong. Các đường dẫn khác là /ws/services và /ws/rebalance. Chu kỳ dự kiến 1, 3 và 5 giây tương ứng với sales, services và rebalance, cộng thời gian lấy dữ liệu. Mỗi client rebalance tạo lệnh quan sát riêng nên chỉ mở khi đang demo. WebSocket sales đọc cache tiến trình cho các phiên bắt đầu qua API. Sau khi khởi động lại API hãy đọc kết quả cũ qua REST.

## 9I · Nghiệm thu

Chạy lại trong Terminal B sau khi đã khôi phục các service.

```bash
export COMPOSE_PROJECT_NAME=nt132-kafka-test-4b STACK_ENV=.env.test4b
bash scripts/verify.sh
bash dashboard/backend/run.sh verify
git status --short
```

Ghi nhận bằng chứng cho từng phần: danh sách dịch vụ, sản phẩm và version, kết quả Flash Sale, assignment trước và sau, mốc offset UC04, ba đơn UC05, một bản tin WebSocket. 12 test offline không thay thế các kiểm thử thực tế này. Ctrl+C trong Terminal A để dừng API sau khi các phiên kết thúc.

- 409 thường do dùng lại mã hoặc version cũ. Không phát lặp đơn để xử lý timeout.
- 422 cần kiểm tra định dạng tham số. Mã phiên UC04, UC05 và case dùng 1–12 chữ thường hoặc số.
- 502 hoặc 504 cần kiểm tra trạng thái và log của các CLI gốc. Nếu uc02 thiếu image, kiểm tra APP_IMAGE và build image inventory theo tài liệu dự án. Không xóa volume.
- 403 từ trang khác là giới hạn cùng nguồn. Chưa mở CORS cho React. Bản này dành cho lab cá nhân. Không có xác thực, chưa dùng để cung cấp dịch vụ qua mạng.
