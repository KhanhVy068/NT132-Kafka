# NT132 — Thực hành Frontend 10A–10H

Gói bổ sung này cần repository đã chạy được 9G.1–9G.3. Nó không chứa .env, mã nguồn Backend hay database. Tất cả lệnh chạy từ kafka-application trong Git Bash. Cần giữ dashboard/backend cùng thư mục .venv hiện có. Bản build dist đã kèm theo, chỉ cần Node.js khi chỉnh mã nguồn.

## 10A · Chạy Dashboard

1. Giải nén vào thư mục tạm. Chép dashboard/frontend vào kafka-application/dashboard/. Nếu frontend đã có sẵn, sao lưu trước khi gộp. Không thay thế toàn bộ dashboard.
2. Chờ kết thúc các phiên Flash Sale. Dừng Uvicorn cũ bằng Ctrl+C, giữ nguyên Docker. Không chạy đồng thời hai Backend cùng cổng.
3. Chạy trong Terminal A.

```bash
cd /e/UIT/QTM-NT132/NT132-Kafka/kafka-application
export COMPOSE_PROJECT_NAME=nt132-kafka-test-4b STACK_ENV=.env.test4b
ls dashboard/frontend/dist/index.html
bash scripts/verify.sh
bash dashboard/frontend/run.sh
```

Nếu stack đang dừng, chạy bash scripts/start.sh sau khi export. Mở tab mới và gõ http://127.0.0.1:18001/ui/ trực tiếp vào thanh địa chỉ. Nếu bấm link ngoài gặp 403, dùng tab trống và gõ lại. /docs vẫn mở Swagger. API và frontend cùng origin nên không cần mở CORS. run.sh dùng serve.py để mount dist vào FastAPI giai đoạn 9. Không cần sửa main.py. Chỉ chạy trên máy lab vì các lệnh tương tác trực tiếp với Docker và dữ liệu.

## 10B · Tổng quan và dịch vụ

Đối chiếu danh sách với docker ps -a. Kiểm tra nhãn LIVE khi có WebSocket, REST khi đang dùng truy vấn dự phòng. Chỉ thử Dừng → xác nhận → Bật notification-1. Đợi container trở lại running, rồi kiểm tra Consumer Group bằng scripts/verify.sh. Tác vụ init có thể đã kết thúc bình thường. Đừng dừng broker hay database trong lúc demo.

## 10C · Sản phẩm

Tạo ba mã mới LAB101, LAB102, LAB103 với tồn kho lần lượt 1000, 150 và 200. Ảnh JPG, PNG, WebP tối đa 5 MiB, 16 MP. Tìm LAB, nhấn bút chì để sửa tên và ảnh, nhấn trực tiếp số tồn để sửa tồn kho. Biểu tượng thùng rác là xóa mềm, nhấn khôi phục để dùng lại. Lỗi 409 cần tải lại sản phẩm trước khi chỉnh sửa. Mặc định ẩn một số mã thử nghiệm theo tiền tố, chọn Cả mã test để xem. Tổng tồn tính theo nhóm sản phẩm đang bán sau khi lọc.

## 10D · Flash Sale

Chọn LAB101, 50 đơn, 1 sản phẩm/đơn, 2 đơn/giây. Bấm Phát đơn, đợi RUNNING rồi Dừng phát. Đợi STOPPED. Mở lịch sử và đối chiếu với GET /api/v1/sales/{rid}/result. Chạy thử 500 đơn, 100 đơn/giây, chờ COMPLETED. Không gửi lại khi vừa nhấn. Biểu đồ dùng snapshots và dữ liệu WebSocket. Lag có thể bằng 0 nếu Consumer xử lý kịp. Kết quả giữ hàng và tồn còn phụ thuộc hoàn hàng. Nút Dừng chỉ dừng phát thêm. Bản ghi trong Kafka vẫn được xử lý.

## 10E · Rebalancing

Chọn Chạy 2 Consumer, đợi STABLE. Kiểm tra cả hai topic riêng. Từ Flash Sale tạo 200 đơn tốc độ 5 đơn/giây, quay lại Rebalancing, dừng inventory-1. Khi ổn định inventory-2 phải nhận P0 và P1. Bật lại inventory-1, chờ phân công lại, xem nhật ký. Đợi phiên bán xong rồi đưa Về 1 nếu ban đầu chỉ có một Consumer. Nếu dừng tất cả, dùng nút Bật hoặc Chạy 2 Consumer. Thao tác giảm số replica có thể gỡ container dư.

## 10F · Event Replay nhiều sản phẩm

UC04 mở ở chế độ **Bình thường**. Chọn một hoặc nhiều sản phẩm còn hàng, nhập số lượng rồi bấm **Đặt hàng**. Mỗi lần đặt tạo phiên mới. Đối chiếu Inventory với Stock View UC04. Dùng danh sách mã phiên ở **Xem lại** để mở phiên cũ.

Để thử lỗi, bấm **Bật lỗi** rồi đặt đơn. Không thay đổi kho của các sản phẩm này từ phiên khác trong lúc khôi phục. **Tắt lỗi** vẫn giữ số liệu sai. Tiếp tục **Chuẩn bị dữ liệu → Reset offset → Replay**. Chỉ group demo của phiên được reset. Sau khi đồng bộ có thể đặt đơn bình thường ngay. Nếu có thay đổi ngoài phiên, kiểm tra nguồn thay đổi trước khi tiếp tục.

## 10G · Phân phối thanh toán nhiều sản phẩm

1. Chọn hai sản phẩm và số lượng khác nhau. Chọn Thành công, Đặt hàng, lưu mã đơn tổng. Đối chiếu Inventory và Notification trên từng đơn con.
2. Dừng notification-1, đợi exited. Chọn Thất bại, tạo đơn khác. Đợi Inventory hoàn hàng, Notification còn WAIT. Bật lại Notification và nhấn Xem lại cùng mã đơn để quan sát xử lý tiếp.
3. Kiểm tra chỉ có một Inventory. Dừng payment-1, tạo đơn thất bại. Chỉ khi đã thấy từng dòng hợp lệ RESERVED mới dừng inventory-1. Bật payment-1, chờ Notification xử lý, Inventory còn WAIT. Bật inventory-1 và Xem lại đến khi RELEASED. Nếu API không cho tạo đơn khi Payment đang dừng, khởi động lại Payment ngay và xem kết quả gốc trước khi thử lại.
4. Thử một dòng vượt tồn của sản phẩm test cùng một dòng hợp lệ. Đối chiếu trạng thái từng dòng vì các đơn con có thể có kết quả khác nhau. Không giả định giỏ hàng là giao dịch nguyên khối.

Các mã phiên, đơn tổng sử dụng gần đây lưu cục bộ trên trình duyệt. Nhập lại mã cũ rồi bấm Xem lại để truy vấn. Không bấm Đặt hàng lần nữa để làm mới. Nếu bảng trống, mở Dữ liệu API và đối chiếu với Swagger. Bản mã multi_orders.py mới chưa được cung cấp, nên chưa xác minh tên trường phản hồi. Khi API đã nhận đơn nhưng chưa hiện mã, tra Network → Response trước khi thử lại. Nếu thiếu dữ liệu, gửi JSON đã bỏ thông tin nhạy cảm của GET phiên/đơn và GET history. Chỉnh getRows và Multi trong src/main.tsx nếu backend trả tên trường khác.

## 10H · Nghiệm thu

Mở F12 → Network → WS. Kiểm tra services trên Tổng quan, sales?run_id=... khi đang phát và rebalance ở trang Rebalancing. Xem Messages, đối chiếu Swagger và kết quả PostgreSQL của UC04/05. Đóng các tab thừa để giảm tần suất observer. Trang CDC ở trạng thái chờ theo kế hoạch ban đầu. Không tạo dữ liệu CDC giả.

Terminal B

```bash
cd /e/UIT/QTM-NT132/NT132-Kafka/kafka-application
export COMPOSE_PROJECT_NAME=nt132-kafka-test-4b STACK_ENV=.env.test4b
bash dashboard/backend/run.sh test
bash dashboard/backend/run.sh verify
bash scripts/verify.sh
git status --short
```

Nếu gián đoạn khi demo, bật lại các container của test-4b đã dừng. Nếu chỉ có một replica và cả ba service đều đã dừng có thể dùng docker start nt132-kafka-test-4b-payment-1 nt132-kafka-test-4b-inventory-1 nt132-kafka-test-4b-notification-1. Không xóa volume hoặc reset offset chính.

## Chỉnh code và build lại

Dùng Node.js 22.12+ hoặc Node 24. src/main.tsx chứa giao diện và hàm API, src/style.css chứa kiểu hiển thị. Biểu đồ Recharts, sơ đồ phân công bằng CSS. Dùng API tại cổng 18001 để chạy thật. Vite dev riêng không có proxy đến Backend.

```bash
cd dashboard/frontend
node -v
npm -v
npm ci
npm run check:api
npm run build
cd ../..
```

check:api cần server đang chạy và chỉ kiểm tra danh sách route. Reload Ctrl+F5 sau khi build. Git giữ source, package-lock.json, run.sh và serve.py. dist và node_modules được ignore nên sau khi clone mới phải chạy npm ci và npm run build. Trở về Backend cũ bằng Ctrl+C rồi bash dashboard/backend/run.sh start.
