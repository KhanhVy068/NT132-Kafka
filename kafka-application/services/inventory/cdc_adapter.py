
"""Chuyển đổi sự kiện thay đổi dữ liệu từ Debezium thành Event nghiệp vụ của hệ thống.

Các Topic nguồn (Debezium CDC):
  nt132_inventory.public.products
  nt132_inventory.public.reservations

Các Topic đích (Event nghiệp vụ):
  inventory.updated
  inventory.results

Cơ chế truyền sự kiện At-Least-Once:
  - Phải nhận xác nhận gửi thành công từ Kafka trước khi commit Offset nguồn.
  - Event ID được tạo cố định để Consumer nhận diện sự kiện trùng khi xử lý lại.
"""

import json
import logging
import os
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

from confluent_kafka import KafkaException

from common.kafka_client import (
    commit_message,
    create_consumer,
    create_producer,
    serialize_event,
)
from common.event_validation import BIGINT_MAX, INT_MAX, require_text
from config.topics import TOPIC_INVENTORY_RESULTS, TOPIC_INVENTORY_UPDATED

logger = logging.getLogger(__name__)

CDC_PREFIX = os.getenv("CDC_TOPIC_PREFIX", "nt132_inventory")
PRODUCTS_TOPIC = f"{CDC_PREFIX}.public.products"
RESERVATIONS_TOPIC = f"{CDC_PREFIX}.public.reservations"
GROUP_CDC_ADAPTER = os.getenv("GROUP_CDC_ADAPTER", "nt132-cdc-adapter-group")


def event_id_for(kind, identity):
    """Tạo UUID cố định cho cùng một thay đổi nghiệp vụ, kể cả khi xử lý lại hoặc đọc Snapshot."""
    return str(uuid5(NAMESPACE_URL, f"nt132/inventory/{kind}/{identity}"))


def _timestamp(change):
    # source.ts_ms là thời gian sự kiện tại nguồn do Debezium cung cấp.
    # Trong một số trường hợp Snapshot, trường này có thể không tồn tại.
    source = change.get("source") or {}
    ms = source.get("ts_ms") or change.get("ts_ms")

    if ms is not None:
        return datetime.fromtimestamp(
            int(ms) / 1000,
            tz=timezone.utc
        ).isoformat()

    return datetime.now(timezone.utc).isoformat()


def _make_event(kind, identity, event_type, data, change):
    # Tạo Event theo cấu trúc chung mà các Consumer hiện tại sử dụng.
    return {
        "event_id": event_id_for(kind, identity),
        "event_type": event_type,
        "timestamp": _timestamp(change),
        "data": data,
    }


def _check_row_string(value, name, limit):
    # Kiểm tra giá trị chuỗi lấy từ bản ghi PostgreSQL.
    require_text(value, name, limit)
    return value


def convert_change(topic, change):
    """Chuyển đổi một sự kiện CDC thành Event nghiệp vụ.

    Trả về bộ ba (topic_đích, message_key, event).
    Trả về None nếu thay đổi không cần phát Event.

    Phát sinh ValueError nếu sự kiện không hợp lệ hoặc không được hỗ trợ,
    tránh bỏ qua dữ liệu có thể ảnh hưởng đến luồng xử lý nghiệp vụ.
    """

    # Chỉ chấp nhận hai Topic CDC đã cấu hình.
    if topic not in (PRODUCTS_TOPIC, RESERVATIONS_TOPIC):
        raise ValueError(f"Unexpected CDC topic: {topic}")

    if not isinstance(change, dict):
        raise ValueError("CDC change must be a JSON object")

    # Hỗ trợ trường hợp Debezium bọc dữ liệu trong trường payload.
    if "payload" in change and "op" not in change:
        change = change["payload"]

        if not isinstance(change, dict):
            raise ValueError("Debezium payload must be an object")

    # Kiểm tra bảng và Schema nguồn để tránh xử lý nhầm sự kiện.
    source = change.get("source")
    expected = "products" if topic == PRODUCTS_TOPIC else "reservations"

    if (
        not isinstance(source, dict)
        or (source.get("schema"), source.get("table")) != ("public", expected)
    ):
        raise ValueError("CDC source schema/table does not match Kafka topic")

    op = change.get("op")

    # Publication chỉ phát INSERT và UPDATE.
    # Riêng Snapshot ban đầu được Debezium biểu diễn bằng thao tác 'r'.
    if op not in ("r", "c", "u"):
        raise ValueError(f"Unexpected CDC operation: {op!r}")

    after = change.get("after")

    if not isinstance(after, dict):
        raise ValueError("CDC event missing after row")

    # ==========================================================
    # A. XỬ LÝ THAY ĐỔI BẢNG PRODUCTS
    # ==========================================================

    if topic == PRODUCTS_TOPIC:
        product_id = _check_row_string(
            after.get("product_id"),
            "product_id",
            50
        )

        stock = after.get("stock")
        version = after.get("version")

        # Kiểm tra tồn kho phải là số nguyên không âm.
        if type(stock) is not int or not 0 <= stock <= INT_MAX:
            raise ValueError("Invalid products.stock")

        # Kiểm tra phiên bản tồn kho phải hợp lệ.
        if type(version) is not int or not 0 <= version <= BIGINT_MAX:
            raise ValueError("Invalid products.version")

        if op == "u":
            before = change.get("before")

            # Nếu version không đổi, đây không phải một trạng thái tồn kho mới.
            # Không phát StockUpdated cho những UPDATE không liên quan.
            if isinstance(before, dict) and before.get("version") == version:
                return None

        # Chuyển đổi bản ghi products thành Event StockUpdated.
        # Sử dụng product_id làm Kafka Message Key.
        return (
            TOPIC_INVENTORY_UPDATED,
            product_id,
            _make_event(
                "stock",
                f"{product_id}/v{version}",
                "StockUpdated",
                {
                    "product_id": product_id,
                    "stock_after": stock,
                    "version": version,
                },
                change,
            ),
        )

    # ==========================================================
    # B. XỬ LÝ THAY ĐỔI BẢNG RESERVATIONS
    # ==========================================================

    # Không phát lại kết quả giữ hàng từ Snapshot lịch sử.
    # Tránh khiến Payment xử lý lại các đơn hàng đã tồn tại.
    if op == "r":
        return None

    if op == "u":
        # UPDATE chủ yếu phản ánh chuyển trạng thái sang RELEASED.
        # Việc hoàn tồn kho đã được phản ánh qua bảng products.
        # Vì vậy không tạo thêm InventoryResult.
        return None

    order_id = _check_row_string(
        after.get("order_id"),
        "order_id",
        100
    )

    product_id = _check_row_string(
        after.get("product_id"),
        "product_id",
        50
    )

    status = after.get("status")

    # Chỉ chấp nhận hai trạng thái khi Reservation được tạo mới.
    if status not in ("RESERVED", "REJECTED"):
        raise ValueError(
            f"Unexpected initial reservation status: {status!r}"
        )

    # RESERVED: giữ hàng thành công.
    # REJECTED: từ chối đơn hàng do không đáp ứng điều kiện.
    return (
        TOPIC_INVENTORY_RESULTS,
        order_id,
        _make_event(
            "inventory-result",
            order_id,
            "InventoryResult",
            {
                "order_id": order_id,
                "product_id": product_id,
                "success": status == "RESERVED",
            },
            change,
        ),
    )


def publish_confirmed(producer, topic, key, event, timeout=15.0):
    """Gửi Event lên Kafka và chỉ kết thúc khi nhận xác nhận thành công."""

    import time

    result = {
        "done": False,
        "error": None,
    }

    # Callback ghi nhận kết quả Kafka đã nhận hoặc từ chối Message.
    def on_delivery(err, _msg):
        result["done"] = True
        result["error"] = err

    deadline = time.monotonic() + timeout

    # Đưa Message vào hàng đợi của Kafka Producer.
    while True:
        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError(
                "Kafka enqueue timed out; CDC offset not committed"
            )

        try:
            producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=serialize_event(event),
                callback=on_delivery,
            )
            break

        except BufferError:
            # Hàng đợi Producer đầy: đợi ngắn rồi thử gửi lại.
            producer.poll(min(0.1, remaining))

    # Đợi Kafka xác nhận kết quả gửi Message.
    while not result["done"]:
        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError(
                "Kafka delivery unknown; CDC offset not committed"
            )

        producer.poll(min(0.1, remaining))

    # Nếu Kafka báo lỗi, không cho phép commit Offset nguồn.
    if result["error"] is not None:
        raise RuntimeError(
            f"Kafka delivery failed: {result['error']}"
        )


def process_message(consumer, producer, message):
    """Xử lý CDC Event và chỉ commit Offset sau khi gửi Kafka thành công.

    Nếu thay đổi không cần tạo Event nghiệp vụ thì vẫn commit Offset,
    vì sự kiện nguồn đã được xử lý có chủ đích.
    """

    # Kiểm tra lỗi khi nhận Message từ Kafka.
    if message.error():
        raise KafkaException(message.error())

    # Không chấp nhận Tombstone ngoài phạm vi cấu hình hiện tại.
    if message.value() is None:
        raise ValueError(
            "Unexpected CDC tombstone; publication must be insert/update only"
        )

    # Giải mã dữ liệu CDC từ JSON sang Dictionary.
    change = json.loads(
        message.value().decode("utf-8")
    )

    # Chuyển đổi CDC Event thành Event nghiệp vụ.
    converted = convert_change(message.topic(), change)

    if converted is not None:
        topic, key, event = converted

        # Gửi Event và chờ Kafka xác nhận thành công.
        publish_confirmed(producer, topic, key, event)

        logger.info(
            "Delivered %s id=%s key=%s",
            topic,
            event["event_id"],
            key,
        )

    # Chỉ commit Offset sau khi xử lý an toàn.
    commit_message(consumer, message)

    return converted


def run():
    """Khởi chạy CDC Adapter và liên tục xử lý hai Topic nguồn."""

    consumer = create_consumer(
        GROUP_CDC_ADAPTER,
        config_overrides={
            # Tắt tự động commit Offset.
            "enable.auto.commit": False,

            # Tắt tự động lưu Offset để chủ động xác nhận từng Message.
            "enable.auto.offset.store": False,

            # Đọc từ đầu nếu Consumer Group chưa có Offset.
            "auto.offset.reset": "earliest",

            # Không cho phép Kafka tự tạo Topic khi cấu hình sai.
            "allow.auto.create.topics": False,

            # Chỉ đọc các Message đã được commit trong Kafka Transaction.
            "isolation.level": "read_committed",
        },
    )

    producer = create_producer()

    try:
        # Đăng ký nhận hai Topic CDC từ Debezium.
        consumer.subscribe([
            PRODUCTS_TOPIC,
            RESERVATIONS_TOPIC,
        ])

        logger.info(
            "Listening to CDC topics: %s, %s",
            PRODUCTS_TOPIC,
            RESERVATIONS_TOPIC,
        )

        # Vòng lặp liên tục nhận và xử lý CDC Event.
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue

            process_message(consumer, producer, message)

    finally:
        # Đóng Consumer và hoàn tất các Message còn chờ trong Producer.
        consumer.close()

        pending = producer.flush(5.0)

        if pending:
            logger.warning(
                "%s Kafka deliveries pending on shutdown",
                pending,
            )


def main():
    """Thiết lập Logging và bắt đầu chạy CDC Adapter."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    try:
        run()

    except KeyboardInterrupt:
        logger.info("CDC Adapter stopped")

    except Exception:
        # Khi xảy ra lỗi, dừng Adapter để không bỏ qua Event chưa xử lý.
        # Offset của Event lỗi không được commit trong process_message().
        logger.exception(
            "CDC Adapter stopped; failed message offset remains uncommitted"
        )
        raise


if __name__ == "__main__":
    main()
