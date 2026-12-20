"""Run python -m scripts.seed_demo_products in the Inventory container."""
import sys

from services.inventory.database import get_connection
from services.inventory.product_service import create_product


PRODUCTS = (
    ("P01", "Tai nghe Bluetooth", 100),
    ("P02", "Bàn phím cơ", 50),
    ("P03", "Chuột không dây", 200),
    ("P04", "Laptop Gaming", 80),
    ("P05", "Điện thoại thông minh", 150),
    ("P06", "Màn hình máy tính", 120),
    ("P07", "Loa Bluetooth", 300),
    ("P08", "Đồng hồ thông minh", 250),
    ("P09", "Sạc dự phòng", 500),
    ("P10", "USB 64GB", 1000),
)


def seed(conn):
    with conn.transaction():
        return [(pid, name, create_product(conn, pid, stock, product_name=name) is not None)
                for pid, name, stock in PRODUCTS]


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    with get_connection() as connection:
        for code, label, created in seed(connection):
            print("Đã tạo" if created else "Bỏ qua", code, label)
