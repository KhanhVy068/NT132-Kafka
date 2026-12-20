"""Product operations for Inventory dict_row connections. CDC owns publishing."""
from common.event_validation import BIGINT_MAX, INT_MAX, InvalidEvent, require_text


class ProductConflict(ValueError):
    """Reload the product before retrying a stale edit."""


_UNSET = object()
_FIELDS = """product_id, COALESCE(product_name, product_id) AS product_name,
             image_url, is_active, stock, version, created_at, updated_at"""


def _stock(value):
    if type(value) is not int or not 0 <= value <= INT_MAX:
        raise InvalidEvent("stock must be a nonnegative PostgreSQL INTEGER")


def _image(value):
    if value is not None:
        require_text(value, "image_url", 2048)


def list_products(conn, *, active_only=False):
    return conn.execute(f"SELECT {_FIELDS} FROM products WHERE (NOT %s OR is_active) "
                        "ORDER BY product_id", (active_only,)).fetchall()


def search_products(conn, query, *, active_only=False):
    """Literal case-insensitive substring search, including % and _."""
    require_text(query, "query", 255)
    return conn.execute(
        f"""SELECT {_FIELDS} FROM products WHERE (NOT %s OR is_active)
            AND (strpos(lower(product_id), lower(%s)) > 0
                 OR strpos(lower(product_name), lower(%s)) > 0)
            ORDER BY product_id""", (active_only, query, query)
    ).fetchall()


def get_product(conn, product_id):
    require_text(product_id, "product_id", 50)
    return conn.execute(f"SELECT {_FIELDS} FROM products WHERE product_id = %s",
                        (product_id,)).fetchone()


def create_product(conn, product_id, stock, *, product_name=None, image_url=None):
    """Return the inserted product or None on duplicate, without updating it."""
    require_text(product_id, "product_id", 50)
    _stock(stock)
    name = product_id if product_name is None else require_text(product_name, "product_name", 255)
    _image(image_url)
    with conn.transaction():
        return conn.execute(
            f"""INSERT INTO products (product_id, stock, product_name, image_url)
                VALUES (%s, %s, %s, %s) ON CONFLICT (product_id) DO NOTHING
                RETURNING {_FIELDS}""", (product_id, stock, name, image_url)
        ).fetchone()


def _edit(conn, product_id, changes, *, version=None, updated_at=None):
    require_text(product_id, "product_id", 50)
    with conn.transaction():
        row = conn.execute(f"SELECT {_FIELDS} FROM products WHERE product_id = %s FOR UPDATE",
                           (product_id,)).fetchone()
        if row is None:
            raise KeyError(product_id)
        if version is not None and row["version"] != version:
            raise ProductConflict("Stock version changed")
        if updated_at is not None and row["updated_at"] != updated_at:
            raise ProductConflict("Product changed")
        if all(row[k] == v for k, v in changes.items()):
            return row
        # Only private callers supply column names. All values are bound.
        fields = [f"{key} = %s" for key in changes]
        if "stock" in changes:
            fields.append("version = version + 1")
        fields.append("updated_at = clock_timestamp()")
        return conn.execute(
            f"UPDATE products SET {', '.join(fields)} WHERE product_id = %s RETURNING {_FIELDS}",
            (*changes.values(), product_id)
        ).fetchone()


def update_product(conn, product_id, *, expected_updated_at, product_name=_UNSET, image_url=_UNSET):
    """Patch metadata with the timestamp returned by get_product. None clears an image."""
    if expected_updated_at is None:
        raise ValueError("expected_updated_at is required")
    changes = {}
    if product_name is not _UNSET:
        changes["product_name"] = require_text(product_name, "product_name", 255)
    if image_url is not _UNSET:
        _image(image_url)
        changes["image_url"] = image_url
    return _edit(conn, product_id, changes, updated_at=expected_updated_at)


def update_stock(conn, product_id, stock, *, expected_version):
    """Set an absolute stock level only if no reservation or adjustment intervened."""
    _stock(stock)
    if type(expected_version) is not int or not 0 <= expected_version <= BIGINT_MAX:
        raise ValueError("Invalid expected_version")
    return _edit(conn, product_id, {"stock": stock}, version=expected_version)


def deactivate_product(conn, product_id):
    return _edit(conn, product_id, {"is_active": False})


def reactivate_product(conn, product_id):
    return _edit(conn, product_id, {"is_active": True})
