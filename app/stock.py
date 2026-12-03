from dataclasses import dataclass

DEFAULT_ZONE_CAPACITY = 1_000_000


class OldEvent(Exception):
    pass


def read_id(record, field):
    field_id = record.get(field)
    if not isinstance(field_id, str) or not field_id.strip():
        raise ValueError(f"{field} is required")
    return field_id


def read_quantity(record, minimum=1):
    quantity = record.get("quantity")
    if type(quantity) is not int or quantity < minimum:
        raise ValueError(f"quantity must be at least {minimum}")
    return quantity


@dataclass
class Balance:
    available: int = 0
    reserved: int = 0
    supplier_id: str | None = None
    added_available: int = 0
    added_reserved: int = 0

    def add(self, available, reserved=0):
        self.available += available
        self.reserved += reserved
        if self.available < 0 or self.reserved < 0:
            raise ValueError("insufficient stock")
        self.added_available += available
        self.added_reserved += reserved


class StockUpdate:
    def __init__(self, database, timestamp):
        if type(timestamp) is not int or timestamp < 0:
            raise ValueError("invalid timestamp")
        self.database = database
        self.timestamp = timestamp
        self.balances = {}
        self.rows = []

    def get_balance(self, product_id, zone_id):
        key = (product_id, zone_id)
        if key not in self.balances:
            balance = Balance()
            saved = self.database.read_row("inventory_by_product_zone", product_id=product_id, zone_id=zone_id)
            if saved:
                if saved.last_event >= self.timestamp:
                    raise OldEvent
                balance = Balance(saved.available, saved.reserved, saved.supplier_id)
            self.balances[key] = balance
        return self.balances[key]

    def update_product(self, event):
        event_type = event["event_type"]
        product_id = read_id(event, "product_id")
        zone_id = read_id(event, "zone_id")
        minimum = 0 if event_type == "INVENTORY_COUNTED" else 1
        quantity = read_quantity(event, minimum)
        balance = self.get_balance(product_id, zone_id)

        if event_type == "PRODUCT_RECEIVED":
            balance.add(quantity)
            balance.supplier_id = event.get("supplier_id")
        elif event_type == "PRODUCT_SHIPPED":
            balance.add(-quantity)
        elif event_type == "PRODUCT_MOVED":
            to_zone = read_id(event, "to_zone")
            if zone_id == to_zone:
                raise ValueError("zones must differ")
            balance.add(-quantity)
            self.get_balance(product_id, to_zone).add(quantity)
        elif event_type == "PRODUCT_RESERVED":
            balance.add(-quantity, quantity)
        elif event_type == "PRODUCT_RELEASED":
            balance.add(quantity, -quantity)
        elif event_type == "INVENTORY_COUNTED":
            balance.add(quantity - balance.available)
        else:
            raise ValueError("unknown event type")

    def update_order(self, event):
        order_id = read_id(event, "order_id")
        saved_order = self.database.read_row("orders", order_id=order_id)
        if saved_order and saved_order.last_event >= self.timestamp:
            raise OldEvent

        if event["event_type"] == "ORDER_CREATED":
            if saved_order or not event.get("items"):
                raise ValueError("order already exists or items are empty")
            order_items = []
            for item in event["items"]:
                product_id = read_id(item, "product_id")
                zone_id = read_id(item, "zone_id")
                quantity = read_quantity(item)
                self.get_balance(product_id, zone_id).add(-quantity, quantity)
                order_items.append((product_id, zone_id, quantity))
            order_status = "CREATED"
        else:
            if not saved_order or saved_order.status != "CREATED":
                raise ValueError("order is not open")
            order_items = saved_order.items
            for product_id, zone_id, quantity in order_items:
                self.get_balance(product_id, zone_id).add(0, -quantity)
            order_status = "COMPLETED"
        order = dict(order_id=order_id, status=order_status, items=order_items, last_event=self.timestamp)
        self.rows.append(("orders", order))

    def stock_rows(self):
        product_totals = {}
        zone_totals = {}
        for (product_id, zone_id), balance in self.balances.items():
            stock = dict(product_id=product_id, zone_id=zone_id, available=balance.available,
                         reserved=balance.reserved, supplier_id=balance.supplier_id)
            self.rows.append(("inventory_by_zone", stock))
            self.rows.append(("inventory_by_product_zone", dict(stock, last_event=self.timestamp)))

            if product_id not in product_totals:
                saved = self.database.read_row("inventory_by_product", product_id=product_id)
                product_totals[product_id] = dict(product_id=product_id,
                                                  total_available=saved.total_available if saved else 0,
                                                  total_reserved=saved.total_reserved if saved else 0)
            product_totals[product_id]["total_available"] += balance.added_available
            product_totals[product_id]["total_reserved"] += balance.added_reserved

            if zone_id not in zone_totals:
                saved = self.database.read_row("zones", zone_id=zone_id)
                zone_totals[zone_id] = dict(zone_id=zone_id, used=saved.used if saved else 0,
                                           capacity=saved.capacity if saved else DEFAULT_ZONE_CAPACITY)
            zone_totals[zone_id]["used"] += balance.added_available + balance.added_reserved

        for total in product_totals.values():
            self.rows.append(("inventory_by_product", total))
        for zone in zone_totals.values():
            if zone["used"] > zone["capacity"]:
                raise ValueError("zone capacity exceeded")
            self.rows.append(("zones", zone))
        return self.rows
