"""Event contract constants shared by pure-Python validation and Spark jobs."""

EVENT_TYPES = (
    "page_view",
    "product_view",
    "cart_add",
    "order_created",
    "payment_captured",
    "refund_issued",
    "shipment_created",
)
ORDER_EVENTS = ("order_created", "payment_captured", "refund_issued", "shipment_created")
PRODUCT_EVENTS = ("product_view", "cart_add")
SESSION_EVENTS = ("page_view", "product_view", "cart_add", "order_created")
AMOUNT_EVENTS = ("payment_captured", "refund_issued")
SUPPORTED_SCHEMA_VERSIONS = (1, 2)
DEFAULT_CHANNEL = "unspecified"
