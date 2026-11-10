import time

from app.celery_app_topic import app


# ============================================================
# TOPIC MESSAGE HANDLING
# ============================================================

def validate_event(event):

    if not isinstance(event, dict):
        raise ValueError("Event harus berupa dictionary")

    required_fields = [
        "event_id",
        "event_type",
        "content"
    ]

    for field in required_fields:

        if field not in event:
            raise ValueError(
                f"Field {field} tidak ditemukan"
            )


# ============================================================
# TOPIC SUBSCRIBER
# ============================================================

@app.task(
    bind=True,
    name="app.task_topic.handle_topic_event",
    ignore_result=True
)
def handle_topic_event(self, event):

    # --------------------------------------------------------
    # 1. VALIDASI PESAN
    # --------------------------------------------------------

    validate_event(event)

    # --------------------------------------------------------
    # 2. MENGAMBIL INFORMASI ROUTING
    # --------------------------------------------------------

    delivery_info = self.request.delivery_info or {}

    routing_key = delivery_info.get(
        "routing_key",
        "unknown"
    )

    exchange = delivery_info.get(
        "exchange",
        "unknown"
    )

    worker_name = self.request.hostname or "unknown"

    subscriber = worker_name.split("@")[0]

    # --------------------------------------------------------
    # 3. MENENTUKAN SUBSCRIBER
    # --------------------------------------------------------

    subscriber_names = {

        "orders_consumer": "ORDERS CONSUMER",

        "created_consumer": "CREATED CONSUMER",

        "all_orders_consumer": "ALL ORDERS CONSUMER"

    }

    subscriber_name = subscriber_names.get(
        subscriber,
        subscriber
    )

    # --------------------------------------------------------
    # 4. MENAMPILKAN PESAN
    # --------------------------------------------------------

    print("\n" + "=" * 65)

    print("[TOPIC SUBSCRIBER]")

    print("=" * 65)

    print("Subscriber  :", subscriber_name)

    print("Worker      :", worker_name)

    print("Task ID     :", self.request.id)

    print("Event ID    :", event["event_id"])

    print("Event Type  :", event["event_type"])

    print("Exchange    :", exchange)

    print("Routing Key :", routing_key)

    print("Content     :", event["content"])

    # --------------------------------------------------------
    # 5. SIMULASI PEMROSESAN
    # --------------------------------------------------------

    start_time = time.perf_counter()

    time.sleep(1)

    execution_time = time.perf_counter() - start_time

    # --------------------------------------------------------
    # 6. HASIL PEMROSESAN
    # --------------------------------------------------------

    print("\n[TOPIC SUBSCRIBER] PESAN BERHASIL DIPROSES")

    print("Subscriber :", subscriber_name)

    print("Event ID   :", event["event_id"])

    print("Waktu      :", round(execution_time, 3), "detik")

    print("=" * 65)

    return {

        "subscriber": subscriber_name,

        "event_id": event["event_id"],

        "routing_key": routing_key,

        "status": "SUCCESS",

        "execution_time": round(execution_time, 3)

    }
