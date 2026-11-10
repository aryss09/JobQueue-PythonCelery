import time

from app.celery_app_wildcard import app


# ============================================================
# WILDCARD MESSAGE HANDLING
# ============================================================

def validate_event(event):

    if not isinstance(event, dict):

        raise ValueError(
            "Event harus berupa dictionary"
        )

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
# WILDCARD SUBSCRIBER TASK
# ============================================================

@app.task(
    bind=True,
    name="app.task_wildcard.handle_wildcard_event",
    ignore_result=True
)
def handle_wildcard_event(self, event):

    # --------------------------------------------------------
    # 1. VALIDASI EVENT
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
    # 3. MENAMPILKAN INFORMASI PESAN
    # --------------------------------------------------------

    print("\n" + "=" * 65)

    print("[WILDCARD SUBSCRIBER]")

    print("=" * 65)

    print("Subscriber  :", subscriber)

    print("Worker      :", worker_name)

    print("Task ID     :", self.request.id)

    print("Event ID    :", event["event_id"])

    print("Event Type  :", event["event_type"])

    print("Exchange    :", exchange)

    print("Routing Key :", routing_key)

    print("Content     :", event["content"])

    # --------------------------------------------------------
    # 4. SIMULASI PEMROSESAN EVENT
    # --------------------------------------------------------

    start_time = time.perf_counter()

    time.sleep(1)

    execution_time = time.perf_counter() - start_time

    # --------------------------------------------------------
    # 5. MENAMPILKAN HASIL
    # --------------------------------------------------------

    print("\n[WILDCARD SUBSCRIBER]")

    print("Pesan berhasil diterima dan diproses")

    print("Subscriber :", subscriber)

    print("Event ID   :", event["event_id"])

    print("Waktu      :", round(execution_time, 3), "detik")

    print("=" * 65)
