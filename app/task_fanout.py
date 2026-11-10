import time

from app.celery_app_fanout import app


# ============================================================
# FAN-OUT MESSAGE HANDLING
# ============================================================

def validate_message(message):

    """
    Memvalidasi struktur pesan yang diterima Subscriber.
    """

    if not isinstance(message, dict):
        raise ValueError("Pesan harus berupa dictionary")

    required_fields = [
        "message_id",
        "event",
        "content"
    ]

    for field in required_fields:
        if field not in message:
            raise ValueError(
                f"Field {field} tidak ditemukan"
            )

    return True


# ============================================================
# SUBSCRIBER 1: NOTIFICATION SERVICE
# QUEUE: fanout.notification
# ============================================================

@app.task(
    bind=True,
    name="app.task_fanout.fanout_notification",
    queue="fanout.notification"
)
def fanout_notification(self, message):

    validate_message(message)

    print("\n" + "=" * 55)
    print("[NOTIFICATION SERVICE]")
    print("=" * 55)

    print("Worker     :", self.request.hostname)
    print("Task ID    :", self.request.id)
    print("Message ID :", message["message_id"])
    print("Event      :", message["event"])
    print("Content    :", message["content"])

    start_time = time.perf_counter()

    # Simulasi pengiriman notifikasi
    time.sleep(2)

    result = {
        "subscriber": "NOTIFICATION",
        "message_id": message["message_id"],
        "status": "notification_sent",
        "execution_time": round(
            time.perf_counter() - start_time, 3
        )
    }

    print("[NOTIFICATION] Notifikasi berhasil dikirim")

    return result


# ============================================================
# SUBSCRIBER 2: AUDIT SERVICE
# QUEUE: fanout.audit
# ============================================================

@app.task(
    bind=True,
    name="app.task_fanout.fanout_audit",
    queue="fanout.audit"
)
def fanout_audit(self, message):

    validate_message(message)

    print("\n" + "=" * 55)
    print("[AUDIT SERVICE]")
    print("=" * 55)

    print("Worker     :", self.request.hostname)
    print("Task ID    :", self.request.id)
    print("Message ID :", message["message_id"])
    print("Event      :", message["event"])
    print("Content    :", message["content"])

    start_time = time.perf_counter()

    # Simulasi pencatatan aktivitas
    time.sleep(3)

    result = {
        "subscriber": "AUDIT",
        "message_id": message["message_id"],
        "status": "audit_recorded",
        "execution_time": round(
            time.perf_counter() - start_time, 3
        )
    }

    print("[AUDIT] Aktivitas berhasil dicatat")

    return result


# ============================================================
# SUBSCRIBER 3: ANALYTICS SERVICE
# QUEUE: fanout.analytics
# ============================================================

@app.task(
    bind=True,
    name="app.task_fanout.fanout_analytics",
    queue="fanout.analytics"
)
def fanout_analytics(self, message):

    validate_message(message)

    print("\n" + "=" * 55)
    print("[ANALYTICS SERVICE]")
    print("=" * 55)

    print("Worker     :", self.request.hostname)
    print("Task ID    :", self.request.id)
    print("Message ID :", message["message_id"])
    print("Event      :", message["event"])
    print("Content    :", message["content"])

    start_time = time.perf_counter()

    # Simulasi pembaruan data analitik
    time.sleep(4)

    result = {
        "subscriber": "ANALYTICS",
        "message_id": message["message_id"],
        "status": "analytics_updated",
        "execution_time": round(
            time.perf_counter() - start_time, 3
        )
    }

    print("[ANALYTICS] Data analitik berhasil diperbarui")

    return result
