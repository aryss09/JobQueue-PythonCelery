from celery import Celery
from kombu import Exchange, Queue


# ============================================================
# CELERY APPLICATION: WILDCARD
# ============================================================

wildcard_exchange = Exchange(
    name="wildcard_events",
    type="topic",
    durable=True
)


# ============================================================
# DEFINISI QUEUE DAN WILDCARD BINDING
# ============================================================

wildcard_queues = (

    # Queue 1: Tepat satu kata setelah orders
    Queue(
        "wildcard.orders_one",
        exchange=wildcard_exchange,
        routing_key="orders.*",
        durable=True
    ),

    # Queue 2: Semua subkategori orders
    Queue(
        "wildcard.orders_all",
        exchange=wildcard_exchange,
        routing_key="orders.#",
        durable=True
    ),

    # Queue 3: Semua event dengan akhiran created
    Queue(
        "wildcard.created",
        exchange=wildcard_exchange,
        routing_key="*.created",
        durable=True
    ),

    # Queue 4: Menerima semua routing key
    Queue(
        "wildcard.all",
        exchange=wildcard_exchange,
        routing_key="#",
        durable=True
    )

)


# ============================================================
# INISIALISASI CELERY
# ============================================================

app = Celery(

    "jobqueue_wildcard",

    broker="redis://127.0.0.1:6379/6",

    backend="redis://127.0.0.1:6379/7",

    include=[
        "app.task_wildcard"
    ]

)


# ============================================================
# KONFIGURASI CELERY
# ============================================================

app.conf.update(

    task_queues=wildcard_queues,

    task_default_queue="wildcard.all",

    task_default_exchange="wildcard_events",

    task_default_exchange_type="topic",

    task_serializer="json",

    result_serializer="json",

    accept_content=["json"],

    timezone="Asia/Jakarta",

    enable_utc=True,

    task_track_started=False,

    task_ignore_result=True,

    result_expires=3600,

    worker_prefetch_multiplier=1,

    broker_connection_retry_on_startup=True,

    task_create_missing_queues=False

)


# ============================================================
# INFORMASI APPLICATION
# ============================================================

print("[CELERY WILDCARD] Application berhasil diinisialisasi")

print("[CELERY WILDCARD] Exchange : wildcard_events")

print("[CELERY WILDCARD] Broker   : Redis DB 6")

print("[CELERY WILDCARD] Backend  : Redis DB 7")
