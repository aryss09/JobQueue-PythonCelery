from celery import Celery
from kombu import Exchange, Queue


# ============================================================
# CELERY APPLICATION: TOPIC
# ============================================================

# Membuat Topic Exchange
topic_exchange = Exchange(
    name="topic_events",
    type="topic",
    durable=True
)


# ============================================================
# DEFINISI QUEUE DAN BINDING KEY
# ============================================================

topic_queues = (

    # Queue 1: Menerima seluruh aktivitas orders
    Queue(
        name="topic.orders",
        exchange=topic_exchange,
        routing_key="orders.*",
        durable=True
    ),

    # Queue 2: Menerima seluruh event created
    Queue(
        name="topic.created",
        exchange=topic_exchange,
        routing_key="*.created",
        durable=True
    ),

    # Queue 3: Menerima seluruh aktivitas orders
    # termasuk subkategori yang lebih dalam
    Queue(
        name="topic.all_orders",
        exchange=topic_exchange,
        routing_key="orders.#",
        durable=True
    )

)


# ============================================================
# INISIALISASI CELERY
# ============================================================

app = Celery(

    "jobqueue_topic",

    # Redis Database 4 sebagai Broker
    broker="redis://127.0.0.1:6379/4",

    # Redis Database 5 sebagai Result Backend
    backend="redis://127.0.0.1:6379/5",

    # Modul Task Topic
    include=[
        "app.task_topic"
    ]

)


# ============================================================
# KONFIGURASI CELERY
# ============================================================

app.conf.update(

    # Registrasi Queue
    task_queues=topic_queues,

    # Queue default
    task_default_queue="topic.orders",

    # Konfigurasi Exchange
    task_default_exchange="topic_events",

    task_default_exchange_type="topic",

    task_default_routing_key="orders.created",

    # Serialisasi
    task_serializer="json",

    result_serializer="json",

    accept_content=["json"],

    # Zona waktu
    timezone="Asia/Jakarta",

    enable_utc=True,

    # Tracking
    task_track_started=True,

    result_expires=3600,

    # Worker
    worker_prefetch_multiplier=1,

    # Koneksi Redis
    broker_connection_retry_on_startup=True,

    # Hanya menggunakan Queue yang telah didefinisikan
    task_create_missing_queues=False

)


print("[CELERY TOPIC] Application berhasil diinisialisasi")
print("[CELERY TOPIC] Exchange : topic_events")
print("[CELERY TOPIC] Broker   : Redis DB 4")
print("[CELERY TOPIC] Backend  : Redis DB 5")
