from celery import Celery


# ============================================================
# CELERY APPLICATION: FAN-OUT
# ============================================================

app = Celery(
    "jobqueue_fanout",

    # Redis database 2 sebagai Message Broker
    broker="redis://127.0.0.1:6379/2",

    # Redis database 3 sebagai Result Backend
    backend="redis://127.0.0.1:6379/3",

    # Memuat modul khusus Fan-Out
    include=[
        "app.task_fanout"
    ]
)


# ============================================================
# CELERY CONFIGURATION
# ============================================================

app.conf.update(

    # Format serialisasi pesan
    task_serializer="json",

    # Format serialisasi hasil
    result_serializer="json",

    # Format pesan yang diterima
    accept_content=["json"],

    # Zona waktu
    timezone="Asia/Jakarta",

    # Konfigurasi UTC
    enable_utc=True,

    # Mengaktifkan pencatatan status STARTED
    task_track_started=True,

    # Masa penyimpanan hasil (detik)
    result_expires=3600,

    # Mengatur jumlah prefetch Worker
    worker_prefetch_multiplier=1,

    # Memastikan koneksi Broker dicoba kembali
    broker_connection_retry_on_startup=True,

    # Pengaturan routing Task
    task_routes={

        "app.task_fanout.fanout_notification": {
            "queue": "fanout.notification"
        },

        "app.task_fanout.fanout_audit": {
            "queue": "fanout.audit"
        },

        "app.task_fanout.fanout_analytics": {
            "queue": "fanout.analytics"
        }

    }

)


# ============================================================
# APPLICATION INFORMATION
# ============================================================

print("[CELERY FAN-OUT] Application berhasil diinisialisasi")

print("[CELERY FAN-OUT] Broker  : Redis DB 2")

print("[CELERY FAN-OUT] Backend : Redis DB 3")
