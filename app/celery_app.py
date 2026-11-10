from celery import Celery

# =====================================================
# KONFIGURASI CELERY APPLICATION
# =====================================================

app = Celery(
    "jobqueue",

    # Redis sebagai Message Broker
    broker="redis://127.0.0.1:6379/0",

    # Redis sebagai Result Backend
    backend="redis://127.0.0.1:6379/1",

    # Memuat modul task
    include=["app.tasks"]
)


# =====================================================
# KONFIGURASI TAMBAHAN
# =====================================================

app.conf.update(

    # Format serialisasi pesan
    task_serializer="json",

    # Format serialisasi hasil
    result_serializer="json",

    # Format pesan yang diterima
    accept_content=["json"],

    # Zona waktu
    timezone="Asia/Jakarta",

    # Mengaktifkan pengaturan UTC
    enable_utc=True,

    # Mencatat status STARTED
    task_track_started=True,

    # Masa penyimpanan hasil (detik)
    result_expires=3600,

)


print("[CELERY] Application berhasil diinisialisasi")
