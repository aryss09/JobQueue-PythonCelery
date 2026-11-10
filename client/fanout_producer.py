import json
import time

from uuid import uuid4
from datetime import datetime, timezone

from celery import group

from app.task_fanout import (
    fanout_notification,
    fanout_audit,
    fanout_analytics
)
# ============================================================
# FAN-OUT MESSAGE HANDLING
# PRODUCER
# ============================================================

def main():

    start_time = time.perf_counter()

    print("\n" + "=" * 70)
    print("             FAN-OUT MESSAGE HANDLING")
    print("=" * 70)

    # --------------------------------------------------------
    # 1. MEMBUAT PESAN
    # --------------------------------------------------------

    message = {

        "message_id": str(uuid4()),

        "event": "TRANSACTION_CREATED",

        "content": "Transaksi baru berhasil dilakukan",

        "data": {

            "transaction_id": "TRX-001",

            "amount": 150000,

            "currency": "IDR"

        },

        "published_at": datetime.now(
            timezone.utc
        ).isoformat()

    }

    print("\n[PRODUCER] PESAN DIBUAT")
    print("-" * 70)

    print(json.dumps(message, indent=4, ensure_ascii=False))

    # --------------------------------------------------------
    # 2. MEMBUAT CELERY GROUP
    # --------------------------------------------------------

    print("\n[PRODUCER] MENYIAPKAN FAN-OUT")

    fanout_group = group(

        fanout_notification.s(message).set(
            queue="fanout.notification"
        ),

        fanout_audit.s(message).set(
            queue="fanout.audit"
        ),

        fanout_analytics.s(message).set(
            queue="fanout.analytics"
        )

    )

    # --------------------------------------------------------
    # 3. MENGIRIM PESAN KE REDIS BROKER
    # --------------------------------------------------------

    print("\n[PRODUCER] MENGIRIM PESAN KE REDIS BROKER")

    group_result = fanout_group.apply_async()

    print("[PRODUCER] Pesan berhasil didistribusikan")

    print("Group ID :", group_result.id)

    print("Message ID:", message["message_id"])

    # --------------------------------------------------------
    # 4. MENAMPILKAN DAFTAR SUBSCRIBER
    # --------------------------------------------------------

    print("\n[PRODUCER] DAFTAR SUBSCRIBER")
    print("-" * 70)

    subscribers = [

        "NOTIFICATION SERVICE",

        "AUDIT SERVICE",

        "ANALYTICS SERVICE"

    ]

    for index, result in enumerate(
        group_result.results, start=1
    ):

        print(f"Subscriber : {subscribers[index - 1]}")

        print(f"Task ID    : {result.id}")

        print(f"Status     : {result.status}")

        print("-" * 70)

    # --------------------------------------------------------
    # 5. MENUNGGU HASIL SELURUH SUBSCRIBER
    # --------------------------------------------------------

    print("\n[PRODUCER] MENUNGGU HASIL PEMROSESAN")

    try:

        results = group_result.get(
            timeout=60,
            propagate=False
        )

        # ----------------------------------------------------
        # 6. MENAMPILKAN HASIL MASING-MASING SUBSCRIBER
        # ----------------------------------------------------

        print("\n" + "=" * 70)
        print("                  HASIL FAN-OUT")
        print("=" * 70)

        success_count = 0
        failed_count = 0

        for index, result in enumerate(results, start=1):

            print(f"\nSUBSCRIBER {index}: {subscribers[index - 1]}")

            print("-" * 50)

            if isinstance(result, Exception):

                failed_count += 1

                print("Status : FAILED")

                print("Error  :", result)

            else:

                success_count += 1

                print("Subscriber :", result["subscriber"])

                print("Message ID :", result["message_id"])

                print("Status     :", result["status"])

                print(
                    "Execution  :",
                    result["execution_time"],
                    "detik"
                )

        # ----------------------------------------------------
        # 7. RINGKASAN HASIL
        # ----------------------------------------------------

        total_time = time.perf_counter() - start_time

        print("\n" + "=" * 70)

        print("               RINGKASAN EKSEKUSI")

        print("=" * 70)

        print("Message ID       :", message["message_id"])

        print("Jumlah Subscriber:", len(subscribers))

        print("Task Berhasil    :", success_count)

        print("Task Gagal       :", failed_count)

        print("Total Waktu      :", round(total_time, 3), "detik")

        print(
            "Status Akhir     :",
            "SUCCESS" if failed_count == 0 else "PARTIAL FAILURE"
        )

        print("=" * 70)

    except Exception as error:

        print("\n[PRODUCER] TERJADI KESALAHAN")

        print("Pesan:", error)

        print(
            "\nPeriksa apakah seluruh Worker "
            "sudah berjalan dan mendengarkan antrean yang benar."
        )


# ============================================================
# PROGRAM UTAMA
# ============================================================

if __name__ == "__main__":

    main()
