import time

from uuid import uuid4
from datetime import datetime, timezone

from app.celery_app_topic import topic_exchange

from app.task_topic import handle_topic_event


# ============================================================
# TOPIC MESSAGE PRODUCER
# ============================================================

def main():

    print("\n" + "=" * 70)

    print("             TOPIC MESSAGE HANDLING")

    print("=" * 70)

    # --------------------------------------------------------
    # 1. MENYIAPKAN DAFTAR EVENT
    # --------------------------------------------------------

    events = [

        {

            "routing_key": "orders.created",

            "event": {

                "event_type": "ORDERS_CREATED",

                "content": "Pesanan baru berhasil dibuat"

            }

        },

        {

            "routing_key": "orders.cancelled",

            "event": {

                "event_type": "ORDERS_CANCELLED",

                "content": "Pesanan berhasil dibatalkan"

            }

        },

        {

            "routing_key": "payments.created",

            "event": {

                "event_type": "PAYMENTS_CREATED",

                "content": "Pembayaran baru berhasil dibuat"

            }

        }

    ]

    published_events = []

    start_time = time.perf_counter()

    # --------------------------------------------------------
    # 2. MENGIRIM PESAN BERDASARKAN ROUTING KEY
    # --------------------------------------------------------

    print("\n[PRODUCER] MENGIRIM PESAN")

    print("-" * 70)

    for index, item in enumerate(events, start=1):

        routing_key = item["routing_key"]

        event = item["event"]

        event["event_id"] = str(uuid4())

        event["published_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        print(f"\nEVENT {index}")

        print("Event ID   :", event["event_id"])

        print("Event Type :", event["event_type"])

        print("Routing Key:", routing_key)

        print("Content    :", event["content"])

        # ----------------------------------------------------
        # 3. MENGIRIM KE TOPIC EXCHANGE
        # ----------------------------------------------------

        result = handle_topic_event.apply_async(

            args=[event],

            exchange=topic_exchange,

            routing_key=routing_key

        )

        published_events.append({

            "event_id": event["event_id"],

            "routing_key": routing_key,

            "task_id": result.id

        })

        print("\n[PRODUCER] Pesan berhasil dipublikasikan")

        print("Task ID:", result.id)

        print("-" * 70)

    # --------------------------------------------------------
    # 4. MENAMPILKAN RINGKASAN
    # --------------------------------------------------------

    total_time = time.perf_counter() - start_time

    print("\n" + "=" * 70)

    print("              PUBLISHING SUMMARY")

    print("=" * 70)

    print("Jumlah Event :", len(published_events))

    print("Exchange     : topic_events")

    print("Broker       : Redis DB 4")

    for index, item in enumerate(
        published_events,
        start=1
    ):

        print(f"\nEvent {index}")

        print("Event ID   :", item["event_id"])

        print("Routing Key:", item["routing_key"])

        print("Task ID    :", item["task_id"])

    print("\nTotal waktu pengiriman:", round(total_time, 3), "detik")

    print("\nPesan berhasil dipublikasikan.")

    print("=" * 70)


# ============================================================
# MAIN PROGRAM
# ============================================================

if __name__ == "__main__":

    main()
