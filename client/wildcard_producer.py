import time

from uuid import uuid4

from datetime import datetime, timezone

from app.celery_app_wildcard import wildcard_exchange

from app.task_wildcard import handle_wildcard_event


# ============================================================
# WILDCARD MESSAGE PRODUCER
# ============================================================

def main():

    print("\n" + "=" * 70)

    print("             WILDCARD MESSAGE HANDLING")

    print("=" * 70)

    start_time = time.perf_counter()

    # --------------------------------------------------------
    # 1. MENYIAPKAN EVENT
    # --------------------------------------------------------

    events = [

        {
            "routing_key": "orders.created",

            "event_type": "ORDERS_CREATED",

            "content": "Pesanan baru berhasil dibuat"
        },

        {
            "routing_key": "orders.cancelled",

            "event_type": "ORDERS_CANCELLED",

            "content": "Pesanan berhasil dibatalkan"
        },

        {
            "routing_key": "orders.payment.created",

            "event_type": "ORDER_PAYMENT_CREATED",

            "content": "Pembayaran pesanan berhasil dibuat"
        },

        {
            "routing_key": "payments.created",

            "event_type": "PAYMENTS_CREATED",

            "content": "Pembayaran baru berhasil dibuat"
        },

        {
            "routing_key": "inventory.stock.low",

            "event_type": "INVENTORY_STOCK_LOW",

            "content": "Persediaan barang mencapai batas minimum"
        }

    ]

    published_events = []

    # --------------------------------------------------------
    # 2. MEMPUBLIKASIKAN EVENT
    # --------------------------------------------------------

    print("\n[PRODUCER] MULAI MENGIRIM EVENT")

    print("-" * 70)

    for index, item in enumerate(events, start=1):

        routing_key = item["routing_key"]

        event = {

            "event_id": str(uuid4()),

            "event_type": item["event_type"],

            "content": item["content"],

            "published_at": datetime.now(
                timezone.utc
            ).isoformat()

        }

        print(f"\nEVENT {index}")

        print("Event ID   :", event["event_id"])

        print("Event Type :", event["event_type"])

        print("Routing Key:", routing_key)

        print("Content    :", event["content"])

        # ----------------------------------------------------
        # 3. MENGIRIM KE TOPIC EXCHANGE
        # ----------------------------------------------------

        result = handle_wildcard_event.apply_async(

            args=[event],

            exchange=wildcard_exchange.name,

            routing_key=routing_key

        )

        published_events.append({

            "event_id": event["event_id"],

            "routing_key": routing_key,

            "task_id": result.id

        })

        print("\n[PRODUCER] Event berhasil dipublikasikan")

        print("Task ID:", result.id)

        print("-" * 70)

    # --------------------------------------------------------
    # 4. RINGKASAN PUBLISHING
    # --------------------------------------------------------

    total_time = time.perf_counter() - start_time

    print("\n" + "=" * 70)

    print("               PUBLISHING SUMMARY")

    print("=" * 70)

    print("Exchange      :", "wildcard_events")

    print("Jumlah Event  :", len(published_events))

    print("Broker        :", "Redis DB 6")

    for index, event in enumerate(
        published_events,
        start=1
    ):

        print(f"\nEvent {index}")

        print("Event ID   :", event["event_id"])

        print("Routing Key:", event["routing_key"])

        print("Task ID    :", event["task_id"])

    print("\nTotal waktu pengiriman:", round(total_time, 3), "detik")

    print("\nSeluruh event berhasil dipublikasikan.")

    print("=" * 70)


# ============================================================
# MAIN PROGRAM
# ============================================================

if __name__ == "__main__":

    main()
