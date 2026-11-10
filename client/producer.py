from app.run_chain import create_task_chain


def main():

    print("=" * 55)
    print("       DEMONSTRASI JOB QUEUE PYTHON CELERY")
    print("=" * 55)

    # Data yang dikirimkan Producer
    raw_data = "Demonstrasi Job Queue menggunakan Python Celery"

    print("\n[PRODUCER] Menyiapkan pekerjaan...")
    print("[PRODUCER] Data:", raw_data)

    # Mengirim rangkaian Task ke Celery
    job = create_task_chain(raw_data)

    print("\n[PRODUCER] Task Chain berhasil dikirim")
    print("Task ID:", job.id)
    print("Status :", job.status)

    # Mengambil hasil akhir Chain
    print("\n[PRODUCER] Menunggu hasil pemrosesan...")

    try:

        hasil = job.get(timeout=60)

        print("\n[PRODUCER] HASIL AKHIR")
        print("-" * 40)

        print("Task ID:", job.id)
        print("Status :", job.status)
        print("Hasil  :", hasil)

    except Exception as error:

        print("\n[PRODUCER] Terjadi kesalahan:")
        print(error)

    print("\n" + "=" * 55)
    print("       DEMONSTRASI SELESAI")
    print("=" * 55)


if __name__ == "__main__":
    main()
