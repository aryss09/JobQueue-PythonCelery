from app.run_chain import create_task_chain


def main():

    print("=" * 60)
    print("       MULTIPLE JOB QUEUE DEMONSTRATION")
    print("=" * 60)

    # Data pekerjaan
    data_jobs = [
        "Pekerjaan A untuk pengujian Celery",
        "Pekerjaan B untuk pengujian Redis",
        "Pekerjaan C untuk pengujian Worker",
        "Pekerjaan D untuk pengujian Job Queue"
    ]

    jobs = []

    # ==========================================
    # 1. Mengirim Semua Pekerjaan
    # ==========================================

    print("\n[PRODUCER] Mengirimkan pekerjaan...")

    for index, raw_data in enumerate(data_jobs, start=1):

        job = create_task_chain(raw_data)

        jobs.append((index, job))

        print(f"\nJob {index}")
        print(f"Data   : {raw_data}")
        print(f"Task ID: {job.id}")
        print(f"Status : {job.status}")

    # ==========================================
    # 2. Mengambil Hasil Pekerjaan
    # ==========================================

    print("\n[PRODUCER] Menunggu seluruh pekerjaan selesai...")

    for index, job in jobs:

        try:

            hasil = job.get(timeout=120)

            print("\n[RESULT]")
            print(f"Job    : {index}")
            print(f"Task ID: {job.id}")
            print(f"Status : {job.status}")
            print(f"Hasil  : {hasil}")

        except Exception as error:

            print(f"\n[ERROR] Job {index}")
            print(f"Pesan: {error}")

    print("\n" + "=" * 60)
    print("       MULTIPLE JOB QUEUE SELESAI")
    print("=" * 60)


if __name__ == "__main__":
    main()
