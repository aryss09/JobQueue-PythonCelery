# Job Queue dengan Python Celery

Implementasi sistem Job Queue dan Message Handling
menggunakan Python Celery dan Redis.

## Teknologi

- Ubuntu 24.04.4 LTS
- Python 3.12.3
- Celery 5.7.0
- Redis 7.0.15
- Flower 2.2.0

## Fitur Implementasi

### 1. Job Queue
Implementasi Producer, Redis Broker, Worker,
dan Result Backend.

### 2. Message Handling

- Fan-Out
- Topic
- Wildcard

### 3. Monitoring

Menggunakan Celery Flower untuk memonitor
Worker dan Task.

## Struktur Program

app/
  celery_app.py
  tasks.py
  run_chain.py
  celery_app_fanout.py
  task_fanout.py
  celery_app_topic.py
  task_topic.py
  celery_app_wildcard.py
  task_wildcard.py

client/
  producer.py
  fanout_producer.py
  topic_producer.py
  wildcard_producer.py

## Instalasi

Clone repository:

git clone https://github.com/USERNAME/JobQueue-PythonCelery.git

Masuk direktori:

cd JobQueue-PythonCelery

Buat virtual environment:

python3 -m venv venv

Aktifkan:

source venv/bin/activate

Instal dependensi:

pip install -r requirements.txt

## Redis

Jalankan Redis:

sudo systemctl start redis-server

Periksa:

redis-cli ping

## Menjalankan Fan-Out

celery -A app.celery_app_fanout:app worker \
--loglevel=INFO -Q fanout.notification,fanout.audit,fanout.analytics

## Menjalankan Producer

python -m client.fanout_producer

## Monitoring Flower

celery -A app.celery_app_fanout:app flower \
--port=5555
