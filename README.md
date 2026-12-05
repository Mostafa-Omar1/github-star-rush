# GitHub Star Rush and Bot Share

Real-time pipeline over public GitHub events.

```
GitHub events API -> NiFi (dedup + filter) -> Kafka: github-stars -> Spark Structured Streaming -> Console
```

## الملفات

| الملف | وظيفته |
|---|---|
| `docker-compose.yml` | تشغيل Kafka وNiFi |
| `nifi/build_flow.py` | بناء الفلو في NiFi أوتوماتيك |
| `nifi/flow-definition.json` | تعريف الفلو |
| `spark/star_rush.py` | حساب الـ stars ونسبة البوتات |
| `run_spark.sh` | تشغيل Spark (Mac) |
| `tests/sample_events.json` | عينة معروفة للاختبار |
| `fallback/sample_events.json` | نفس العينة، NiFi بيقراها من غير إنترنت |

## المتطلبات
Docker Desktop وPython 3 وJava 21.

## التشغيل

١. شغّل NiFi وKafka:

```bash
docker compose up -d
```

٢. اعمل الـ topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic github-stars --bootstrap-server localhost:9092
```

٣. استنى http://localhost:8080/nifi يفتح، وابني الفلو مرة واحدة:

```bash
python3 nifi/build_flow.py
```

٤. في NiFi: اعمل Disable لـ `Poll GitHub events` (عشان تجرّب بالعينة)، وبعدين Start للـ process group.

٥. سطّب PySpark مرة واحدة:

```bash
python3 -m venv .venv && .venv/bin/pip install pyspark==4.0.1
```

٦. شغّل Spark:

```bash
./run_spark.sh
```

`run_spark.sh` بيفترض Java 21 من Homebrew. لو مكانها مختلف، ظبّط `JAVA_HOME` قبل التشغيل.

## النتيجة المتوقعة بالعينة
`demo/alpha = 2` و`demo/beta = 1` و`bot_share_pct = 40.0`

## الإيقاف

```bash
docker compose stop
```

## الفلترة
- منع تكرار الأحداث بـ `event_id`.
- حذف `DeleteEvent` والأحداث اللي ناقصها `id` أو `repo`.
- تعليم `WatchEvent` كـ star، والحسابات اللي بتنتهي بـ `[bot]` كبوت.
- اسم المستخدم ما بيتبعتش لـ Kafka.
