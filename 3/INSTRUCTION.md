## Шаг 1: Запустить Docker Compose

```bash
docker-compose up -d --build
```

Поднимаются контейнеры:
- **PostgreSQL** (5432) — БД `flink_lab`, пользователь `postgres` / `postgres`
- **Kafka** (9092) — KRaft mode, топик `raw_sales`
- **Flink JobManager** (8081) — веб-интерфейс
- **Flink TaskManager**
- **Producer** — читает CSV, отправляет JSON в Kafka
- **Flink Job** — отправляет джобу на кластер Flink

При первом старте PostgreSQL создаёт таблицы звезды из `init/init.sql`.

## Шаг 2: Дождаться готовности

```bash
docker-compose ps
docker-compose logs -f producer
```

Producer завершится с сообщением `Sent 10000 messages to topic 'raw_sales'`.

## Шаг 3: Проверка статуса Flink Job

Открыть http://localhost:8081 — джоба должна быть в статусе RUNNING.

Или через CLI:

```bash
docker exec flink_lab_jobmanager /opt/flink/bin/flink list --running --jobmanager jobmanager:8081
```

## Шаг 4: Проверка данных в PostgreSQL

Подождать 30–60 секунд после запуска, затем:

```bash
docker exec flink_lab_postgres psql -U postgres -d flink_lab -c "
SELECT 'fact_sales' AS t, COUNT(*) FROM fact_sales
UNION ALL SELECT 'dim_customer', COUNT(*) FROM dim_customer
UNION ALL SELECT 'dim_seller', COUNT(*) FROM dim_seller
UNION ALL SELECT 'dim_product', COUNT(*) FROM dim_product
UNION ALL SELECT 'dim_store', COUNT(*) FROM dim_store
UNION ALL SELECT 'dim_supplier', COUNT(*) FROM dim_supplier;"
```

Ожидаемый результат: `fact_sales` ≈ 10000, остальные таблицы — дедуплицированные измерения.

## Шаг 5: Примеры запросов

```bash
docker exec flink_lab_postgres psql -U postgres -d flink_lab -c "
SELECT p.product_name, p.category, SUM(f.sale_total_price) AS revenue
FROM fact_sales f
JOIN dim_product p ON f.product_id = p.product_id
GROUP BY p.product_name, p.category
ORDER BY revenue DESC
LIMIT 10;"
```

## Шаг 6: Остановка

```bash
docker-compose down
```

Для удаления данных:

```bash
docker-compose down -v
```
