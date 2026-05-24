## Шаг 1: Запустить Docker Compose

```bash
docker-compose up -d
```

Поднимаются контейнеры:
- **PostgreSQL** (5432) — БД `trino_lab`, пользователь `postgres` / `postgres`, raw_data из файлов 5–9
- **ClickHouse** (8123, 9000) — пользователь `default` / `clickhouse`, raw_data из файлов 0–4
- **Trino** (8080) — федерирует оба источника

При первом старте `data-prep` копирует и переименовывает CSV файлы, PostgreSQL и ClickHouse загружают свои части данных автоматически.

## Шаг 2: Дождаться готовности

```bash
docker-compose ps
```

Все контейнеры должны быть `healthy`. Trino стартует последним (~30 сек).

## Шаг 3: Проверка исходных данных

```bash
docker exec trino_lab_trino trino --execute "SELECT COUNT(*) FROM clickhouse.default.raw_data"
docker exec trino_lab_trino trino --execute "SELECT COUNT(*) FROM postgresql.public.raw_data"
```

Ожидается: 5000 в каждом источнике.

## Шаг 4: Создание модели снежинка

```bash
docker exec trino_lab_trino trino --catalog clickhouse --schema default -f /etc/trino/01_create_star_schema.sql
```

## Шаг 5: Проверка модели

```bash
docker exec trino_lab_trino trino --execute "
SELECT 'fact_sales' AS t, COUNT(*) AS cnt FROM clickhouse.default.fact_sales
UNION ALL SELECT 'dim_customer', COUNT(*) FROM clickhouse.default.dim_customer
UNION ALL SELECT 'dim_seller', COUNT(*) FROM clickhouse.default.dim_seller
UNION ALL SELECT 'dim_product', COUNT(*) FROM clickhouse.default.dim_product
UNION ALL SELECT 'dim_store', COUNT(*) FROM clickhouse.default.dim_store
UNION ALL SELECT 'dim_supplier', COUNT(*) FROM clickhouse.default.dim_supplier
UNION ALL SELECT 'dim_country', COUNT(*) FROM clickhouse.default.dim_country
UNION ALL SELECT 'dim_category', COUNT(*) FROM clickhouse.default.dim_category
UNION ALL SELECT 'dim_brand', COUNT(*) FROM clickhouse.default.dim_brand"
```

Ожидается: `fact_sales` = 10000.

## Шаг 6: Создание отчётов

```bash
docker exec trino_lab_trino trino --catalog clickhouse --schema default -f /etc/trino/02_create_reports.sql
```

## Шаг 7: Проверка отчётов

```bash
docker exec trino_lab_clickhouse clickhouse-client --password clickhouse -q "SELECT * FROM report_product_sales"
docker exec trino_lab_clickhouse clickhouse-client --password clickhouse -q "SELECT * FROM report_customer_sales"
docker exec trino_lab_clickhouse clickhouse-client --password clickhouse -q "SELECT * FROM report_time_sales ORDER BY sale_year, sale_month"
docker exec trino_lab_clickhouse clickhouse-client --password clickhouse -q "SELECT * FROM report_store_sales"
docker exec trino_lab_clickhouse clickhouse-client --password clickhouse -q "SELECT * FROM report_supplier_sales"
docker exec trino_lab_clickhouse clickhouse-client --password clickhouse -q "SELECT * FROM report_product_quality LIMIT 20"
```

## Шаг 8: Остановка

```bash
docker-compose down
```

Для удаления данных:

```bash
docker-compose down -v
```
