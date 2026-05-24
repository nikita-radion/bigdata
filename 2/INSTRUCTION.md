## Шаг 1: Запустить Docker Compose

```bash
docker-compose up -d --build
```

Поднимаются контейнеры:
- **PostgreSQL** (5432) — БД `etl_lab`, пользователь `postgres` / `postgres`
- **Spark Master** (8080, 7077)
- **Spark Worker**
- **ClickHouse** (8123, 9000) — пользователь `default` / `clickhouse`
- **Cassandra** (9042)
- **Neo4j** (7474, 7687) — пользователь `neo4j` / `neo4jpass`
- **MongoDB** (27017)
- **Valkey** (6379)

При первом старте PostgreSQL автоматически создаёт таблицу `raw_data` и загружает все 10 CSV файлов (10000 строк).

## Шаг 2: Дождаться готовности

```bash
docker-compose ps
```

Убедиться, что все контейнеры в статусе `running` / `healthy`. Cassandra стартует дольше остальных (~30 сек).

## Шаг 3: Запуск Job 1 — ETL в звезду/снежинку (PostgreSQL)

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark-jars/postgresql-42.7.1.jar \
  /opt/spark-apps/etl_to_star_schema.py
```

Результат: в PostgreSQL создаются таблицы `dim_country`, `dim_brand`, `dim_category`, `dim_pet_category`, `dim_pet_type`, `dim_pet_breed`, `dim_material`, `dim_supplier`, `dim_customer`, `dim_seller`, `dim_product`, `dim_store`, `fact_sales`.

## Шаг 4: Проверка Job 1

```bash
docker exec spark_etl_postgres psql -U postgres -d etl_lab -c "
SELECT 'fact_sales' AS t, COUNT(*) FROM fact_sales
UNION ALL SELECT 'dim_customer', COUNT(*) FROM dim_customer
UNION ALL SELECT 'dim_seller', COUNT(*) FROM dim_seller
UNION ALL SELECT 'dim_product', COUNT(*) FROM dim_product
UNION ALL SELECT 'dim_store', COUNT(*) FROM dim_store
UNION ALL SELECT 'dim_supplier', COUNT(*) FROM dim_supplier;"
```

## Шаг 5: Запуск Job 2 — отчёты в ClickHouse (обязательно)

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark-jars/postgresql-42.7.1.jar,/opt/spark-jars/clickhouse-jdbc-0.6.0-patch5-all.jar \
  /opt/spark-apps/etl_to_clickhouse.py
```

## Шаг 6: Запуск Job 3 — отчёты в Cassandra

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark-jars/postgresql-42.7.1.jar \
  /opt/spark-apps/etl_to_cassandra.py
```

## Шаг 7: Запуск Job 4 — отчёты в Neo4j

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark-jars/postgresql-42.7.1.jar \
  /opt/spark-apps/etl_to_neo4j.py
```

## Шаг 8: Запуск Job 5 — отчёты в MongoDB

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark-jars/postgresql-42.7.1.jar \
  /opt/spark-apps/etl_to_mongodb.py
```

## Шаг 9: Запуск Job 6 — отчёты в Valkey

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark-jars/postgresql-42.7.1.jar \
  /opt/spark-apps/etl_to_valkey.py
```

## Шаг 10: Проверка отчётов

ClickHouse:
```bash
docker exec spark_etl_clickhouse clickhouse-client --password clickhouse -q "SHOW TABLES"
docker exec spark_etl_clickhouse clickhouse-client --password clickhouse -q "SELECT * FROM report_top10_products"
docker exec spark_etl_clickhouse clickhouse-client --password clickhouse -q "SELECT * FROM report_sales_monthly ORDER BY sale_year, sale_month"
```

Cassandra:
```bash
docker exec spark_etl_cassandra cqlsh -e "USE reports; DESCRIBE TABLES;"
docker exec spark_etl_cassandra cqlsh -e "SELECT * FROM reports.report_top10_products;"
docker exec spark_etl_cassandra cqlsh -e "SELECT * FROM reports.report_sales_monthly;"
```

Neo4j:
```bash
docker exec spark_etl_neo4j cypher-shell -u neo4j -p neo4jpass "MATCH (n:TopProduct) RETURN n"
docker exec spark_etl_neo4j cypher-shell -u neo4j -p neo4jpass "MATCH (n:MonthlySales) RETURN n ORDER BY n.sale_year, n.sale_month"
```

MongoDB:
```bash
docker exec spark_etl_mongodb mongosh --quiet --eval "db.getSiblingDB('reports').getCollectionNames()"
docker exec spark_etl_mongodb mongosh --quiet --eval "db.getSiblingDB('reports').report_top10_products.find()"
docker exec spark_etl_mongodb mongosh --quiet --eval "db.getSiblingDB('reports').report_sales_monthly.find()"
```

Valkey:
```bash
docker exec spark_etl_valkey valkey-cli KEYS "report_*"
docker exec spark_etl_valkey valkey-cli LRANGE report_top10_products 0 -1
docker exec spark_etl_valkey valkey-cli LRANGE report_sales_monthly 0 -1
```

## Шаг 11: Остановка

```bash
docker-compose down
```

Для полного удаления данных:

```bash
docker-compose down -v
```
