# Apache Iceberg и Data Lake - Теория для дата инженера

## Что такое Data Lake?

### Определение
**Data Lake (Озеро данных)** - это централизованное хранилище, которое позволяет хранить структурированные, полуструктурированные и неструктурированные данные в их исходном формате в любом масштабе.

### Инженерное объяснение
Data Lake - это архитектурный паттерн для хранения больших объемов данных. В отличие от Data Warehouse (который требует схему перед загрузкой - Schema-on-Write), Data Lake использует подход **Schema-on-Read** - данные загружаются как есть, а схема применяется при чтении.

### Ключевые характеристики Data Lake:

1. **Хранение в исходном формате**
   - CSV, JSON, Parquet, Avro, ORC и т.д.
   - Не требуется трансформация при загрузке

2. **Масштабируемость**
   - Хранилище на базе HDFS, S3, Azure Data Lake, GCS
   - Может хранить петабайты данных

3. **Гибкость схемы**
   - Schema-on-Read (схема при чтении)
   - Можно хранить данные без строгой схемы

4. **Разнообразие данных**
   - Структурированные (таблицы)
   - Полуструктурированные (JSON, XML)
   - Неструктурированные (логи, изображения, видео)

### Архитектура Data Lake:

```
┌─────────────────────────────────────────┐
│         Data Lake (S3/HDFS)             │
├─────────────────────────────────────────┤
│  Raw Zone (сырые данные)                │
│  ├── logs/                               │
│  ├── events/                             │
│  └── external_sources/                   │
├─────────────────────────────────────────┤
│  Staging Zone (очищенные данные)        │
│  ├── cleaned/                            │
│  └── validated/                          │
├─────────────────────────────────────────┤
│  Curated Zone (готовые для аналитики)   │
│  ├── fact_tables/                        │
│  └── dimension_tables/                   │
└─────────────────────────────────────────┘
```

### Data Lake vs Data Warehouse:

| Характеристика | Data Lake | Data Warehouse |
|---------------|-----------|----------------|
| **Схема** | Schema-on-Read | Schema-on-Write |
| **Формат данных** | Любой (raw) | Структурированный |
| **Стоимость хранения** | Низкая (объектное хранилище) | Высокая |
| **Гибкость** | Высокая | Низкая |
| **Производительность запросов** | Медленнее | Быстрее |
| **Использование** | Исследования, ML, аналитика | Бизнес-аналитика, отчеты |

### Проблемы классического Data Lake:

1. **Отсутствие ACID транзакций**
   - Нет гарантий атомарности операций
   - Проблемы с конкурентными записями

2. **Проблемы с партиционированием**
   - Hive-style партиционирование (year=2025/month=01/day=15)
   - Сложно изменить схему партиционирования
   - Медленные запросы при неправильном партиционировании

3. **Метаданные в отдельном каталоге**
   - Метаданные хранятся отдельно от данных
   - Проблемы с консистентностью
   - Медленные операции с метаданными

4. **Time Travel отсутствует**
   - Невозможно посмотреть состояние данных на момент времени
   - Нет версионирования

5. **Hidden Partitioning**
   - Пользователь должен знать структуру партиций
   - Ошибки в запросах при неправильном указании партиций

---

## Apache Iceberg - Решение проблем Data Lake

### Что такое Apache Iceberg?

**Apache Iceberg** - это открытая табличная спецификация (table format) для больших аналитических таблиц в Data Lake. Iceberg решает проблемы классических форматов (Hive, Hudi, Delta Lake) и предоставляет ACID транзакции, time travel, schema evolution и скрытое партиционирование.

### Ключевые концепции Iceberg:

#### 1. Table Format (Формат таблицы)
Iceberg - это не движок запросов, а **спецификация формата таблицы**. Таблица Iceberg может быть прочитана разными движками: Spark, Flink, Trino, Presto, Dremio и т.д.

```
┌─────────────────────────────────────────┐
│      Data Lake Storage (S3/HDFS)        │
│                                          │
│  ┌──────────────────────────────────┐  │
│  │   Iceberg Table                  │  │
│  │   ├── data/ (Parquet files)      │  │
│  │   ├── metadata/ (JSON files)      │  │
│  │   └── metadata.json (latest)     │  │
│  └──────────────────────────────────┘  │
└─────────────────────────────────────────┘
         ↑
    Читают разные движки:
    Spark, Flink, Trino, Presto
```

#### 2. Трехуровневая архитектура метаданных

```
┌─────────────────────────────────────────┐
│  Catalog (Hive Metastore, AWS Glue)     │
│  └── Указывает на latest metadata.json  │
└─────────────────────────────────────────┘
         ↓
┌─────────────────────────────────────────┐
│  Metadata Files (JSON)                  │
│  ├── metadata.json (latest)             │
│  ├── manifest-list.json                 │
│  └── snapshots (версии таблицы)         │
└─────────────────────────────────────────┘
         ↓
┌─────────────────────────────────────────┐
│  Manifest Files (Avro)                   │
│  ├── manifest-1.avro                    │
│  ├── manifest-2.avro                     │
│  └── (список файлов данных)              │
└─────────────────────────────────────────┐
         ↓
┌─────────────────────────────────────────┐
│  Data Files (Parquet)                    │
│  ├── data-00001.parquet                 │
│  ├── data-00002.parquet                 │
│  └── (фактические данные)                │
└─────────────────────────────────────────┘
```

### Ключевые возможности Iceberg:

#### 1. ACID Транзакции

Iceberg обеспечивает ACID свойства для операций с таблицами:

- **Atomicity**: Операции атомарны - либо все изменения применяются, либо ни одно
- **Consistency**: Таблица всегда в согласованном состоянии
- **Isolation**: Оптимистичная блокировка (optimistic concurrency control)
- **Durability**: Изменения записываются в метаданные

```python
# Пример с PySpark
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .getOrCreate()

# Атомарная операция
spark.sql("""
    INSERT INTO iceberg_db.orders 
    SELECT * FROM staging.orders
""")
# Если операция упадет - ничего не изменится
```

#### 2. Hidden Partitioning (Скрытое партиционирование)

В отличие от Hive, где нужно указывать партиции в запросах, Iceberg скрывает партиционирование от пользователя.

**Hive-style (явное партиционирование):**
```sql
-- Нужно указывать партиции в запросе
SELECT * FROM orders 
WHERE year = 2025 AND month = 01 AND day = 15;

-- Если забыть указать партицию - сканируются все данные!
SELECT * FROM orders WHERE order_date = '2025-01-15';
-- Это медленно, т.к. сканирует все партиции
```

**Iceberg (скрытое партиционирование):**
```sql
-- Просто указываем условие по колонке
SELECT * FROM orders WHERE order_date = '2025-01-15';
-- Iceberg автоматически использует партиционирование
-- Пользователь не знает, как именно партиционирована таблица
```

**Преимущества:**
- Можно изменить схему партиционирования без перезаписи данных
- Запросы не зависят от структуры партиций
- Автоматическая оптимизация запросов

#### 3. Schema Evolution (Эволюция схемы)

Можно изменять схему таблицы без перезаписи данных:

```sql
-- Добавить колонку
ALTER TABLE orders ADD COLUMN discount DECIMAL(10,2);

-- Удалить колонку
ALTER TABLE orders DROP COLUMN old_column;

-- Переименовать колонку
ALTER TABLE orders RENAME COLUMN old_name TO new_name;

-- Изменить тип колонки
ALTER TABLE orders ALTER COLUMN amount TYPE BIGINT;
```

#### 4. Time Travel (Путешествие во времени)

Можно посмотреть состояние таблицы на любой момент времени:

```sql
-- Посмотреть таблицу на момент времени
SELECT * FROM orders 
FOR SYSTEM_TIME AS OF TIMESTAMP '2025-01-15 10:00:00';

-- Посмотреть конкретную версию (snapshot)
SELECT * FROM orders 
FOR VERSION AS OF 12345;

-- Посмотреть историю изменений
SELECT * FROM orders.history;
```

**Использование:**
- Откат к предыдущей версии данных
- Аудит изменений
- Восстановление после ошибок

#### 5. Snapshot Isolation

Каждая операция создает новый snapshot (снимок) таблицы:

```
Snapshot 1 (версия 1)
  └── manifest-list-1.json
      └── manifest-1.avro
          └── data-00001.parquet

Snapshot 2 (версия 2) - после INSERT
  └── manifest-list-2.json
      ├── manifest-1.avro (старые файлы)
      └── manifest-2.avro (новые файлы)
          └── data-00002.parquet

Snapshot 3 (версия 3) - после DELETE
  └── manifest-list-3.json
      └── manifest-3.avro (только актуальные файлы)
```

#### 6. Partition Evolution

Можно изменить схему партиционирования без перезаписи данных:

```sql
-- Изначально партиционирование по дате
CREATE TABLE orders (
    order_id BIGINT,
    order_date DATE,
    amount DECIMAL(10,2)
) USING ICEBERG
PARTITIONED BY (order_date);

-- Позже можно изменить на партиционирование по месяцу
ALTER TABLE orders SET PARTITIONING 
TRANSFORM order_date AS bucket(12); -- по месяцам

-- Старые данные остаются с прежним партиционированием
-- Новые данные используют новую схему
```

---

## Почему Iceberg "выиграл гонку"?

### Сравнение с конкурентами

#### 1. Iceberg vs Hive

**Hive (классический формат):**
- ❌ Нет ACID транзакций
- ❌ Явное партиционирование (нужно указывать в запросах)
- ❌ Медленные операции с метаданными
- ❌ Нет time travel
- ❌ Сложно изменить схему партиционирования

**Iceberg:**
- ✅ ACID транзакции
- ✅ Скрытое партиционирование
- ✅ Быстрые операции с метаданными (файловая структура)
- ✅ Time travel
- ✅ Partition evolution

#### 2. Iceberg vs Delta Lake

**Delta Lake (Databricks):**
- ✅ ACID транзакции
- ✅ Time travel
- ⚠️ Привязан к Spark (хотя есть поддержка других движков)
- ⚠️ Метаданные в JSON (может быть медленнее)
- ⚠️ Меньше гибкости в партиционировании

**Iceberg:**
- ✅ ACID транзакции
- ✅ Time travel
- ✅ Независим от движка (табличная спецификация)
- ✅ Оптимизированная структура метаданных (Avro для manifest)
- ✅ Более гибкое партиционирование (partition evolution)

#### 3. Iceberg vs Apache Hudi

**Hudi:**
- ✅ ACID транзакции
- ⚠️ Более сложная архитектура (Copy-on-Write vs Merge-on-Read)
- ⚠️ Привязан к Hadoop экосистеме
- ⚠️ Меньше поддержки разных движков

**Iceberg:**
- ✅ ACID транзакции
- ✅ Проще архитектура
- ✅ Работает с любым хранилищем (S3, HDFS, GCS, Azure)
- ✅ Широкая поддержка движков

### Ключевые преимущества Iceberg:

#### 1. **Табличная спецификация, а не движок**
- Iceberg - это формат, а не движок
- Можно использовать с Spark, Flink, Trino, Presto, Dremio
- Не привязан к конкретному вендору

#### 2. **Оптимизированная структура метаданных**
- Manifest files в Avro (компактный, быстрый)
- Многоуровневая структура (manifest-list → manifest → data)
- Быстрый поиск нужных файлов

#### 3. **Скрытое партиционирование**
- Пользователь не знает о партициях
- Можно изменить схему партиционирования
- Автоматическая оптимизация запросов

#### 4. **Широкая поддержка экосистемы**
- Поддержка в AWS (Athena, EMR, Glue)
- Поддержка в Google Cloud (BigQuery)
- Поддержка в Azure (Synapse)
- Поддержка в Snowflake, Dremio, Starburst

#### 5. **Производительность**
- Меньше файлов для сканирования (manifest pruning)
- Оптимизация запросов на уровне метаданных
- Column-level statistics в метаданных

#### 6. **Гибкость**
- Schema evolution
- Partition evolution
- Time travel
- Branching (ветвление) - экспериментальная функция

---

## Практические примеры

### Пример 1: Создание таблицы Iceberg

```sql
-- Создание таблицы с партиционированием
CREATE TABLE iceberg_db.orders (
    order_id BIGINT,
    customer_id BIGINT,
    order_date DATE,
    amount DECIMAL(10,2),
    status STRING
) USING ICEBERG
PARTITIONED BY (bucket(10, customer_id), days(order_date))
TBLPROPERTIES (
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd'
);
```

### Пример 2: Загрузка данных

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.iceberg.type", "hive") \
    .getOrCreate()

# Загрузка данных
df = spark.read.parquet("s3://bucket/raw/orders/")

# Атомарная запись в Iceberg
df.write \
    .format("iceberg") \
    .mode("append") \
    .saveAsTable("iceberg_db.orders")
```

### Пример 3: Time Travel

```sql
-- Посмотреть текущее состояние
SELECT COUNT(*) FROM orders;
-- Результат: 1000000

-- Сделать изменения
DELETE FROM orders WHERE status = 'cancelled';
-- Удалено 50000 записей

-- Посмотреть предыдущее состояние
SELECT COUNT(*) FROM orders 
FOR SYSTEM_TIME AS OF TIMESTAMP '2025-01-15 10:00:00';
-- Результат: 1000000 (до удаления)

-- Откатить изменения
CALL iceberg.system.rollback_to_snapshot('iceberg_db.orders', 12345);
```

### Пример 4: Schema Evolution

```sql
-- Изначальная схема
CREATE TABLE products (
    product_id BIGINT,
    name STRING,
    price DECIMAL(10,2)
) USING ICEBERG;

-- Добавить колонку
ALTER TABLE products ADD COLUMN description STRING;

-- Изменить тип
ALTER TABLE products ALTER COLUMN price TYPE DOUBLE;

-- Старые данные остаются доступными
-- Новые данные используют новую схему
```

### Пример 5: Оптимизация таблицы

```sql
-- Компактирование файлов (merge small files)
CALL iceberg.system.rewrite_data_files(
    table => 'iceberg_db.orders',
    strategy => 'binpack'
);

-- Удаление старых snapshots
CALL iceberg.system.expire_snapshots(
    table => 'iceberg_db.orders',
    older_than => TIMESTAMP '2025-01-01 00:00:00'
);
```

---

## Использование в дата инженерии

### Типичный пайплайн с Iceberg:

```
┌─────────────────┐
│  Source Systems │
│  (Kafka, DB)    │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  ETL Process    │
│  (Spark/Flink)  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Iceberg Table  │
│  (Bronze Zone)  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Transformations │
│  (Cleaning)      │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Iceberg Table  │
│  (Silver Zone)  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Aggregations   │
│  (Analytics)     │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Iceberg Table  │
│  (Gold Zone)    │
└─────────────────┘
```

### Преимущества для дата инженера:

1. **Надежность ETL**
   - ACID гарантии при загрузке данных
   - Нет проблем с частичными загрузками

2. **Гибкость схемы**
   - Можно изменять схему без остановки пайплайна
   - Обратная совместимость

3. **Отладка и мониторинг**
   - Time travel для отладки
   - История изменений для аудита

4. **Производительность**
   - Оптимизация запросов через метаданные
   - Меньше сканируемых файлов

---

## Вопросы для собеседования

### "Что такое Data Lake?"
Data Lake - это централизованное хранилище для больших объемов данных в исходном формате. Использует подход Schema-on-Read (схема при чтении), в отличие от Data Warehouse с Schema-on-Write. Хранит структурированные, полуструктурированные и неструктурированные данные.

### "Что такое Apache Iceberg?"
Apache Iceberg - это открытая табличная спецификация для больших аналитических таблиц в Data Lake. Предоставляет ACID транзакции, time travel, schema evolution, скрытое партиционирование. Это формат таблицы, а не движок, поэтому может использоваться с разными движками (Spark, Flink, Trino).

### "Почему Iceberg выиграл гонку?"
1. **Независимость от движка** - табличная спецификация, работает с любым движком
2. **Оптимизированная структура метаданных** - быстрые операции, manifest pruning
3. **Скрытое партиционирование** - можно изменить схему партиций, пользователь не знает о партициях
4. **Широкая поддержка** - AWS, GCP, Azure, Snowflake, Dremio
5. **Производительность** - меньше файлов для сканирования, оптимизация на уровне метаданных
6. **Гибкость** - schema evolution, partition evolution, time travel

### "В чем разница между Iceberg и Delta Lake?"
- **Iceberg**: табличная спецификация, независима от движка, оптимизированная структура метаданных (Avro)
- **Delta Lake**: изначально привязан к Spark (хотя есть поддержка других движков), метаданные в JSON, разработан Databricks

### "Что такое скрытое партиционирование?"
Скрытое партиционирование означает, что пользователь не знает, как партиционирована таблица. В запросах просто указывается условие по колонке, а Iceberg автоматически использует партиционирование. Это позволяет изменить схему партиционирования без перезаписи данных.

### "Как работает Time Travel в Iceberg?"
Каждая операция создает новый snapshot (снимок) таблицы. Можно посмотреть состояние таблицы на любой момент времени через `FOR SYSTEM_TIME AS OF` или конкретную версию через `FOR VERSION AS OF`. Это позволяет откатывать изменения, делать аудит, восстанавливать данные.

---

## Ключевые моменты для собеседования

1. **Data Lake** = хранилище данных в исходном формате, Schema-on-Read
2. **Iceberg** = табличная спецификация, не движок
3. **ACID транзакции** в Data Lake через Iceberg
4. **Скрытое партиционирование** - главное преимущество
5. **Time Travel** - просмотр истории изменений
6. **Schema Evolution** - изменение схемы без перезаписи данных
7. **Независимость от движка** - работает с Spark, Flink, Trino и др.
8. **Оптимизированная структура метаданных** - быстрые запросы

---

## Дополнительные материалы

- **Delta Lake** - альтернатива от Databricks
- **Apache Hudi** - еще одна альтернатива для Data Lake
- **Medallion Architecture** - Bronze/Silver/Gold зоны в Data Lake
- **Lakehouse** - объединение Data Lake и Data Warehouse
- **Apache Spark** - основной движок для работы с Iceberg
- **Trino/Presto** - SQL движки для запросов к Iceberg

