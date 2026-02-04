# Физические виды джойнов в Spark - Теория для дата инженера

## Введение

В Spark есть несколько физических стратегий выполнения джойнов. Понимание того, как они работают на executors, критично для оптимизации запросов и производительности.

---

## Архитектура Spark для джойнов

### Основные компоненты:

```
┌─────────────────────────────────────────┐
│         Driver (SparkContext)          │
│  - Планирует выполнение                │
│  - Выбирает стратегию джойна            │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│         Executors (Workers)             │
│  ┌──────────┐  ┌──────────┐            │
│  │ Executor │  │ Executor │            │
│  │ 1        │  │ 2        │            │
│  └──────────┘  └──────────┘            │
│  ┌──────────┐  ┌──────────┐            │
│  │ Executor │  │ Executor │            │
│  │ 3        │  │ 4        │            │
│  └──────────┘  └──────────┘            │
└─────────────────────────────────────────┘
```

### Ключевые концепции:

1. **Partition** - часть данных, обрабатываемая на одном executor
2. **Shuffle** - перемещение данных между executors
3. **Broadcast** - отправка маленькой таблицы на все executors
4. **Hash Table** - структура данных для быстрого поиска

---

## 1. Broadcast Hash Join (BHJ)

### Определение
**Broadcast Hash Join** - это стратегия, при которой маленькая таблица копируется (broadcast) на все executors, и на каждом executor создается hash table для быстрого поиска.

### Как работает на executors:

```
┌─────────────────────────────────────────────────────┐
│              Driver                                 │
│  Решает: малая таблица < spark.sql.autoBroadcast   │
│  JoinThreshold (по умолчанию 10MB)                 │
└──────────────────┬──────────────────────────────────┘
                   │
        ┌──────────┴──────────┐
        │                     │
        ▼                     ▼
┌──────────────┐      ┌──────────────┐
│  Executor 1  │      │  Executor 2  │
│              │      │              │
│ ┌──────────┐ │      │ ┌──────────┐ │
│ │ Small    │ │      │ │ Small    │ │
│ │ Table    │ │      │ │ Table    │ │
│ │ (Hash)   │ │      │ │ (Hash)   │ │
│ └────┬─────┘ │      │ └────┬─────┘ │
│      │       │      │      │       │
│ ┌────▼─────┐ │      │ ┌────▼─────┐ │
│ │ Large    │ │      │ │ Large    │ │
│ │ Table    │ │      │ │ Table    │ │
│ │ Partition│ │      │ │ Partition│ │
│ └──────────┘ │      │ └──────────┘ │
└──────────────┘      └──────────────┘
```

### Процесс выполнения:

#### Шаг 1: Broadcast маленькой таблицы
```python
# Driver определяет, что small_table маленькая
# Отправляет её на все executors

# На каждом executor:
small_table_broadcast = broadcast(small_table)
hash_table = build_hash_table(small_table_broadcast)
```

#### Шаг 2: Join на каждом executor
```python
# На каждом executor:
for row in large_table_partition:
    key = row.join_key
    if key in hash_table:
        # Найдено совпадение
        result.append(join(row, hash_table[key]))
```

### Пример:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("BroadcastJoin").getOrCreate()

# Маленькая таблица (будет broadcast)
dim_customers = spark.createDataFrame([
    (1, "Alice"),
    (2, "Bob"),
    (3, "Charlie")
], ["customer_id", "name"])

# Большая таблица
fact_orders = spark.createDataFrame([
    (1, 100, "2025-01-01"),
    (1, 200, "2025-01-02"),
    (2, 150, "2025-01-01"),
    (3, 300, "2025-01-03")
], ["customer_id", "amount", "order_date"])

# Join (автоматически выберет Broadcast Hash Join)
result = fact_orders.join(
    dim_customers, 
    on="customer_id", 
    how="inner"
)

result.explain()
# == Physical Plan ==
# BroadcastHashJoin ...
```

### Когда используется:

1. **Размер маленькой таблицы < spark.sql.autoBroadcastJoinThreshold** (по умолчанию 10MB)
2. **Можно принудительно включить:**
   ```python
   from pyspark.sql.functions import broadcast
   
   result = large_df.join(
       broadcast(small_df),
       on="key"
   )
   ```

### Преимущества:

- ✅ **Нет shuffle** - данные не перемещаются между executors
- ✅ **Быстро** - hash lookup O(1) в среднем
- ✅ **Параллельно** - каждый executor работает независимо
- ✅ **Меньше сетевого трафика**

### Недостатки:

- ❌ **Ограничение памяти** - маленькая таблица должна помещаться в память каждого executor
- ❌ **Дублирование данных** - копия на каждом executor

### Настройки:

```python
# Увеличить порог для broadcast
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "50MB")

# Отключить broadcast
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
```

---

## 2. Shuffle Hash Join (SHJ)

### Определение
**Shuffle Hash Join** - стратегия, при которой обе таблицы партиционируются по ключу джойна (shuffle), и на каждом executor создается hash table для одной из таблиц.

### Как работает на executors:

```
┌─────────────────────────────────────────────────────┐
│              Driver                                 │
│  Решает использовать Shuffle Hash Join              │
└──────────────────┬──────────────────────────────────┘
                   │
        ┌──────────┴──────────┐
        │                     │
        ▼                     ▼
┌──────────────┐      ┌──────────────┐
│  Executor 1  │      │  Executor 2  │
│              │      │              │
│ ┌──────────┐ │      │ ┌──────────┐ │
│ │ Table A  │ │      │ │ Table A  │ │
│ │ Partition│ │      │ │ Partition│ │
│ │ (Hash)   │ │      │ │ (Hash)   │ │
│ └────┬─────┘ │      │ └────┬─────┘ │
│      │       │      │      │       │
│ ┌────▼─────┐ │      │ ┌────▼─────┐ │
│ │ Table B  │ │      │ │ Table B  │ │
│ │ Partition│ │      │ │ Partition│ │
│ │ (Probe)  │ │      │ │ (Probe)  │ │
│ └──────────┘ │      │ └──────────┘ │
└──────────────┘      └──────────────┘
```

### Процесс выполнения:

#### Шаг 1: Shuffle обеих таблиц
```python
# Данные партиционируются по ключу джойна
# Все строки с одинаковым ключом попадают на один executor

# Table A: партиционирование по join_key
partition_a = table_a.partitionBy(join_key)

# Table B: партиционирование по join_key
partition_b = table_b.partitionBy(join_key)
```

#### Шаг 2: Build Hash Table на каждом executor
```python
# На каждом executor:
# Выбирается меньшая партиция для построения hash table
if size(partition_a) < size(partition_b):
    hash_table = build_hash_table(partition_a)
    probe_table = partition_b
else:
    hash_table = build_hash_table(partition_b)
    probe_table = partition_a
```

#### Шаг 3: Probe и Join
```python
# На каждом executor:
for row in probe_table:
    key = row.join_key
    if key in hash_table:
        result.append(join(row, hash_table[key]))
```

### Пример:

```python
# Две большие таблицы
orders = spark.read.parquet("s3://bucket/orders/")
customers = spark.read.parquet("s3://bucket/customers/")

# Join (может выбрать Shuffle Hash Join)
result = orders.join(
    customers,
    on="customer_id",
    how="inner"
)

result.explain()
# == Physical Plan ==
# ShuffleHashJoin ...
```

### Когда используется:

1. **Обе таблицы большие** (не подходят для broadcast)
2. **Ключи джойна хорошо распределены**
3. **Одна из таблиц значительно меньше другой** (но все еще большая для broadcast)

### Преимущества:

- ✅ **Работает с большими таблицами**
- ✅ **Параллельная обработка** на каждом executor
- ✅ **Hash lookup быстрый** O(1) в среднем

### Недостатки:

- ❌ **Shuffle overhead** - данные перемещаются по сети
- ❌ **Память** - hash table должен помещаться в память
- ❌ **Медленнее Broadcast Hash Join** из-за shuffle

### Когда НЕ используется:

- Если данные уже партиционированы по ключу джойна (используется Sort Merge Join)
- Если одна таблица маленькая (используется Broadcast Hash Join)

---

## 3. Sort Merge Join (SMJ)

### Определение
**Sort Merge Join** - стратегия, при которой обе таблицы сортируются по ключу джойна и затем объединяются через merge (слияние двух отсортированных последовательностей).

### Как работает на executors:

```
┌─────────────────────────────────────────────────────┐
│              Driver                                 │
│  Решает использовать Sort Merge Join                │
└──────────────────┬──────────────────────────────────┘
                   │
        ┌──────────┴──────────┐
        │                     │
        ▼                     ▼
┌──────────────┐      ┌──────────────┐
│  Executor 1  │      │  Executor 2  │
│              │      │              │
│ ┌──────────┐ │      │ ┌──────────┐ │
│ │ Table A  │ │      │ │ Table A  │ │
│ │ Sorted   │ │      │ │ Sorted   │ │
│ │ Partition│ │      │ │ Partition│ │
│ └────┬─────┘ │      │ └────┬─────┘ │
│      │       │      │      │       │
│ ┌────▼─────┐ │      │ ┌────▼─────┐ │
│ │ Table B  │ │      │ │ Table B  │ │
│ │ Sorted   │ │      │ │ Sorted   │ │
│ │ Partition│ │      │ │ Partition│ │
│ └──────────┘ │      │ └──────────┘ │
└──────────────┘      └──────────────┘
```

### Процесс выполнения:

#### Шаг 1: Shuffle и Sort
```python
# Данные партиционируются по ключу джойна
# И сортируются внутри каждой партиции

# Table A
partition_a_sorted = table_a \
    .repartition("join_key") \
    .sortWithinPartitions("join_key")

# Table B
partition_b_sorted = table_b \
    .repartition("join_key") \
    .sortWithinPartitions("join_key")
```

#### Шаг 2: Merge на каждом executor
```python
# На каждом executor:
# Merge двух отсортированных последовательностей

iterator_a = iter(partition_a_sorted)
iterator_b = iter(partition_b_sorted)

row_a = next(iterator_a)
row_b = next(iterator_b)

while row_a and row_b:
    if row_a.join_key == row_b.join_key:
        # Совпадение - джойним все строки с этим ключом
        result.append(join(row_a, row_b))
        # Продолжаем для всех строк с одинаковым ключом
        ...
    elif row_a.join_key < row_b.join_key:
        row_a = next(iterator_a)
    else:
        row_b = next(iterator_b)
```

### Пример:

```python
# Две большие таблицы
orders = spark.read.parquet("s3://bucket/orders/")
order_items = spark.read.parquet("s3://bucket/order_items/")

# Join (может выбрать Sort Merge Join)
result = orders.join(
    order_items,
    on="order_id",
    how="inner"
)

result.explain()
# == Physical Plan ==
# SortMergeJoin ...
```

### Когда используется:

1. **Обе таблицы большие**
2. **Данные уже отсортированы** по ключу джойна (или можно эффективно отсортировать)
3. **Ключи джойна хорошо распределены**
4. **По умолчанию в Spark 3.0+** для больших таблиц

### Преимущества:

- ✅ **Работает с очень большими таблицами**
- ✅ **Не требует hash table в памяти** - использует streaming merge
- ✅ **Предсказуемая производительность** - O(n log n) для сортировки
- ✅ **Меньше проблем с памятью** чем Shuffle Hash Join

### Недостатки:

- ❌ **Shuffle overhead** - данные перемещаются по сети
- ❌ **Сортировка** - требует дополнительных вычислений
- ❌ **Медленнее Broadcast Hash Join** для маленьких таблиц

### Оптимизация:

```python
# Если данные уже отсортированы и партиционированы
# Spark может пропустить сортировку

# Предварительная сортировка и сохранение
orders.write \
    .bucketBy(100, "order_id") \
    .sortBy("order_id") \
    .saveAsTable("orders_bucketed")

# При джойне Spark использует bucketed join (быстрее)
```

---

## 4. Broadcast Nested Loop Join (BNLJ)

### Определение
**Broadcast Nested Loop Join** - стратегия, при которой маленькая таблица broadcast на все executors, и для каждой строки большой таблицы проверяются все строки маленькой таблицы (nested loop).

### Как работает на executors:

```
┌─────────────────────────────────────────────────────┐
│              Driver                                 │
│  Broadcast маленькой таблицы                         │
└──────────────────┬──────────────────────────────────┘
                   │
        ┌──────────┴──────────┐
        │                     │
        ▼                     ▼
┌──────────────┐      ┌──────────────┐
│  Executor 1  │      │  Executor 2  │
│              │      │              │
│ ┌──────────┐ │      │ ┌──────────┐ │
│ │ Small    │ │      │ │ Small    │ │
│ │ Table    │ │      │ │ Table    │ │
│ │ (List)   │ │      │ │ (List)   │ │
│ └────┬─────┘ │      │ └────┬─────┘ │
│      │       │      │      │       │
│ ┌────▼─────┐ │      │ ┌────▼─────┐ │
│ │ Large    │ │      │ │ Large    │ │
│ │ Table    │ │      │ │ Table    │ │
│ │ Partition│ │      │ │ Partition│ │
│ └──────────┘ │      │ └──────────┘ │
└──────────────┘      └──────────────┘
```

### Процесс выполнения:

```python
# На каждом executor:
small_table_broadcast = broadcast(small_table)

for row_large in large_table_partition:
    for row_small in small_table_broadcast:
        if join_condition(row_large, row_small):
            result.append(join(row_large, row_small))
```

### Когда используется:

1. **Нет равенства в условии джойна** (non-equi join)
   ```sql
   SELECT * FROM a JOIN b ON a.value > b.value
   ```

2. **Сложные условия джойна**
   ```sql
   SELECT * FROM a JOIN b 
   ON a.start_date <= b.end_date 
   AND a.end_date >= b.start_date
   ```

3. **Full outer join** с не-equi условиями

### Преимущества:

- ✅ **Работает с любыми условиями джойна** (не только равенство)
- ✅ **Нет shuffle** для маленькой таблицы

### Недостатки:

- ❌ **Очень медленно** - O(n * m) сложность
- ❌ **Используется только когда нет альтернативы**

### Пример:

```python
# Non-equi join
result = df1.join(
    broadcast(df2),
    on=(df1.value > df2.value),  # Не равенство!
    how="inner"
)
```

---

## 5. Cartesian Join (Cross Join)

### Определение
**Cartesian Join** - декартово произведение двух таблиц (каждая строка первой таблицы соединяется с каждой строкой второй).

### Как работает:

```python
# На каждом executor:
for row_a in table_a_partition:
    for row_b in table_b_partition:
        result.append(join(row_a, row_b))
```

### Когда используется:

1. **Явный CROSS JOIN**
   ```sql
   SELECT * FROM a CROSS JOIN b
   ```

2. **Join без условия** (ошибка в запросе)

### Преимущества:

- ✅ **Простая реализация**

### Недостатки:

- ❌ **Очень медленно** - O(n * m)
- ❌ **Огромный результат** - может быть триллионы строк
- ❌ **Обычно это ошибка** в запросе

### Предупреждение Spark:

```python
# Spark требует явного указания для cross join
spark.conf.set("spark.sql.crossJoin.enabled", "true")

df1.crossJoin(df2)  # Явный cross join
```

---

## Стратегия выбора джойна в Spark

### Алгоритм выбора Spark:

```
┌─────────────────────────────────────┐
│  Есть условие равенства?            │
└──────────┬──────────────────────────┘
           │
      ┌────┴────┐
      │   Да   │
      └────┬────┘
           │
      ┌────▼──────────────────────────┐
      │ Маленькая таблица < порога?  │
      └────┬─────────────────────────┘
           │
      ┌────┴────┐
      │   Да   │  ───► Broadcast Hash Join
      └────────┘
           │
      ┌────▼────┐
      │   Нет  │
      └────┬────┘
           │
      ┌────▼──────────────────────────┐
      │ Данные уже отсортированы?     │
      └────┬──────────────────────────┘
           │
      ┌────┴────┐
      │   Да   │  ───► Sort Merge Join
      └────────┘
           │
      ┌────▼────┐
      │   Нет  │
      └────┬────┘
           │
      ┌────▼──────────────────────────┐
      │ Одна таблица значительно      │
      │ меньше другой?                │
      └────┬──────────────────────────┘
           │
      ┌────┴────┐
      │   Да   │  ───► Shuffle Hash Join
      └────────┘
           │
      ┌────▼────┐
      │   Нет  │  ───► Sort Merge Join
      └────────┘
           │
      ┌────▼──────────────────────────┐
│ Нет условия равенства?              │
└────┬───────────────────────────────┘
     │
┌────┴────┐
│   Да   │  ───► Broadcast Nested Loop Join
└────────┘
```

### Приоритет стратегий (от лучшей к худшей):

1. **Broadcast Hash Join** - самый быстрый (нет shuffle)
2. **Sort Merge Join** - для больших таблиц (по умолчанию в Spark 3.0+)
3. **Shuffle Hash Join** - когда одна таблица значительно меньше
4. **Broadcast Nested Loop Join** - только для non-equi joins
5. **Cartesian Join** - избегать!

---

## Оптимизация джойнов

### 1. Bucketing (Бакетирование)

Предварительное партиционирование и сортировка данных:

```python
# Сохранение с bucketing
df.write \
    .bucketBy(100, "customer_id") \
    .sortBy("customer_id") \
    .saveAsTable("customers_bucketed")

# При джойне Spark использует bucketed join
# Нет shuffle, данные уже партиционированы!
```

### 2. Принудительный Broadcast

```python
from pyspark.sql.functions import broadcast

result = large_df.join(
    broadcast(small_df),
    on="key"
)
```

### 3. Фильтрация перед джойном

```python
# Плохо: фильтрация после джойна
result = df1.join(df2, on="key").filter(df1.status == "active")

# Хорошо: фильтрация до джойна
filtered_df1 = df1.filter(df1.status == "active")
result = filtered_df1.join(df2, on="key")
```

### 4. Использование правильных типов данных

```python
# Плохо: строковые ключи
df1.join(df2, on="string_key")

# Хорошо: числовые ключи (быстрее сравнение)
df1.join(df2, on="numeric_key")
```

### 5. Настройка числа партиций

```python
# После shuffle может быть слишком много маленьких партиций
spark.conf.set("spark.sql.shuffle.partitions", "200")

# Или динамически:
df.repartition(200, "join_key")
```

---

## Мониторинг джойнов

### Просмотр плана выполнения:

```python
# Физический план
result.explain(True)

# Только физический план
result.explain(mode="simple")
```

### Анализ плана:

```python
result.explain()
# == Physical Plan ==
# *(2) BroadcastHashJoin ...
# :- BroadcastExchange ...
# :  +- *(1) Project ...
# +- *(3) Project ...
```

### Ключевые индикаторы:

1. **BroadcastExchange** - используется Broadcast Hash Join ✅
2. **Exchange** - происходит shuffle ⚠️
3. **Sort** - происходит сортировка (Sort Merge Join) ⚠️
4. **CartesianProduct** - декартово произведение ❌

---

## Примеры для собеседования

### Пример 1: Оптимизация джойна

```python
# Исходный запрос (медленный)
result = orders.join(customers, on="customer_id")

# Оптимизация: broadcast маленькой таблицы
result = orders.join(
    broadcast(customers),
    on="customer_id"
)
# Результат: Broadcast Hash Join вместо Sort Merge Join
```

### Пример 2: Bucketed Join

```python
# Подготовка данных
customers.write \
    .bucketBy(50, "customer_id") \
    .saveAsTable("customers_bucketed")

orders.write \
    .bucketBy(50, "customer_id") \
    .saveAsTable("orders_bucketed")

# Джойн без shuffle
result = spark.table("orders_bucketed").join(
    spark.table("customers_bucketed"),
    on="customer_id"
)
# Spark использует bucketed join - нет shuffle!
```

### Пример 3: Проблема с памятью

```python
# Проблема: Shuffle Hash Join не помещается в память
# Решение: использовать Sort Merge Join

spark.conf.set("spark.sql.join.preferSortMergeJoin", "true")

result = large_df1.join(large_df2, on="key")
# Используется Sort Merge Join вместо Shuffle Hash Join
```

---

## Вопросы для собеседования

### "Какие физические джойны есть в Spark?"

1. **Broadcast Hash Join** - маленькая таблица копируется на все executors, создается hash table
2. **Shuffle Hash Join** - обе таблицы партиционируются по ключу, на каждом executor создается hash table
3. **Sort Merge Join** - обе таблицы сортируются и объединяются через merge (по умолчанию для больших таблиц)
4. **Broadcast Nested Loop Join** - для non-equi joins, очень медленный
5. **Cartesian Join** - декартово произведение, избегать

### "Как работает Broadcast Hash Join на executors?"

Маленькая таблица копируется (broadcast) на все executors. На каждом executor создается hash table из этой таблицы. Затем большая таблица обрабатывается партициями на каждом executor - для каждой строки делается lookup в hash table по ключу джойна. Это O(1) операция в среднем, и нет shuffle между executors.

### "Когда используется Sort Merge Join?"

Когда обе таблицы большие, и данные можно эффективно отсортировать. Это стратегия по умолчанию в Spark 3.0+ для больших таблиц. Преимущество - не требует hash table в памяти, использует streaming merge.

### "В чем разница между Shuffle Hash Join и Sort Merge Join?"

**Shuffle Hash Join**: обе таблицы партиционируются по ключу, на каждом executor создается hash table для одной из таблиц, вторая таблица используется для probe. Требует память для hash table.

**Sort Merge Join**: обе таблицы партиционируются и сортируются по ключу, затем объединяются через merge двух отсортированных последовательностей. Не требует hash table в памяти, использует streaming.

### "Как оптимизировать джойны в Spark?"

1. Использовать broadcast для маленьких таблиц
2. Использовать bucketing для предварительного партиционирования
3. Фильтровать данные до джойна
4. Использовать правильные типы данных для ключей
5. Настроить число партиций после shuffle
6. Мониторить план выполнения через explain()

---

## Ключевые моменты для собеседования

1. **Broadcast Hash Join** - самый быстрый, нет shuffle, но требует память
2. **Sort Merge Join** - по умолчанию для больших таблиц, не требует hash table
3. **Shuffle Hash Join** - когда одна таблица значительно меньше другой
4. **Shuffle** - перемещение данных между executors, дорогая операция
5. **Bucketing** - предварительное партиционирование для избежания shuffle
6. **Explain()** - инструмент для анализа плана выполнения
7. **Оптимизация** - фильтрация до джойна, правильные типы данных, настройка партиций

---

## Дополнительные материалы

- **Adaptive Query Execution (AQE)** - адаптивная оптимизация в Spark 3.0+
- **Dynamic Partition Pruning** - оптимизация для партиционированных таблиц
- **Skew Join Optimization** - оптимизация для неравномерно распределенных данных
- **Join Hints** - принудительный выбор стратегии джойна

