# ACID - Теория для дата инженера

## Что такое ACID?

**ACID** - это набор из четырех ключевых свойств транзакций в базах данных, которые гарантируют надежность и корректность операций с данными. ACID расшифровывается как:

- **A**tomicity (Атомарность)
- **C**onsistency (Согласованность)
- **I**solation (Изолированность)
- **D**urability (Долговечность)

## Связь с транзакциями

**Транзакция** - это логическая единица работы, состоящая из одной или нескольких операций с данными, которая выполняется как единое целое. Транзакция либо выполняется полностью (commit), либо не выполняется вообще (rollback).

ACID свойства гарантируют, что транзакции выполняются корректно даже при сбоях системы, конкурентном доступе и других проблемах.

---

## 1. Atomicity (Атомарность)

### Определение
**Атомарность** означает, что транзакция выполняется полностью или не выполняется вообще. Невозможно выполнить транзакцию частично.

### Инженерное объяснение
Если транзакция состоит из нескольких операций, то либо все операции выполняются успешно, либо ни одна. При любом сбое система откатывает (rollback) все изменения, сделанные в рамках транзакции.

### Пример

```sql
-- Транзакция перевода денег между счетами
BEGIN TRANSACTION;

UPDATE accounts SET balance = balance - 1000 WHERE account_id = 1;
UPDATE accounts SET balance = balance + 1000 WHERE account_id = 2;

-- Если здесь произойдет сбой (например, отключение БД),
-- то обе операции откатятся - ни одна не применится

COMMIT;
```

**Сценарий сбоя:**
```sql
BEGIN TRANSACTION;

UPDATE accounts SET balance = balance - 1000 WHERE account_id = 1;
-- Сбой системы здесь
UPDATE accounts SET balance = balance + 1000 WHERE account_id = 2;

-- Результат: обе операции откатятся, баланс счета 1 не изменится
ROLLBACK; -- автоматически
```

### Реализация
Обычно реализуется через **Write-Ahead Logging (WAL)** или **undo log**. Все изменения сначала записываются в лог, и только после commit применяются к данным.

---

## 2. Consistency (Согласованность)

### Определение
**Согласованность** означает, что транзакция переводит базу данных из одного согласованного состояния в другое, не нарушая целостности данных.

### Инженерное объяснение
База данных всегда должна находиться в валидном состоянии согласно определенным правилам (constraints, foreign keys, бизнес-правила). Транзакция не может нарушить эти правила.

### Примеры правил согласованности:

```sql
-- Правило 1: Баланс счета не может быть отрицательным
ALTER TABLE accounts ADD CONSTRAINT check_balance 
    CHECK (balance >= 0);

-- Правило 2: Foreign key - заказ должен ссылаться на существующего клиента
ALTER TABLE orders ADD CONSTRAINT fk_customer 
    FOREIGN KEY (customer_id) REFERENCES customers(id);

-- Правило 3: Уникальность email
ALTER TABLE users ADD CONSTRAINT unique_email 
    UNIQUE (email);
```

### Пример транзакции с нарушением согласованности:

```sql
BEGIN TRANSACTION;

-- Попытка создать заказ для несуществующего клиента
INSERT INTO orders (customer_id, amount) VALUES (99999, 1000);
-- Это нарушит foreign key constraint

-- Система автоматически откатит транзакцию
ROLLBACK;
```

### Пример корректной транзакции:

```sql
BEGIN TRANSACTION;

-- Сначала создаем клиента
INSERT INTO customers (id, name, email) 
VALUES (99999, 'John Doe', 'john@example.com');

-- Потом создаем заказ
INSERT INTO orders (customer_id, amount) 
VALUES (99999, 1000);

COMMIT; -- База данных остается в согласованном состоянии
```

### Важно
Согласованность обеспечивается не только СУБД, но и приложением. БД проверяет технические ограничения (constraints), а бизнес-правила должны проверяться в коде приложения.

---

## 3. Isolation (Изолированность)

### Определение
**Изолированность** означает, что параллельно выполняющиеся транзакции не должны влиять друг на друга. Каждая транзакция видит согласованное состояние данных, как будто она выполняется одна.

### Инженерное объяснение
При одновременном выполнении нескольких транзакций каждая из них должна видеть данные в состоянии, которое было до начала других транзакций, или после их завершения. Не должно быть "грязного чтения" промежуточных состояний.

### Проблемы, которые решает изолированность:

#### 1. Dirty Read (Грязное чтение)
Транзакция читает данные, которые были изменены другой транзакцией, но еще не закоммичены.

```sql
-- Транзакция 1
BEGIN TRANSACTION;
UPDATE accounts SET balance = 5000 WHERE account_id = 1;
-- Еще не закоммитила

-- Транзакция 2 (читает незакоммиченные данные)
BEGIN TRANSACTION;
SELECT balance FROM accounts WHERE account_id = 1;
-- Видит 5000, хотя транзакция 1 может откатиться!

-- Транзакция 1
ROLLBACK; -- Откатилась, баланс вернулся к 1000

-- Транзакция 2 работает с неверными данными!
```

#### 2. Non-Repeatable Read (Неповторяемое чтение)
В рамках одной транзакции повторное чтение одной и той же строки дает разные результаты.

```sql
-- Транзакция 1
BEGIN TRANSACTION;
SELECT balance FROM accounts WHERE account_id = 1;
-- Результат: 1000

-- Транзакция 2
BEGIN TRANSACTION;
UPDATE accounts SET balance = 2000 WHERE account_id = 1;
COMMIT;

-- Транзакция 1 (читает снова)
SELECT balance FROM accounts WHERE account_id = 1;
-- Результат: 2000 (изменился!)
COMMIT;
```

#### 3. Phantom Read (Фантомное чтение)
В рамках транзакции появляются новые строки, которые были добавлены другой транзакцией.

```sql
-- Транзакция 1
BEGIN TRANSACTION;
SELECT COUNT(*) FROM orders WHERE customer_id = 1;
-- Результат: 5 заказов

-- Транзакция 2
BEGIN TRANSACTION;
INSERT INTO orders (customer_id, amount) VALUES (1, 500);
COMMIT;

-- Транзакция 1 (читает снова)
SELECT COUNT(*) FROM orders WHERE customer_id = 1;
-- Результат: 6 заказов (появился новый!)
COMMIT;
```

### Уровни изолированности (SQL Standard)

#### READ UNCOMMITTED (самый слабый)
- Разрешает dirty read, non-repeatable read, phantom read
- Используется редко, только для максимальной производительности

```sql
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
BEGIN TRANSACTION;
-- Может читать незакоммиченные данные
```

#### READ COMMITTED (по умолчанию в PostgreSQL, Oracle)
- Запрещает dirty read
- Разрешает non-repeatable read, phantom read

```sql
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
BEGIN TRANSACTION;
-- Видит только закоммиченные данные других транзакций
```

#### REPEATABLE READ
- Запрещает dirty read, non-repeatable read
- Разрешает phantom read

```sql
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
BEGIN TRANSACTION;
-- Повторные чтения дают одинаковый результат
-- Но могут появиться новые строки
```

#### SERIALIZABLE (самый строгий)
- Запрещает все проблемы
- Транзакции выполняются так, как будто последовательно

```sql
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;
BEGIN TRANSACTION;
-- Полная изоляция, но может быть медленнее
```

### Реализация
Обычно через **locking** (блокировки) или **Multi-Version Concurrency Control (MVCC)**:
- **Locking**: блокирует доступ к данным
- **MVCC**: создает версии данных для каждой транзакции (используется в PostgreSQL)

---

## 4. Durability (Долговечность)

### Определение
**Долговечность** означает, что после успешного завершения транзакции (commit) все изменения сохраняются навсегда, даже при сбоях системы.

### Инженерное объяснение
После того как транзакция закоммичена, изменения должны быть записаны на постоянное хранилище (диск). Даже если система упадет сразу после commit, данные не потеряются.

### Пример

```sql
BEGIN TRANSACTION;

INSERT INTO orders (customer_id, amount) VALUES (1, 1000);
UPDATE accounts SET balance = balance - 1000 WHERE account_id = 1;

COMMIT;
-- После commit данные гарантированно на диске

-- Даже если сервер упадет через 1 секунду,
-- данные сохранятся и будут доступны после перезапуска
```

### Реализация
Обычно через:
1. **Write-Ahead Logging (WAL)** - изменения сначала пишутся в лог на диск
2. **Synchronous writes** - commit не завершается, пока данные не записаны на диск
3. **Replication** - данные реплицируются на другие серверы

```sql
-- В PostgreSQL можно настроить синхронную запись
ALTER SYSTEM SET synchronous_commit = 'on';
```

---

## ACID в контексте OLAP систем

### Важное замечание для дата инженера

**OLAP системы (ClickHouse, Greenplum, Hadoop) обычно НЕ поддерживают полный ACID:**

#### ClickHouse
- ⚠️ **Частичная поддержка ACID** (важно уточнить на собесе!)
- ✅ ACID для синхронного INSERT в одну партицию таблицы MergeTree
- ✅ Atomicity, Consistency, Isolation (snapshot), Durability для INSERT
- ❌ Нет BEGIN/COMMIT/ROLLBACK (нет полноценных транзакций)
- ❌ INSERT в несколько партиций - каждая партиция отдельная транзакция
- ❌ Distributed таблицы - каждый шард отдельная транзакция
- ❌ Buffer таблицы - без ACID
- ❌ Async INSERT - атомарность не гарантируется
- ✅ Оптимизирован для аналитических запросов (OLAP)
- ✅ Высокая производительность на больших объемах данных

```sql
-- В ClickHouse есть ACID для INSERT в одну партицию
INSERT INTO table_mergetree VALUES (1, 'data');
-- Это атомарная операция: либо все строки вставятся, либо ни одна

-- НО: нет BEGIN/COMMIT для нескольких операций
INSERT INTO table1 VALUES (1, 'data');
INSERT INTO table2 VALUES (2, 'data');
-- Если вторая операция упадет, первая уже выполнена
-- Это НЕ одна транзакция
```

**Правильный ответ на собесе:**
> "ClickHouse поддерживает ACID, но с ограничениями. Есть экспериментальная поддержка ACID для синхронных INSERT операций в таблицы MergeTree при вставке в одну партицию. Используется snapshot isolation для параллельных операций. Однако это не полноценные транзакции как в PostgreSQL - нет BEGIN/COMMIT/ROLLBACK, и ACID не работает для операций, затрагивающих несколько партиций или шардов."

#### Greenplum (PostgreSQL-based)
- ✅ Поддерживает ACID (наследует от PostgreSQL)
- ✅ Транзакции работают
- ⚠️ Но для аналитических запросов часто используют READ COMMITTED

```sql
-- В Greenplum можно использовать транзакции
BEGIN TRANSACTION;
INSERT INTO fact_table SELECT * FROM staging_table;
DELETE FROM staging_table;
COMMIT;
```

#### Hadoop / Hive
- ❌ Нет поддержки транзакций (в классическом Hive)
- ✅ Hive ACID (с Hive 0.13+) - частичная поддержка
- ⚠️ Обычно используют batch-обработку без транзакций

### Когда нужен ACID в дата инженерии?

1. **ETL процессы** - когда нужно атомарно загрузить данные
2. **Data quality** - проверка согласованности перед загрузкой
3. **Staging → Production** - атомарный перенос данных
4. **CDC (Change Data Capture)** - синхронизация данных

### Пример ETL с ACID:

```sql
-- Staging таблица (OLTP БД с ACID)
BEGIN TRANSACTION;

-- Загрузка данных в staging
INSERT INTO staging.orders 
SELECT * FROM source_system.orders 
WHERE updated_at > '2025-01-01';

-- Валидация данных
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM staging.orders 
        WHERE amount < 0 OR customer_id IS NULL
    ) THEN
        RAISE EXCEPTION 'Data quality check failed';
    END IF;
END $$;

-- Перенос в production (OLAP)
-- Если валидация прошла, переносим
INSERT INTO production.orders 
SELECT * FROM staging.orders;

-- Очистка staging
DELETE FROM staging.orders;

COMMIT; -- Все или ничего
```

---

## Практические примеры для собеседования

### Пример 1: Банковский перевод

```sql
-- Транзакция перевода денег
BEGIN TRANSACTION;

-- Проверка баланса (Consistency)
SELECT balance INTO current_balance 
FROM accounts WHERE account_id = 1;

IF current_balance < 1000 THEN
    ROLLBACK;
    RAISE EXCEPTION 'Insufficient funds';
END IF;

-- Снятие со счета 1
UPDATE accounts SET balance = balance - 1000 
WHERE account_id = 1;

-- Зачисление на счет 2
UPDATE accounts SET balance = balance + 1000 
WHERE account_id = 2;

-- Логирование операции
INSERT INTO transactions (from_account, to_account, amount)
VALUES (1, 2, 1000);

COMMIT; -- Atomicity: все или ничего
        -- Durability: данные на диске
```

### Пример 2: Загрузка данных в data warehouse

```sql
-- Атомарная загрузка данных
BEGIN TRANSACTION;

-- Загрузка фактов
INSERT INTO fact_sales 
SELECT * FROM staging.sales 
WHERE load_date = CURRENT_DATE;

-- Загрузка измерений
INSERT INTO dim_customers 
SELECT DISTINCT customer_id, customer_name 
FROM staging.sales 
WHERE load_date = CURRENT_DATE
ON CONFLICT (customer_id) DO UPDATE 
SET customer_name = EXCLUDED.customer_name;

-- Обновление метаданных
UPDATE etl_metadata 
SET last_load_date = CURRENT_DATE,
    records_loaded = (SELECT COUNT(*) FROM staging.sales);

-- Очистка staging
DELETE FROM staging.sales WHERE load_date = CURRENT_DATE;

COMMIT;
-- Если что-то упадет - все откатится
```

### Пример 3: Проблема с изоляцией

```sql
-- Транзакция 1: Расчет итогового баланса
BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED;

SELECT SUM(balance) FROM accounts;
-- Результат: 100000

-- Транзакция 2: Добавление нового счета
BEGIN TRANSACTION;
INSERT INTO accounts (account_id, balance) VALUES (100, 5000);
COMMIT;

-- Транзакция 1: Повторный расчет
SELECT SUM(balance) FROM accounts;
-- Результат: 105000 (изменился!)

COMMIT;
-- Это non-repeatable read
-- Решение: использовать REPEATABLE READ или SERIALIZABLE
```

---

## Ключевые моменты для собеседования

1. **ACID = свойства транзакций**, не сама транзакция
2. **Atomicity** - все или ничего (rollback при сбое)
3. **Consistency** - данные всегда в валидном состоянии (constraints)
4. **Isolation** - параллельные транзакции не мешают друг другу (уровни изоляции)
5. **Durability** - изменения сохраняются навсегда после commit (WAL)
6. **OLAP системы часто не поддерживают ACID** - это нормально для аналитики
7. **ACID нужен для OLTP**, для OLAP важнее производительность
8. **Trade-off**: строгий ACID снижает производительность

---

## Вопросы, которые могут спросить на собесе

### "Что такое ACID?"
ACID - это набор свойств транзакций: атомарность (все или ничего), согласованность (валидное состояние), изолированность (параллельные транзакции не мешают), долговечность (данные сохраняются после commit).

### "Как реализуется атомарность?"
Через WAL (Write-Ahead Logging) или undo log. Все изменения сначала пишутся в лог, и только после commit применяются. При сбое система откатывает изменения по логу.

### "Что такое уровни изоляции?"
READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, SERIALIZABLE. Каждый уровень запрещает определенные проблемы: dirty read, non-repeatable read, phantom read.

### "Поддерживает ли ClickHouse ACID?"
ClickHouse поддерживает ACID частично - для синхронных INSERT операций в одну партицию таблицы MergeTree. Используется snapshot isolation. Но нет полноценных транзакций (BEGIN/COMMIT/ROLLBACK), и ACID не работает для операций, затрагивающих несколько партиций или шардов. Это связано с тем, что ClickHouse - OLAP система, оптимизированная для аналитики и bulk insert, а не для OLTP с частыми UPDATE/DELETE. (я прогуглил, только вставка одного отдельного блока данных, который в итоге образует 1 парт, транзакционна)

### "Когда нужен ACID в дата инженерии?"
При ETL процессах, когда нужно атомарно загрузить данные, при валидации данных перед загрузкой в production, при синхронизации данных между системами.

---

## Дополнительные материалы

- **CAP теорема** - Consistency, Availability, Partition tolerance (нельзя иметь все три)
- **BASE** - Basically Available, Soft state, Eventual consistency (альтернатива ACID для NoSQL)
- **MVCC** - Multi-Version Concurrency Control (реализация изоляции в PostgreSQL)
- **Two-Phase Commit (2PC)** - протокол для распределенных транзакций

