parts
replication lag
shard/replica
order by
partition by
TTL - почему же пропадают данные спустя месяц?

Причины замедления ClickHouse:

- слишком маленькие и частые insert'ы;
- много parts в MergeTree, merge backlog;
- перегрузка CPU/disk IO/network; смотришь system.procesess, query_log
- тяжёлые SELECT-запросы конкурируют с INSERT;
- проблемы на одной shard/replica;
- неправильная партиция/order by;
- distributed insert перегружает coordinator;
- insert quorum; insert_quorum = 2 - значит insert подтвержается, когда блок данных попадает на 2 реплики (выше надежность)
- replication lag; смотреть system.replicas, возможно очередь забита репликацией на другие ноды
- memory limit / too many parts / rejected inserts


Решение:
- увеличить batch size (уходим от микровставок)
- увеличить flush interval (уходим от микровставок) во Flink sink
- использовать асинхронные вставки (буферезированные вставки, сначала в буфер, потом в таблицу)

таблицы, которые нужно проверить
system.parts
system.merges
system.procesess
system.query_log
system.asynchronous_inserts
system.replicas

асинхронные вставки

settings
async_insert = 1; вкл/выкл асинхронные вставки
wait_for_async_insert = 1; клиент ждёт подтверждения, что данные приняты сервером


- при необходимости отделить ingestion cluster от analytical workload(разные реплики для записи/чтения, разные права на чтение и запись)
- проверить partition key, sharding key, order by
- ограничить select quota для чтения и записи разные квоты
- settings ddl таблицы / запросов
- добавить шарды, реплики, диски

Q: большое кол-во мелких партов
A: 
SET min_insert_block_size_rows = 100000;
SET min_insert_block_size_bytes = 268435456;

Q: запрос падает по OOM
SET max_insert_block_size = 1048576;

Q: skew по partitions
A: перепартицирование

Q: При Engine=ReplacingMergeTree происходит ли дедубликация между партициями?
A: По умолчанию при фоновом мерже дедубликация между партициями не происходит, но при select * from table FINAL - ДА, дедубликация между партициями происходит
Настройка отвечающая за поведение с select FINAL do_not_merge_across_partitions_select_final=1

Q: 