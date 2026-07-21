kafka source
clickhouse sink
checkpoint
checkpoint duration
backpressure - распространяется upstream
state size
watermark

Скорость Flink определяется параметрами:
- количество Kafka partitions; (одну партицию может читать только 1 потоком)
- parallelism Kafka source;
- downstream backpressure;
- CPU/network/state backend;
- скорость sink'а

Почему флинк медленный:
- backPressuredTimeMsPerSecond;
- busyTimeMsPerSecond;
- idleTimeMsPerSecond;
- numRecordsIn / numRecordsOut;
- currentInputWatermark / watermark lag;
- checkpoint duration;
- checkpoint failures;
- alignment duration, если есть aligned checkpoints;
- restart count;
- task failures;
- state size;
- RocksDB metrics, если используется RocksDB state backend;
- sink pending records / buffer size / flush latency, если sink отдаёт такие метрики.


__Replay__ — это __повторная обработка уже прошедших данных__ с определённой точки во времени или с определённого offset'а в источнике (Kafka).
