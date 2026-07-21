import asyncio

async def count_sequentially(name, count):
    for item in range(count):
        await asyncio.sleep(1)  # Приостановка на delay секунд
        print(item)

async def main():
    # Запускаем задачи параллельно
    asyncio.create_task(count_sequentially("A", 5))
    asyncio.create_task(count_sequentially("B", 5))

asyncio.run(main())