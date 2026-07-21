import asyncio

async def my_coroutine():
    await asyncio.sleep(1) # точка переключения
    print(10)
    return 1

def main():
    my_coroutine()

