import asyncio

def run_async(coro):
    asyncio.run_coroutine_threadsafe(coro)
    # loop = asyncio.new_event_loop()
    # try:
    #     asyncio.set_event_loop(loop)
    #     return loop.run_until_complete(coro)
    # finally:
    #     loop.close()
    #     asyncio.set_event_loop(None)
