import threading
import asyncio

def run_async(coro):
    result = None
    def runner():
        nonlocal result
        result = asyncio.run(coro)
    t = threading.Thread(target=runner)
    t.start()
    t.join()
    return result
