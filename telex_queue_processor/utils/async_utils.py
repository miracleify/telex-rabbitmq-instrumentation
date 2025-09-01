class IteratedString:
    def __init__(self, string: str):
        self._string = string
        self._index = 0

    def __aiter__(self):
        self._index = 0
        return self

    async def __anext__(self):
        if self._index >= len(self._string):
            raise StopAsyncIteration
        char = self._string[self._index]
        self._index += 1
        return char
    
async def iterated_string(string: str):
    for char in string:
        yield char