from romeways import AQueueConnector


class StubQueueConnector(AQueueConnector):
    async def on_start(self):
        pass

    async def get_messages(self, max_chunk_size: int) -> list[bytes]:
        pass

    async def send_messages(self, message: bytes):
        pass
