from contextlib import asynccontextmanager
from typing import Self

import asyncpg

from settings import DATABASE


class Database:
    _instance: Self | None = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)

        return cls._instance

    def __init__(
            self, 
            user=DATABASE.DB_USER, 
            password=DATABASE.DB_PASSWORD, 
            database=DATABASE.DB_NAME,
            host=DATABASE.DB_HOST,
            port=DATABASE.DB_PORT
    ):
        if getattr(self, '_initialized', False):
            return

        self._user = user
        self._password = password
        self._database = database
        self._host = host
        self._port = port
        self._pool = None
        self._max_size = 10
        self._min_size = 5

        self._initialized = True

    async def connect(self):
        if self._pool is None or self._pool.is_closing():
            self._pool = await asyncpg.create_pool(
                user=self._user,
                password=self._password,
                database=self._database,
                host=self._host,
                port=self._port,
                max_size=self._max_size,
                min_size=self._min_size,
                server_settings={"application_name": f"{DATABASE.APP_NAME_FOR_DB}"},
            )

    @classmethod
    async def close(cls):
        if cls._instance and cls._instance._pool:
            await cls._instance._pool
            cls._instance._pool = None

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass

    @asynccontextmanager
    async def acquire(self):
        if not self._pool:
            raise RuntimeError("Database pool is not initialized")
        async with self._pool.acquire() as connection:
            yield connection

    async def fetch(self, query, *args):
        async with self.acquire() as connection:
            return await connection.fetch(query, *args)

    async def fetchrow(self, query, *args):
        async with self.acquire() as connection:
            return await connection.fetchrow(query, *args)

    async def execute(self, query, *args):
        async with self.acquire() as connection:
            return await connection.execute(query, *args)

    async def executemany(self, query, args):
        async with self.acquire() as connection:
            return await connection.executemany(query, args)

    @asynccontextmanager
    async def transaction(self):
        async with self.acquire() as connection:
            async with connection.transaction():
                yield

    async def copy_records_to_table(self, table_name, records):
        async with self.acquire() as connection:
            await connection.copy_records_to_table(table_name, records=records)
