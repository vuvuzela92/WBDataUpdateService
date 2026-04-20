import asyncio
import json
import time
from typing import Any, Optional, Self
import threading

import aiohttp
import requests
from logger import app_logger as logger


class HttpClient:
    _instances: dict[tuple, Self] = {}
    _lock = threading.Lock()

    def __new__(cls, timeout: int = 120, retries: int = 1, delay: int = 0):
        key = (timeout, retries, delay)

        with cls._lock:
            if key not in cls._instances:
                instance = super().__new__(cls)
                cls._instances[key] = instance
                instance._is_initialized = False

            return cls._instances[key]

    def __init__(self, timeout: int = 120, retries: int = 1, delay: int = 0):
        """
        Инициализирует HttpClient.
        Args:
            timeout: Таймаут для каждого запроса в секундах.
            retries: Количество попыток перед тем, как считать запрос неудачным.
            delay: Задержка между попытками в секундах.
        """
        if self._is_initialized:
            return

        logger.info(f"Инициализация экзмпляра HttpClient: {timeout=}, {retries=}, {delay=}")
        self.timeout = timeout
        self.retries = retries
        self.delay = delay
        self.session: requests.Session | None = None
        self._is_initialized = True
    
    def _ensure_session(self) -> requests.Session:
        """
        Cоздаёт requests.Session при первом использовании.
        """

        if self.session is not None:
            return self.session
        
        with self._lock:
            if self.session is not None:
                return self.session

            self.session = requests.Session()
            logger.debug(f"Создан requests.Session для конфигурации {self.timeout=}, {self.retries=}, {self.delay=}")
            return self.session

    def _make_request(self, method: str, url: str, **kwargs: Any) -> str | None:
        """Выполняет HTTP-запрос с повторными попытками.
        Args:
            method: HTTP-метод (например, "GET", "POST").
            url: URL-адрес для запроса.
            **kwargs: Дополнительные аргументы для передачи в `requests.Session.request`.
        Returns:
            Объект ответа, если запрос успешен, иначе None.
        """
        session = self._ensure_session()

        for attempt in range(self.retries):
            try:
                response = session.request(method, url, timeout=self.timeout, **kwargs)
                response.raise_for_status()
                return response.text
            except requests.RequestException as e:
                logger.warning(f"Попытка {attempt + 1}: Ошибка во время {method} {url} - {e}")

                if attempt < self.retries - 1:
                    time.sleep(self.delay)

        return None

    def request(
            self, 
            method: str, 
            url: str, 
            params: Optional[dict[str, Any]] = None,
            json: Optional[dict[str, Any]] = None, 
            data: Optional[dict[str, Any]] = None,
            headers: Optional[dict[str, str]] = None,
    ) -> str | None:
        """Выполняет HTTP-запрос с указанным методом, URL и параметрами.
        Args:
            method: HTTP-метод (например, "GET", "POST").
            url: URL-адрес для запроса.
            params: Параметры запроса.
            json: JSON-данные для отправки в теле запроса.
            data: Данные для отправки в теле запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Содержимое ответа, если запрос успешен, иначе None.
        """
        return self._make_request(method, url, params=params, json=json, data=data, headers=headers)

    def get(
            self,
            url: str,
            params: dict[str, Any] | None = None,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет GET-запрос по указанному URL.
        Args:
            url: URL-адрес для запроса.
            params: Параметры запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Содержимое ответа, если запрос успешен, иначе None.
        """
        return self.request("GET", url, params=params, headers=headers)

    def post(
            self,
            url: str,
            json: dict[str, Any] | None = None,
            data: dict[str, Any] | None = None,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет POST-запрос по-указанному URL.
        Args:
            url: URL-адрес для запроса.
            json: JSON-данные для отправки в теле запроса.
            data: Данные для отправки в теле запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Содержимое ответа, если запрос успешен, иначе None.
        """
        return self.request("POST", url, json=json, data=data, headers=headers)

    def put(
            self,
            url: str,
            json: dict[str, Any] | None = None,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет PUT-запрос по указанному URL.
        Args:
            url: URL-адрес для запроса.
            json: JSON-данные для отправки в теле запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Содержимое ответа, если запрос успешен, иначе None.
        """
        return self.request("PUT", url, json=json, headers=headers)

    def delete(
            self,
            url: str,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет DELETE-запрос по указанному URL.
        Args:
            url: URL-адрес для запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Содержимое ответа, если запрос успешен, иначе None.
        """
        return self.request("DELETE", url, headers=headers)

    def close(self) -> None:
        """
        Закрыть пул соединений.
        """
        if not self._is_initialized:
            return

        key = (self.timeout, self.retries, self.delay)
        
        with self._lock:
            self._instances.pop(key, None)

        if self.session is not None:
            self.session.close()
            logger.debug(f"Закрыт requests.Session для конфигурации {self.timeout=}, {self.retries=}, {self.delay=}")

        self.session = None
        self._is_initialized = False

    @classmethod
    def close_all_instances(cls) -> None:
        """
        Закрыть все пулы соединений.
        """
        if not cls._instances:
            return

        with cls._lock:
            instances = list(cls._instances.values())
            cls._instances.clear()

        for instance in instances:
            instance.close()


class AsyncHttpClient:
    _instances: dict[tuple, Self] = {}
    _lock = threading.Lock()

    def __new__(cls, timeout: int = 120, retries: int = 1, delay: int = 0):
        key = (timeout, retries, delay)

        with cls._lock:
            if key not in cls._instances:
                instance = super().__new__(cls)
                cls._instances[key] = instance
                instance._is_initialized = False

            return cls._instances[key]

    def __init__(self, timeout: int = 120, retries: int = 1, delay: int = 0):
        """Инициализирует AsyncHttpClient.
        Args:
            timeout: Таймаут для каждого запроса в секундах.
            retries: Количество попыток перед тем, как считать запрос неудачным.
            delay: Задержка между попытками в секундах.
        """
        if self._is_initialized:
            return

        logger.info(f"Инициализация экземпляра AsyncHttpClient: {timeout=}, {retries=}, {delay=}")
        self.timeout = timeout
        self.retries = retries
        self.delay = delay
        self.session: aiohttp.ClientSession | None = None
        self._session_lock = asyncio.Lock()
        self._is_initialized = True

    async def _ensure_session(self) -> aiohttp.ClientSession:
        """
        Cоздаёт aiohttp.ClientSession при первом использовании.
        """
        if self.session is not None and not self.session.closed:
            return self.session

        async with self._session_lock:
            if self.session is not None and not self.session.closed:
                return self.session

            timeout = aiohttp.ClientTimeout(total=self.timeout)
            self.session = aiohttp.ClientSession(timeout=timeout)
            logger.debug(f"Создан aiohttp.ClientSession для конфигурации {self.timeout=}, {self.retries=}, {self.delay=}")
            return self.session

    async def _make_request(self, method: str, url: str, **kwargs: Any) -> str | None:
        """Выполняет асинхронный HTTP-запрос с повторными попытками.
        Args:
            method: HTTP-метод (например, "GET", "POST").
            url: URL-адрес для запроса.
            **kwargs: Дополнительные аргументы для передачи в `aiohttp.ClientSession.request`.
        Returns:
            Текст ответа, если запрос успешен, иначе None.
        """
        session = await self._ensure_session()

        for attempt in range(self.retries):
            try:
                async with session.request(method, url, **kwargs) as response:
                    response.raise_for_status()
                    return await response.text()
            except aiohttp.ClientResponseError as e:
                if e.status == 401:
                    logger.warning(f"Попытка {attempt + 1}: Ошибка 401 во время {method} {url} - {e}")
                    return None

                logger.warning(f"Попытка {attempt + 1}: Ошибка во время {method} {url} - {e}")
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                logger.warning(f"Попытка {attempt + 1}: Ошибка во время {method} {url} - {e}")
            
            if attempt < self.retries - 1:
                    await asyncio.sleep(self.delay)

        return None

    async def request(
            self,
            method: str,
            url: str,
            params: dict[str, Any] | None = None,
            json: dict[str, Any] | None = None,
            data: dict[str, Any] | None = None,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет асинхронный HTTP-запрос с указанным методом, URL и параметрами.
        Args:
            method: HTTP-метод (например, "GET", "POST").
            url: URL-адрес для запроса.
            params: Параметры запроса.
            json: JSON-данные для отправки в теле запроса.
            data: Данные для отправки в теле запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Текст ответа, если запрос успешен, иначе None.
        """
        return await self._make_request(method, url, params=params, json=json, data=data, headers=headers)

    async def get(
            self,
            url: str,
            params: dict[str, Any] | None = None,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет асинхронный GET-запрос по указанному URL.
        Args:
            url: URL-адрес для запроса.
            params: Параметры запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Текст ответа, если запрос успешен, иначе None.
        """
        return await self.request("GET", url, params=params, headers=headers)

    async def post(
            self,
            url: str,
            json: dict[str, Any] | None = None,
            data: dict[str, Any] | None = None,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет асинхронный POST-запрос по-указанному URL.
        Args:
            url: URL-адрес для запроса.
            json: JSON-данные для отправки в теле запроса.
            data: Данные для отправки в теле запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Текст ответа, если запрос успешен, иначе None.
        """
        return await self.request("POST", url, json=json, data=data, headers=headers)

    async def put(
            self,
            url: str,
            json: dict[str, Any] | None = None,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет асинхронный PUT-запрос по указанному URL.
        Args:
            url: URL-адрес для запроса.
            json: JSON-данные для отправки в теле запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Текст ответа, если запрос успешен, иначе None.
        """
        return await self.request("PUT", url, json=json, headers=headers)

    async def delete(
            self,
            url: str,
            headers: dict[str, str] | None = None,
    ) -> str | None:
        """Выполняет асинхронный DELETE-запрос по указанному URL.
        Args:
            url: URL-адрес для запроса.
            headers: HTTP-заголовки для включения в запрос.
        Returns:
            Текст ответа, если запрос успешен, иначе None.
        """
        return await self.request("DELETE", url, headers=headers)

    async def close(self) -> None:
        """
        Закрывает пул соединений.
        """
        if not self._is_initialized:
            return

        key = (self.timeout, self.retries, self.delay)
        with self._lock:
            self._instances.pop(key, None)

        if self.session is not None and not self.session.closed:
            await self.session.close()
            logger.debug(f"Закрыт aiohttp.ClientSession для конфигурации {self.timeout=}, {self.retries=}, {self.delay=}")

        self.session = None
        self._is_initialized = False

    @classmethod
    async def close_all_instances(cls) -> None:
        """
        Закрывает все пулы соединений.
        """
        if not cls._instances:
            return

        with cls._lock:
            instances = list(cls._instances.values())
            cls._instances.clear()

        for instance in instances:
            await instance.close()


def parse_json(response_text: str) -> dict:
    """Преобразует строку ответа в JSON или выбрасывает исключение.
    Args:
        response_text: Строка ответа от сервера.
    Returns:
        Распарсенный JSON в виде словаря.
    Raises:
        ValueError: Если строка не является корректным JSON.
    """
    try:
        return json.loads(response_text)
    except json.JSONDecodeError as e:
        raise ValueError(f"Ошибка парсинга JSON: {e}") from e
