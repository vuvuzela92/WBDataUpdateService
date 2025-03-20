import asyncio
import datetime
from typing import Set, Dict, List, Any, Optional
from utils import process_local_vendor_code
from response import AsyncHttpClient, parse_json
from settings import settings
from logger import app_logger as logger
from DATABASE.database import Database
from DATABASE.postgresql.repositories.card_data import CardData
from APIWildberries.marketplace import AssemblyTasksMarketplaceWB


class OrderReshipment:
    API_BASE_URL = "https://marketplace-api.wildberries.ru/api/v3"
    COMMON_API_URL = "https://common-api.wildberries.ru/api/v1"

    def __init__(self, token: str, account: str, hours: int = 12) -> None:
        self.headers: Dict[str, str] = {"Authorization": token, "Content-Type": "application/json"}
        self.account: str = account
        self.hours: int = hours
        self.async_client: AsyncHttpClient = AsyncHttpClient(retries=10, delay=63)
        self.count_not_found_scanDt = 0

    @property
    def url_orders(self) -> str:
        return f"{self.API_BASE_URL}/supplies/orders/reshipment"

    @property
    def url_params_orders(self) -> str:
        return f"{self.API_BASE_URL}/orders/status"

    @property
    def url_supplies(self) -> str:
        return f"{self.API_BASE_URL}/supplies"

    @property
    def url_get_name(self) -> str:
        return f"{self.COMMON_API_URL}/seller-info"

    @staticmethod
    def unpack_order_ids_in_db(data: List[Dict]) -> Dict[Any, Dict[str, Any]]:
        """
        Преобразует список заказов в словарь, где ключом является assembly_task_id.
        Args:
            data: Список заказов из базы данных
        Returns:
            Словарь с assembly_task_id в качестве ключа и информацией о заказе в качестве значения
        """
        return {order["assembly_task_id"]: {"account": order["account"], "name": order["subject_name"]} for order in
                data}

    async def get_information_to_supply_ids(self) -> Dict[str, List]:
        """
        Получает информацию о поставках на основе идентификаторов заказов.
        Args:
            order_ids_to_db: Словарь идентификаторов заказов из базы данных
        Returns:
            Словарь, где ключ - идентификатор поставки, значение - список идентификаторов заказов
        """
        logger.info("Получение информации о поставках")
        result = {}
        date_from = str(datetime.datetime.today().date() - datetime.timedelta(days=15))

        wb_client = AssemblyTasksMarketplaceWB(token=self.headers.get('Authorization'), account=self.account)
        response_to_wb = await wb_client.get_actually_info_by_assembly_tasks(date_from=date_from)

        for _, values in response_to_wb.items():
            for value in values:
                supply_id = value["supplyId"]
                if not supply_id:
                    continue
                if supply_id not in result:
                    result[supply_id] = [value["id"]]
                else:
                    result[supply_id].append(value["id"])

        return result

    async def get_orders(self) -> Dict[str, List[int]]:
        """
        Получает заказы и извлекает идентификаторы заказов и поставок.
        Returns:
            Словарь, где ключ - идентификатор поставки, значение - множество идентификаторов заказов
        """
        logger.info(f"Получение заказов account : {self.account}")
        response = await self.async_client.get(self.url_orders, headers=self.headers)
        response_json = parse_json(response)

        logger.info(f"Извлечение идентификаторов заказов и поставок account : {self.account}")
        result = {}

        for order in response_json.get("orders", []):
            supply_id = order["supplyId"]
            order_id = order["orderId"]

            if supply_id not in result:
                result[supply_id] = [order_id]
            else:
                result[supply_id].append(order_id)

        return result

    @staticmethod
    def filter_orders_by_status(filter_orders: List[int], orders: List[Dict]) -> List[Dict]:
        """
        Фильтрует заказы по их идентификаторам и преобразует в нужный формат.
        Args:
            filter_orders: Список идентификаторов заказов для фильтрации
            orders: Список заказов для обработки
        Returns:
            Отфильтрованный и преобразованный список заказов
        """
        return [{order["id"]: process_local_vendor_code(order["article"]), "nm_id": order["nmId"]}
                for order in orders if order["id"] in filter_orders]

    async def get_name_to_article(self, orders: List[Dict]) -> List[Dict]:
        """
        Добавляет информацию о названии товара к заказам.
        Args:
            orders: Список заказов
        Returns:
            Список заказов с добавленной информацией о названии
        """
        article_ids = list({order["nm_id"] for order in orders})

        async with Database() as connection:
            card_data_repo = CardData(db=connection)
            response_card_data = await card_data_repo.get_subject_name_to_article(article_ids)
            name_by_article = {
                card_data["article_id"]: card_data["subject_name"]
                for card_data in response_card_data
            }

            for order in orders:
                order["name"] = name_by_article.get(order["nm_id"], "Неизвестно")

        return orders

    async def get_wild_number(self, supply_id: str, filter_orders: List[int]) -> List[Dict]:
        """
        Получает информацию о номерах Wildberries для заказов в поставке.
        Args:
            supply_id: Идентификатор поставки
            filter_orders: Список идентификаторов заказов для фильтрации
        Returns:
            Список заказов с информацией о номерах Wildberries
        """
        url = f"{self.url_supplies}/{supply_id}/orders"
        response = await self.async_client.get(url=url, headers=self.headers)
        response_json = parse_json(response)

        result = self.filter_orders_by_status(filter_orders, response_json.get("orders", []))
        await self.get_name_to_article(result)

        return result

    async def get_information_to_orders(self, orders: Set[int]) -> List[int]:
        """
        Получает дополнительную информацию для переданных заказов и фильтрует по статусу 'waiting'.
        Метод разбивает большие наборы данных на части по 1000 элементов и обрабатывает их параллельно.

        Args:
            orders: Множество идентификаторов заказов
        Returns:
            Список идентификаторов заказов, статус которых равен "waiting"
        """
        logger.info(f"Получение дополнительной информации о {len(orders)} заказах account : {self.account}")

        async def process_batch(batch: List[int]) -> List[int]:
            logger.info(f"Обработка партии из {len(batch)} заказов account : {self.account}")
            params = {"orders": batch}
            response = await self.async_client.post(self.url_params_orders, json=params, headers=self.headers)
            response_json = parse_json(response)
            return [data["id"] for data in response_json.get("orders", []) if data.get("wbStatus") == "waiting"]

        batch_size = 1000
        order_batches = [list(orders)[i:i + batch_size] for i in range(0, len(orders), batch_size)]
        logger.info(f"Заказы разбиты на {len(order_batches)} партий по {batch_size} элементов account : {self.account}")

        tasks = [process_batch(batch) for batch in order_batches]
        results = await asyncio.gather(*tasks)

        waiting_orders = []
        for batch_result in results:
            waiting_orders.extend(batch_result)

        logger.info(f"Найдено {len(waiting_orders)} заказов со статусом 'waiting' account : {self.account}")
        return waiting_orders

    async def get_full_information(self, supply_id: str) -> Dict[str, Any]:
        """
        Получает полную информацию о поставке.
        Args:
            supply_id: Идентификатор поставки
        Returns:
            Словарь с информацией о поставке
        """
        logger.info(f"Получение полной информации о поставке {supply_id} account : {self.account}")
        url = f"{self.url_supplies}/{supply_id}"

        response = await self.async_client.get(url=url, headers=self.headers)
        response_json = parse_json(response)

        return {supply_id: response_json}

    def filter_data_by_scanDt(self, data: Dict[str, Dict], orders: List[int], account: str) -> Dict[str, Dict]:
        """
        Фильтрует данные по времени сканирования (scanDt).
        Args:
            data: Словарь с данными о поставках
            orders: Список идентификаторов заказов
            account: Наименование аккаунта
        Returns:
            Отфильтрованные данные с добавленной информацией о разнице во времени
        """
        logger.info(f"Фильтрация данных по времени account : {self.account}")
        now = datetime.datetime.now(datetime.timezone.utc)
        threshold = datetime.timedelta(hours=self.hours)
        filtered_data = {}
        for key, value in data.items():
            try:
                scan_dt = self._parse_datetime(value.get('scanDt'))
                if not scan_dt:
                    self.count_not_found_scanDt += 1
                    logger.warning(f"Нет информации о времени поставки : {key} account : {self.account}")
                    continue
                time_diff = now - scan_dt
                if time_diff >= threshold:
                    filtered_data[key] = value.copy()
                    filtered_data[key].update({
                        'time_diff_minutes': str(int(time_diff.total_seconds() / 3600 + 0.5)),
                        "orders": orders,
                        "account": account,
                        "scanDt": scan_dt
                    })
            except (TypeError, ValueError) as ex:
                logger.warning(f"Ошибка при обработке данных для {key}: {ex} account : {self.account}")
                continue
        return filtered_data

    @staticmethod
    def _parse_datetime(dt_str: Optional[str]) -> Optional[datetime.datetime]:
        """
        Преобразует строку даты в объект datetime с часовым поясом UTC.
        Args:
            dt_str: Строка даты в формате "%Y-%m-%dT%H:%M:%SZ"
        Returns:
            Объект datetime с часовым поясом UTC или None, если преобразование не удалось
        """
        if not dt_str:
            return None
        try:
            return datetime.datetime.strptime(dt_str, "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=datetime.timezone.utc) + datetime.timedelta(hours=3)
        except (ValueError, TypeError):
            return None

    async def add_wild_id_to_orders_number(self, filtered_info: Dict[str, Dict]) -> Dict[str, Dict]:
        """
        Добавляет идентификаторы Wildberries к номерам заказов.
        Args:
            filtered_info: Словарь с отфильтрованной информацией о поставках
        Returns:
            Обновленный словарь с добавленными идентификаторами
        """
        for supply_id, value in filtered_info.items():
            orders = value.get('orders', [])
            value["orders"] = await self.get_wild_number(supply_id, orders)

        return filtered_info

    @staticmethod
    def update_supply_id(supply_ids_all_orders: Dict[str, List], supply_ids_order_ids: Dict[str, List]):
        """
                Объединение списков идентификаторов заказов.
                Args:
                    supply_ids_all_orders: Список идентификаторов заказов из всех заказов
                    supply_ids_order_ids: Список идентификаторов заказов с определенного метода
                Returns:
                    Словарь с отфильтрованной информацией о поставках
                """
        for supply_id, order_ids in supply_ids_order_ids.items():
            if supply_id in supply_ids_all_orders:
                supply_ids_all_orders[supply_id].extend(order_ids)
            else:
                supply_ids_all_orders[supply_id] = order_ids

    async def process_unshipped_goods(self) -> Dict[str, Any]:
        """
        Обрабатывает неотгруженные товары: получает заказы, собирает информацию
        о поставках и выполняет фильтрацию.
        Args:
            order_ids_db: Список идентификаторов заказов из базы данных
        Returns:
            Словарь с отфильтрованной информацией о поставках
        """
        filtered_infos = {}
        supply_ids_order_ids = await self.get_orders()
        supply_ids_all_orders = await self.get_information_to_supply_ids()
        self.update_supply_id(supply_ids_all_orders, supply_ids_order_ids)
        if supply_ids_all_orders:
            await self._process_supply_orders(supply_ids_all_orders, filtered_infos)
        else:
            logger.info(f"Нет неотгруженных товаров из API account : {self.account}")
        return filtered_infos

    async def _process_supply_orders(self, supply_ids_order_ids: Dict[str, List[int]],
                                     filtered_infos: Dict[str, Any]) -> None:
        """
        Обрабатывает заказы из поставок, полученных из API.
        Args:
            supply_ids_order_ids: Словарь идентификаторов поставок и заказов
            filtered_infos: Словарь для добавления отфильтрованной информации
        """
        for supply_id, order_ids in supply_ids_order_ids.items():
            logger.info(f"Обработка поставки {supply_id} с {len(order_ids)} заказами account : {self.account}")
            waiting_orders = await self.get_information_to_orders(set(order_ids))
            full_info = await self.get_full_information(supply_id)
            filtered_info = self.filter_data_by_scanDt(full_info, waiting_orders, self.account)
            filtered_info = await self.add_wild_id_to_orders_number(filtered_info)
            filtered_infos.update(filtered_info)
        logger.warning(f"Количество номеров поставки без времени сканирования {self.count_not_found_scanDt}")

    async def main(self) -> Dict[str, Any]:
        """
        Основной метод для выполнения обработки неотгруженных товаров.
        Returns:
            Результат выполнения обработки
        """
        logger.info(f"Начало обработки неотгруженных товаров аккаунта: {self.account}")
        return await self.process_unshipped_goods()


if __name__ == "__main__":
    unshipped_goods = OrderReshipment(settings.TOKEN, "Name", 12)
    final_result = asyncio.run(unshipped_goods.main())
    print(final_result)
