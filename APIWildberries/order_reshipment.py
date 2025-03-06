import asyncio
import datetime
from typing import Set, Tuple, Any, Dict, List
from utils import process_local_vendor_code
from response import AsyncHttpClient, parse_json
from settings import settings
from logger import app_logger as logger
from DATABASE.database import Database
from DATABASE.postgresql.repositories.card_data import CardData


class OrderReshipment:

    def __init__(self, token: str, account: str, hours: int) -> None:
        self.url_orders: str = "https://marketplace-api.wildberries.ru/api/v3/supplies/orders/reshipment"
        self.url_params_orders: str = "https://marketplace-api.wildberries.ru/api/v3/orders/status"
        self.url_time_start: str = "https://marketplace-api.wildberries.ru/api/v3/supplies/"
        self.url_get_name: str = "https://common-api.wildberries.ru/api/v1/seller-info"
        self.async_client: AsyncHttpClient = AsyncHttpClient(retries=10, delay=63)
        self.headers: Dict[str, str] = {
            "Authorization": token,
            "Content-Type": "application/json"
        }
        self.account: str = account
        self.hours = hours

    async def get_orders(self) -> Tuple[Set[Any], Set[Any]]:
        """
        Получить заказы и извлечь идентификаторы заказов и поставок.
        Returns:
            Tuple[Set[Any], Set[Any]]: Кортеж из двух множеств — идентификаторов заказов и поставок.
        """
        logger.info("Получение заказов")
        response = await self.async_client.get(self.url_orders, headers=self.headers)
        response_json = parse_json(response)
        logger.info("Извлечение идентификаторов заказов и поставок")
        order_ids: Set[Any] = {data['orderId'] for data in response_json['orders']}
        supply_ids: Set[Any] = {data['supplyId'] for data in response_json['orders']}
        return order_ids, supply_ids

    @staticmethod
    def filter_orders_waiting_status(filter_orders, orders):
        return [{order["id"]: process_local_vendor_code(order["article"]), "nm_id": order["nmId"]} for order in orders
                if
                order["id"] in filter_orders]

    async def get_name_to_article(self, orders):
        article_ids = list({order["nm_id"] for order in orders})
        async with Database() as connection:
            response_card_data = await CardData(db=connection).get_subject_name_to_article(article_ids)
            response_card_data = {card_data["article_id"]: card_data["subject_name"] for card_data in
                                  response_card_data}
            for order in orders:
                order["name"] = response_card_data.get(order["nm_id"], "Неизвестно")
        return orders

    async def get_wild_number(self, supply_ids, filter_orders):
        response = await self.async_client.get(
            url=f"{self.url_time_start}{supply_ids}/orders", headers=self.headers)
        response_json = parse_json(response)
        result = self.filter_orders_waiting_status(filter_orders, response_json["orders"])
        await self.get_name_to_article(result)
        return result

    async def get_information_to_orders(self, orders: Set[Any]) -> List[int]:
        """
        Получить дополнительную информацию для переданных заказов.
        Args:
            orders (Set[Any]): Множество идентификаторов заказов.
        Returns:
            List[Any]: Список идентификаторов заказов, статус которых равен "waiting".
        """
        logger.info("Получение дополнительной информации о заказах")
        params = {"orders": list(orders)}
        response = await self.async_client.post(self.url_params_orders, json=params, headers=self.headers)
        response_json = parse_json(response)
        logger.info("Извлечение идентификаторов заказов, статус которых равен 'waiting'")
        return [data["id"] for data in response_json["orders"] if data.get("wbStatus") == "waiting"]

    async def get_full_information(self, supplies: Set[Any]) -> Dict[Any, Any]:
        """
        Получить полную информацию для каждой поставки.
        Args:
            supplies (Set[Any]): Множество идентификаторов поставок.
        Returns:
            Dict[Any, Any]: Словарь, где ключ — идентификатор поставки, а значение — данные о поставке.
        """
        full_info: Dict[Any, Any] = {}
        logger.info("Получение полной информации о поставках")
        for supply_id in supplies:
            response = await self.async_client.get(url=f"{self.url_time_start}{supply_id}", headers=self.headers)
            response_json = parse_json(response)
            full_info[supply_id] = response_json
        return full_info

    def filter_data_by_scanDt(self, data: Dict[Any, Dict[str, Any]], orders: List[int], account: str) -> Dict[
        Any, Dict[str, Any]]:
        """
        Отфильтровать данные на основе временной метки 'scanDt' и добавить ключ с разницей во времени (в минутах).
        Сохраняются записи, у которых разница между текущим временем (UTC)
        и 'scanDt' больше или равна заданному количеству часов.
        Args:
            data (Dict[Any, Dict[str, Any]]): Словарь с данными, содержащими ключ 'scanDt'.
            hours (int, optional): Порог в часах. По умолчанию 12.
            orders List[int] : Список идентификаторов заказов
            account str: Наименование аккаунта
        Returns:
            Dict[Any, Dict[str, Any]]: Отфильтрованные данные с добавленным ключом 'time_diff_minutes'.
        """
        logger.info("Фильтрация данных по времени")
        now = datetime.datetime.now(datetime.timezone.utc)
        threshold = datetime.timedelta(hours=self.hours)

        def parse_datetime(dt_str: str) -> datetime.datetime:
            """
            Преобразовать строку даты в объект datetime с часовым поясом UTC.
            Args:
                dt_str (str): Строка даты в формате "%Y-%m-%dT%H:%M:%SZ".
            Returns:
                datetime.datetime: Объект datetime с часовым поясом UTC.
            """
            return datetime.datetime.strptime(dt_str, "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=datetime.timezone.utc) + datetime.timedelta(hours=3)

        filtered_data: Dict[Any, Dict[str, Any]] = {}
        for key, value in data.items():
            scan_dt = parse_datetime(value['scanDt'])
            time_diff = now - scan_dt
            if time_diff >= threshold:
                value['time_diff_minutes'] = str(int(time_diff.total_seconds() / 3600 + 0.5))
                value["orders"] = orders
                value["account"] = account
                value["scanDt"] = scan_dt
                filtered_data[key] = value

        return filtered_data

    async def add_wild_id_to_orders_number(self, filtered_info: Dict[Any, Dict[str, Any]]):
        for key, value in filtered_info.items():
            value["orders"] = await self.get_wild_number(key, value['orders'])

        return filtered_info

    async def process_unshipped_goods(self) -> Dict[Any, Any]:
        """
        Обработать неотгруженные товары: получить заказы, дополнительную информацию,
        полную информацию о поставках, выполнить фильтрацию и объединить результаты.
        Returns:
            Dict[Any, Any]: Итоговые данные, включающие отфильтрованную информацию о поставках и заказы.
        """
        order_ids, supply_ids = await self.get_orders()
        if not supply_ids:
            logger.info("Нет неотгруженных товаров")
            return {}
        logger.info(f"Количество заказов: {len(order_ids)}, количество поставок: {len(supply_ids)}")
        order_status: List[int] = await self.get_information_to_orders(order_ids)
        logger.info("Получение полной информации о поставках")
        full_info = await self.get_full_information(supply_ids)
        logger.info("Фильтрация данных по разнице во времени 12 часов")
        filtered_info = self.filter_data_by_scanDt(full_info, order_status, self.account)
        filtered_info = await self.add_wild_id_to_orders_number(filtered_info)
        logger.info("Объединение результатов")
        return filtered_info

    async def main(self) -> Dict[Any, Any]:
        """
        Основной метод для выполнения обработки неотгруженных товаров.
        Returns:
            Dict[Any, Any]: Результат выполнения обработки.
        """
        logger.info(f"Начало обработки неотгруженных товаров аккаунта : {self.account}")
        return await self.process_unshipped_goods()


if __name__ == "__main__":
    unshipped_goods = OrderReshipment(settings.TOKEN, "Name", 12)
    final_result = asyncio.run(unshipped_goods.main())
    print(final_result)
