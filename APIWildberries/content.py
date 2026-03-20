import json
from logger import app_logger as logger
from utils import add_data_for_nm_ids, add_data_from_warehouse, process_local_vendor_code
from response import HttpClient, parse_json, AsyncHttpClient


class Content:
    """API Цены и товары"""
    pass


class ListOfCardsContent:
    """API Список товаров """

    def __init__(self, token):
        self.url = "https://content-api.wildberries.ru/content/v2/get/cards/{}"
        self.update_url = "https://content-api.wildberries.ru/content/v2/cards/{}"
        self.token = token
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'}
        self.sync_client = HttpClient(retries=10, delay=63)
        self.async_client = AsyncHttpClient(retries=10, delay=63)

    def get_list_of_cards(self, nm_ids_list: list, limit: int = 1, eng_json_data: bool = False,
                          only_edits_data=False, add_data_in_db=True, account=None) -> json:
        """Получение всех карточек  по совпадению с nm_ids_list"""
        nm_ids_list_for_edit = [*nm_ids_list]
        url = self.url.format("list")
        card_result_for_match = {}
        nm_ids_data_for_database = {}
        data_for_warehouse = {}
        json_obj = {"settings": {"cursor": {"limit": limit}, "filter": {"withPhoto": -1}}}
        count = 0
        while True:
            count += 1
            response = self.sync_client.post(url, headers=self.headers, json=json_obj)
            request_wb = parse_json(response)
            for card in request_wb["cards"]:
                if eng_json_data is False:

                    if card["nmID"] in nm_ids_list_for_edit:
                        # добавляем в словарь данные по карточке по ключу артикула на русском
                        card_result_for_match[card["nmID"]] = {
                            "Артикул": card["nmID"],
                            "Текущая\nДлина (см)": card["dimensions"]["length"],
                            "Текущая\nШирина (см)": card["dimensions"]["width"],
                            "Текущая\nВысота (см)": card["dimensions"]["height"],
                            "Предмет": card["subjectName"],
                            "Баркод": card["sizes"][0]["skus"][-1],
                            "wild": process_local_vendor_code(card["vendorCode"]),
                            "vendor_code": card["vendorCode"],
                            "account": account,
                            "chrt_id": card["sizes"]["chrtID"],
                        }
                        if only_edits_data is False:
                            photo = "НЕТ"
                            if "photos" in card:
                                photo = card["photos"][0]["tm"]

                            card_result_for_match[card["nmID"]].update({
                                "Фото": photo,
                                # для таблицы будет использоваться последний баркод из списка
                            })
                        # добавляем данные по размерам в БД
                        nm_ids_data_for_database[str(card["nmID"])] = {
                            "sizes": card["sizes"],
                            "vendorCode": card["vendorCode"],
                        }

                        # добавляем данные по skus с ключом кабинета и артикула
                        if account not in data_for_warehouse.keys():
                            data_for_warehouse[account] = {}
                        data_for_warehouse[account].update({str(card["nmID"]): {"skus": card["sizes"][0]["skus"]}})

                        nm_ids_list_for_edit.remove(card["nmID"])

                if len(nm_ids_list_for_edit) == 0:
                    break

            if request_wb["cursor"]["total"] < limit or len(nm_ids_list_for_edit) == 0:
                logger.info(f'total: {request_wb["cursor"]["total"]}')
                break

            else:
                update_data = {
                    "updatedAt": request_wb["cursor"]["updatedAt"],
                    "nmID": request_wb["cursor"]["nmID"]
                }

                json_obj["settings"]["cursor"].update(update_data)

        # добавляем данные по размерам и баркодам в БД
        if add_data_in_db is True:
            add_data_for_nm_ids(nm_ids_data_for_database)
            add_data_from_warehouse(data_for_warehouse)
        logger.info("get_list_of_cards")
        # plogger.info(card_result_for_match)
        if len(nm_ids_list_for_edit) > 0:
            logger.info("if len(nm_ids_list_for_edit) > 0:")
            if only_edits_data is False:
                logger.info("if only_edits_data is False:")
                for nm_id in nm_ids_list_for_edit:
                    card_result_for_match[nm_id] = {
                        "Артикул": nm_id,
                        "Текущая\nДлина (см)": "не найдено",
                        "Текущая\nШирина (см)": "не найдено",
                        "Текущая\nВысота (см)": "не найдено",
                        "Предмет": "не найдено",
                        "Баркод": "не найдено",
                        "wild": "не найдено",
                        "vendor_code": "не найдено",
                        "account": account,
                        "Фото": "НЕТ",
                    }
        # print(card_result_for_match)
        return card_result_for_match

    async def get_list_of_cards_async(self, nm_ids_list: list, limit: int = 100,
                                      account=None) -> json:
        """Получение всех карточек  по совпадению с nm_ids_list"""
        nm_ids_list_for_edit = [*nm_ids_list]
        url = self.url.format("list")
        card_result_for_match = {}
        json_obj = {"settings": {"cursor": {"limit": limit}, "filter": {"withPhoto": -1}}}
        # данные для пагинации списков с карточками
        total = 1
        updated_at = None
        cursor_nm_id = None
        while True:
            logger.info(f"запрос для {account}")
            response = await self.async_client.post(url, headers=self.headers, json=json_obj)
            response_result = parse_json(response)
            total = response_result["cursor"]["total"]
            if total == 0:
                break
            updated_at = response_result["cursor"]["updatedAt"]
            cursor_nm_id = response_result["cursor"]["nmID"]
            for card in response_result["cards"]:
                if card["nmID"] in nm_ids_list_for_edit:
                    # добавляем в словарь данные по карточке по ключу артикула на русском
                    card_result_for_match[card["nmID"]] = {
                        "article_id": card["nmID"],
                        "length": card["dimensions"]["length"],
                        "width": card["dimensions"]["width"],
                        "height": card["dimensions"]["height"],
                        "subject_name": card["subjectName"],
                        "barcode": card["sizes"][0]["skus"][-1],
                        "local_vendor_code": process_local_vendor_code(card["vendorCode"]),
                        "vendor_code": card["vendorCode"],
                        "account": account,
                        "skus": card["sizes"][0]["skus"],
                        "weight_brutto": card["dimensions"]["weightBrutto"],
                        "chrt_id": card["sizes"][0]["chrtID"],
                        "wb_name": card.get("title"),
                        "wb_description": card.get("description"),
                        "vat_rate": self.extract_vat_rate(card),
                    }
                    photo = "НЕТ"
                    if "photos" in card:
                        photo = card["photos"][0]["tm"]
                    card_result_for_match[card["nmID"]].update({
                        "photo_link": photo,
                    })
                    # удаление артикула найденного из полученного списка
                    nm_ids_list_for_edit.remove(card["nmID"])
                # остановить поиск если все артикулы в списке для поиска закончены
                if len(nm_ids_list_for_edit) == 0:
                    break
            if total < limit or len(nm_ids_list_for_edit) == 0:

                logger.info(f"account: {account} total: {total}")
                break
            else:
                update_data = {
                    "updatedAt": updated_at,
                    "nmID": cursor_nm_id
                }
                json_obj["settings"]["cursor"].update(update_data)
        logger.info(f"account: {account} len(card_result_for_match): {len(card_result_for_match)}")
        logger.info("Невалидные артикулы в запросе:")
        logger.info(f"nm_ids_list_for_edit : {nm_ids_list_for_edit}")
        return card_result_for_match

    async def get_all_list_of_cards_async(self, limit: int = 100, account=None, trash=False) -> json:
        """Получение всех карточек по совпадению с nm_ids_list"""
        url_path = "list"
        cursor_path = "updatedAt"
        if trash:
            url_path = "trash"
            cursor_path = "trashedAt"

        url = self.url.format(url_path)
        card_result_for_match = {}
        json_obj = {"settings": {"cursor": {"limit": limit}, "filter": {"withPhoto": -1}}}
        # данные для пагинации списков с карточками
        # TODO Нужны ли данные переменные?
        total = 1
        updated_at = None
        cursor_nm_id = None
        while True:
            response = await self.async_client.post(url, headers=self.headers, json=json_obj)
            response_result = parse_json(response)
            total = response_result["cursor"]["total"]

            updated_at = response_result["cursor"][cursor_path]
            cursor_nm_id = response_result["cursor"]["nmID"]

            for card in response_result["cards"]:
                # добавляем в словарь данные по карточке по ключу артикула на русском
                card_result_for_match[card["nmID"]] = {
                    "article_id": card["nmID"],
                    "length": card["dimensions"]["length"],
                    "width": card["dimensions"]["width"],
                    "height": card["dimensions"]["height"],
                    "subject_name": card["subjectName"],
                    "barcode": card["sizes"][0]["skus"][-1],
                    "local_vendor_code": process_local_vendor_code(card["vendorCode"]),
                    "vendor_code": card["vendorCode"],
                    "account": account,
                    "skus": card["sizes"][0]["skus"],
                    # "photo_link": card["photos"][0]["tm"] if "photos" in card else "НЕТ"
                }
                photo = "НЕТ"
                if "photos" in card:
                    photo = card["photos"][0]["tm"]
                card_result_for_match[card["nmID"]].update({"photo_link": photo, })
            if total < limit:
                logger.info(f"account: {account} total: {total}")
                break
            else:
                update_data = {cursor_path: updated_at, "nmID": cursor_nm_id}
                json_obj["settings"]["cursor"].update(update_data)
        logger.info(f"account: {account} ,len(card_result_for_match): {len(card_result_for_match)}")
        return card_result_for_match

    @staticmethod
    def extract_vat_rate(card: dict) -> int | None:
        """Извлечь значение НДС из характеристик карточки товара."""
        vat_char_id = 15001405
        
        value = next(
            (
                ch["value"]
                for ch in card.get("characteristics", []) 
                if ch.get("id", -1) == vat_char_id
            )
        , None)

        if value and isinstance(value, list):
            try:
                return int(value[0])
            except:
                return None
