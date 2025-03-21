import datetime
from response import AsyncHttpClient, parse_json, HttpClient


class Tariffs:
    pass


class CommissionTariffs:
    def __init__(self, token):
        self.url = "https://common-api.wildberries.ru/api/v1/tariffs/{}"
        self.headers = {
            "Authorization": token,
            'Content-Type': 'application/json'}
        self.async_client = AsyncHttpClient(retries=10, delay=63)
        self.sync_client = HttpClient(delay=63)

    def get_commission_on_subject(self, subject_names) -> dict:
        url = self.url.format("commission")
        result_commission_data = {}
        response = self.sync_client.get(url, headers=self.headers)
        response_json = parse_json(response)
        for subject_name in subject_names:
            for i in response_json["report"]:
                if i["subjectName"] == subject_name:
                    result_commission_data[subject_name] = i['kgvpMarketplace']
                    break
        return result_commission_data

    async def get_commission_on_subject_async(self, subject_names) -> dict | None:
        url = self.url.format("commission")
        result_commission_data = {}
        response = await self.async_client.get(url, headers=self.headers)
        response_result = parse_json(response)
        for subject_name in subject_names:
            for i in response_result["report"]:
                if i["subjectName"] == subject_name:
                    result_commission_data[subject_name] = i['kgvpMarketplace']
                    break
        return result_commission_data if result_commission_data else None

    def get_tariffs_box_from_marketplace(self, date: datetime.date.today() = datetime.date.today()) -> dict or None:
        url = self.url.format("box")
        params = {"date": date}
        response = self.sync_client.get(url=url, headers=self.headers, params=params)
        response_json = parse_json(response)
        for warehouse_data in response_json["response"]["data"]["warehouseList"]:
            if warehouse_data["warehouseName"] == "Маркетплейс":
                current_tariffs_data = {'boxDeliveryBase': warehouse_data['boxDeliveryBase'],
                                        'boxDeliveryLiter': warehouse_data['boxDeliveryLiter']}

                return current_tariffs_data  # 'boxDeliveryBase': '...', 'boxDeliveryLiter': '...'

        else:
            return None

    async def get_tariffs_box_from_marketplace_async(self) -> dict or None:
        url = self.url.format("box")

        date = str(datetime.date.today())
        params = {"date": date}
        response = await self.async_client.get(url=url, headers=self.headers, params=params)
        response_result = parse_json(response)
        for warehouse_data in response_result["response"]["data"]["warehouseList"]:
            if warehouse_data["warehouseName"] == "Маркетплейс":
                current_tariffs_data = {'boxDeliveryBase': warehouse_data['boxDeliveryBase'],
                                        'boxDeliveryLiter': warehouse_data['boxDeliveryLiter']}
                return current_tariffs_data  # 'boxDeliveryBase': '...', 'boxDeliveryLiter': '...'
            else:
                return None
