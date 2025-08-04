from pprint import pprint

from APIWildberries.statistics import StatisticWB
from settings import get_wb_tokens, Setting
import asyncio
class SupplierIncomesService:
    def __init__(self):
        self.statistics_wb = StatisticWB

    async def get_supplier_incomes_data(self):
        tokens = await get_wb_tokens()
        all_accounts_data = []
        tasks = []
        for account, token in tokens.items():
            day = "2025-07-20"
            print(day)
            print(account)
            task = asyncio.create_task(self.statistics_wb(token=token, account=account).get_product_incomes_data(day=day))
            tasks.append(task)

        gather_result = await asyncio.gather(*tasks)

        for res in gather_result:
            all_accounts_data.extend(res)

        pprint(all_accounts_data)


