import asyncio
import datetime
from APIWildberries.marketplace import AssemblyTasksMarketplaceWB, SupplyFulfillmentBySeller
from DATABASE.database import Database
from DATABASE.postgresql.repositories.assembly_task import AssemblyTaskTable
from DATABASE.postgresql.repositories.status_assembly_task import StatusAssemblyTaskTable
from googlesheet import PCGoogleSheet
from settings import get_wb_tokens, Setting
from utils import convert_to_moscow_date, what_stage, elapsed_number_of_hours

from logger import app_logger as logger


class AssemblyTaskService:

    async def get_supply_data_by_account(self, account, data, token):
        result_data = []
        supply_fulfillment_by_seller = SupplyFulfillmentBySeller(account=account, token=token)
        for supply_id in data:
            result = await supply_fulfillment_by_seller.get_supply_data(supply_id)
            if result is not None:
                result_data.append(
                    (result['id'],
                     account,
                     result['name'],
                     result['destinationOfficeId'],
                     result['cargoType'],
                     result['done'],
                     convert_to_moscow_date(result['createdAt']),
                     convert_to_moscow_date(result['closedAt']),
                     convert_to_moscow_date(result['scanDt']),
                     convert_to_moscow_date(result['rejectDt']),
                     result['rejectReason'],
                     datetime.datetime.today()
                     )
                )
        return result_data

    async def actualize_supply_data_in_db(self):
        tokens = await get_wb_tokens()
        data_to_update = []

        async with Database() as db:
            async with db.acquire() as connection:
                supply_data = await AssemblyTaskTable(db=connection).get_supply_data()

        tasks = []
        for account, data in supply_data.items():
            print(account, len(data))
            token = tokens[account]
            task = asyncio.create_task(self.get_supply_data_by_account(token=token, account=account, data=data))
            tasks.append(task)

        gather_result = await asyncio.gather(*tasks)

        for gr in gather_result:
            data_to_update.extend(gr)
        # обновляем данные по поставкам в бд  supply_fulfillment_by_seller
        async with Database() as db:
            async with db.acquire() as connection:
                await AssemblyTaskTable(db=connection).update_supply_data(data_to_update=data_to_update)

    async def actualize_assembly_tasks_from_db(self):
        """Актуализация сборочных заданий с WB API в бд assembly_task """
        tokens = await get_wb_tokens()
        date_from = str(datetime.datetime.today().date() - datetime.timedelta(days=1))
        tasks = []
        #  получаем данные по сбор задания с вб апи
        for account, token in tokens.items():
            assembly_task_wb = AssemblyTasksMarketplaceWB(account=account, token=token)
            task = asyncio.create_task(assembly_task_wb.get_actually_info_by_assembly_tasks(date_from=date_from))  # получение сборочных заданий c wb
            tasks.append(task)

        together_result = await asyncio.gather(*tasks)
        logger.info("получили данные")
        ass_task_data = []
        for assembly_tasks_response in together_result:
            for account, as_tasks in assembly_tasks_response.items():
                for as_task in as_tasks:
                    address_data = as_task.get('address') or {}
                    ass_task_data.append(
                        (
                            as_task['id'],
                            as_task['nmId'],
                            as_task['article'],
                            convert_to_moscow_date(as_task['createdAt']),
                            convert_to_moscow_date(as_task['createdAt']),
                            as_task['supplyId'],
                            as_task['orderUid'],
                            as_task['rid'],
                            as_task['scanPrice'],  # scan_price
                            as_task['colorCode'],  # color_code
                            as_task['warehouseId'],  # warehouse_id
                            as_task['officeId'],  # office_id
                            as_task['chrtId'],  # chrt_id
                            as_task['price'],  # price
                            as_task['convertedPrice'],  # converted_price
                            as_task['currencyCode'],  # currency_code
                            as_task['convertedCurrencyCode'],  # converted_currency_code
                            as_task['cargoType'],  # cargo_type
                            address_data.get('fullAddress'),  # full_address
                            address_data.get('longitude'),  # longitude
                            address_data.get('latitude'),  # latitude
                            as_task['isZeroOrder']
                        )
                    )

        async with Database() as connection:
            assembly_task_db = AssemblyTaskTable(db=connection)
            await assembly_task_db.add_data(ass_task_data)

    async def actualize_status_assembly_tasks_db(self):
        """Актуализация статусов по сборочным заданиям в БД"""
        async with Database() as connection:
            assembly_task_db = AssemblyTaskTable(db=connection)
            assembly_tasks_db_result = await assembly_task_db.get_data()

        assembly_tasks_by_account = {}
        for atc in assembly_tasks_db_result:
            account = atc['account']
            task_id = atc['task_id']
            if account not in assembly_tasks_by_account:
                assembly_tasks_by_account[account] = []
            assembly_tasks_by_account[account].append(task_id)
        tasks_status = []
        for account, task_ids in assembly_tasks_by_account.items():
            tokens = await get_wb_tokens()
            assembly_task_wb = AssemblyTasksMarketplaceWB(account=account, token=tokens[account.capitalize()])
            task_status = asyncio.create_task(assembly_task_wb.get_status_assembly_task(task_ids))
            tasks_status.append(task_status)

        gather_tasks_status_result = await asyncio.gather(*tasks_status)
        records_for_update = []
        update_datetime = datetime.datetime.today()
        for results in gather_tasks_status_result:
            for res in results:
                records_for_update.append(
                    (res['id'], res['supplierStatus'], res['wbStatus'], update_datetime)
                )

        async with Database() as connection:
            status_assembly_task = StatusAssemblyTaskTable(db=connection)
            await status_assembly_task.update_data(data=records_for_update)
            await status_assembly_task.update_historical_statuses_of_assembly_tasks(data=records_for_update)

    async def add_assembly_tasks_by_wild_from_table(self):
        logger.info("Актуализация сборочных заданий с WB API в бд assembly_task")
        await self.actualize_assembly_tasks_from_db()
        logger.info("Актуализация статусов по сборочным заданиям в БД")
        logger.info("Сбор данных по всем сборочным заданиям и их отменам")
        current_time = str(datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        await self.actualize_status_assembly_tasks_db()
        async with Database() as connection:
            status_assembly_task = StatusAssemblyTaskTable(db=connection)
            wild_count_cancel_data = await status_assembly_task.get_count_status_data_by_wild()
            check_metawilds_data = await self.check_metawild()
            metawilds_data, betawilds_list = check_metawilds_data['metawilds_data'], check_metawilds_data['betawild_list']

            data_to_update_from_table = {}
            metawilds_data_to_update_from_table = {}
            list_metawilds_data_to_update_from_table = []
            for db_data in wild_count_cancel_data:
                local_vendor_code = db_data['local_vendor_code']
                cancels = db_data['canceled_count']
                all_task_count = db_data['total_rows']

                if local_vendor_code not in data_to_update_from_table:
                    data_to_update_from_table[local_vendor_code] = {"Заказы": 0, "Отмены": 0}
                data_to_update_from_table[local_vendor_code]['Заказы'] += all_task_count
                data_to_update_from_table[local_vendor_code]['Отмены'] += cancels

                if local_vendor_code in betawilds_list:
                    for m_wild, b_wild_data in metawilds_data.items():
                        if local_vendor_code in b_wild_data:
                            to_multiply = b_wild_data[local_vendor_code]
                            if m_wild not in metawilds_data_to_update_from_table:
                                metawilds_data_to_update_from_table[m_wild] = {"Заказы-наборы": 0, "Отмены-наборы": 0}
                            metawilds_data_to_update_from_table[m_wild]["Заказы-наборы"] += all_task_count * to_multiply
                            metawilds_data_to_update_from_table[m_wild]['Отмены-наборы'] += cancels * to_multiply

            for metawild, m_data in metawilds_data_to_update_from_table.items():
                if metawild in data_to_update_from_table:
                    orders = data_to_update_from_table[metawild]['Заказы']
                    cancels = data_to_update_from_table[metawild]['Отмены']
                    metawilds_data_to_update_from_table[metawild]["Заказы-наборы"] += orders
                    metawilds_data_to_update_from_table[metawild]["Отмены-наборы"] += cancels

            for metawild, m_data in metawilds_data_to_update_from_table.items():
                list_metawilds_data_to_update_from_table.append(
                    {"Наборы": metawild, "Заказы-наборы": m_data["Заказы-наборы"], "Отмены-наборы": m_data["Отмены-наборы"]}
                )

            logger.info("Актуализация данных в таблице Сводка(auto)")
            try:
                gs_connect = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().PC_NEW_SHEET,
                                           spreadsheet=Setting().PC_NEW_SPREADSHEET)
                await gs_connect.add_data_to_count_list(dict_data=data_to_update_from_table, index_row='wild')
                await gs_connect.test_update(data_to_update=list_metawilds_data_to_update_from_table, header_id="Наборы")
                await gs_connect.add_current_time(current_time=current_time)
                logger.info(f"Данные в таблице {Setting().PC_NEW_SPREADSHEET}, лист Сводка(auto) обновлены")
            except Exception as e:
                logger.warning(f"{e} Ошибка актуализации данных по сводке в таблице {Setting().PC_NEW_SPREADSHEET}")

            try:
                gs_connect2 = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().PC_NEW_SHEET,
                                            spreadsheet=Setting().PC_NEW_SPREADSHEET2)
                await gs_connect2.add_data_to_count_list(dict_data=data_to_update_from_table, index_row='wild')
                await gs_connect2.test_update(data_to_update=list_metawilds_data_to_update_from_table, header_id="Наборы")
                await gs_connect2.add_current_time(current_time=current_time)
                logger.info(f"Данные в таблице {Setting().PC_NEW_SPREADSHEET2}, лист Сводка(auto) обновлены")
            except Exception as e:
                logger.warning(f"{e} Ошибка актуализации данных по сводке в таблице {Setting().PC_NEW_SPREADSHEET2}")

    async def last_current_assembly_tasks(self):
        # не используется
        data_to_update = []
        async with Database() as connection:
            status_assembly_task = StatusAssemblyTaskTable(db=connection)
            results = await status_assembly_task.get_last_assembly_tasks()

            for res in results:
                account = res['account']
                task_id = res['task_id']
                wild = res['local_vendor_code']
                wb_status = res['wb_status']
                supplier_status = res['supplier_status']
                wb_created_at = str(res['wb_created_at'])

                data_to_update.append(
                    {'id': task_id,
                     'wild': wild,
                     'Дата': wb_created_at,
                     'Статус WB': wb_status,
                     'Статус продавца': supplier_status,
                     'Стадия': what_stage(wb_status, supplier_status),
                     'ЛК': account,
                     'Прошло часов': elapsed_number_of_hours(wb_created_at)},
                )
        logger.info("Отформатировали данные для обновления в таблице")
        gs_connect = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().ASSEMBLY_TASK_SHEET,
                                   spreadsheet=Setting().HANGING_SPREADSHEET)
        await gs_connect.test_update(data_to_update=data_to_update)

    async def sum_assembly_task_status(self):
        state_data_to_update = []
        hours_data_to_update = []
        async with Database() as connection:
            status_assembly_task = StatusAssemblyTaskTable(db=connection)
            db_state_result = await status_assembly_task.get_group_state_data_by_wild()
            db_hours_result = await status_assembly_task.get_group_hours_data_by_wild()
            for res in db_state_result:
                state_data_to_update.append(
                    {
                        "ЛК": res['account'],
                        "wild": res['local_vendor_code'],
                        "Новые": res['new_assembly_t'],
                        "На сборке": res['on_assembly'],
                        "В доставке": res['in_delivery'],
                        "Отменен": res['canceled_count'],
                        "Отсортирован": res['sorted_count']
                    }
                )
            for res in db_hours_result:
                hours_data_to_update.append(
                    {
                        "ЛК": res['account'],
                        "wild": res['local_vendor_code'],
                        "24 - 48": int(res['24-48']),
                        "48 - 72": int(res['48-72']),
                        "72 - 96": int(res['72-96']),
                        "96 - 120": int(res['96-120']),
                        "120 - 144": int(res['120-144']),
                        "144 - 168": int(res['144-168']),
                        "168 - 192": int(res['168-192']),
                        "192 - 216": int(res['192-216']),
                        "216 - 240": int(res['216-240'])
                    }
                )
        gs_connect_state = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet="Сборочные задания. СОСТОЯНИЕ (auto)",
                                         spreadsheet=Setting().HANGING_SPREADSHEET)
        gs_connect_hours = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet="Сборочные задания.ЧАСЫ(auto)",
                                         spreadsheet=Setting().HANGING_SPREADSHEET)
        logger.info(f'state_data_to_update : {state_data_to_update[0:5]}')
        logger.info("<............................>")
        logger.info(f'\nhours_data_to_update : {hours_data_to_update[0:5]}')
        logger.info("<............................>")

        await gs_connect_state.update_data_by_wild_and_account(data_to_update=state_data_to_update)
        await gs_connect_hours.update_data_by_wild_and_account(data_to_update=hours_data_to_update)

    async def check_metawild(self):
        gs_service = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet="Расчет по наборам",
                                   spreadsheet=Setting().PC_NEW_SPREADSHEET2)
        result = await gs_service.get_metawild_data()
        return result
