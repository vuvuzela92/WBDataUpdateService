import time

from googlesheet import PCGoogleSheet
from APIWildberries.order_reshipment import OrderReshipment
from settings import settings, get_wb_tokens
import asyncio
from gspread.cell import Cell
from datetime import datetime
from logger import app_logger as logger


class UnshippingGoods:
    UPDATE_FIELDS = [
        "АРТИКУЛ",
        "WILD",
        "Название предмета",
        "Номер задания",
        "Номер поставки",
        "Дата сканирования поставки",
        "Время скан. поставки",
        "Название магазина",
        "Сколько времени прошло с момента сканирования поставки"
    ]

    @staticmethod
    def get_sheet_and_column_after_status_time():
        """
        Инициализирует подключение к Google таблице и извлекает название столбца,
        который идет непосредственно после столбца "Время статуса".
        Возвращает:
            tuple: (sheet_object, next_column_name)
                   sheet_object - объект таблицы (gs_connect),
                   next_column_name - название следующего столбца (или None, если его нет)
        """
        logger.info("Подключение Google таблице и извлечение времени для отслеживания статуса")
        gs_connect = PCGoogleSheet(
            creds_json=settings.CREEDS_FILE_NAME,
            sheet=settings.ASSEMBLY_TASKS_TEST_SHEET,
            spreadsheet=settings.ASSEMBLY_TASKS_TEST_SPREADSHEET
        ).sheet
        headers = gs_connect.row_values(1)
        try:
            index_status_time = headers.index("Время статуса")
        except ValueError:
            logger.error('Столбец "Время статуса" не найден в таблице')
            raise ValueError('Столбец "Время статуса" не найден в таблице')
        next_column = headers[index_status_time + 1] if index_status_time + 1 < len(headers) else None
        return next_column, gs_connect

    @staticmethod
    def get_headers_mapping(worksheet):
        """
        Получает отображение заголовков таблицы (имя заголовка -> номер колонки).
        Пропускает пустые заголовки.
        """
        logger.info("Получение заголовков, пропуск пустых заголовков")
        headers = worksheet.row_values(1)
        return {header: index + 1 for index, header in enumerate(headers) if header}

    def get_update_headers_mapping(self, worksheet):
        """
        Формирует mapping только для тех колонок, которые указаны в UPDATE_FIELDS.
        """
        logger.info("Формируем словарь только с теми заголовками которые указаны в атрибуте класса")
        full_mapping = self.get_headers_mapping(worksheet)
        return {field: full_mapping[field] for field in self.UPDATE_FIELDS if field in full_mapping}

    @staticmethod
    def format_datetime(scan_dt: datetime):
        """
        Преобразует дату и время в нужные строковые форматы.
        Возвращает кортеж (дата, время) в формате dd.mm.yyyy и HH:MM:SS.
        """
        return scan_dt.strftime("%d.%m.%Y"), scan_dt.strftime("%H:%M:%S")

    def build_row_data(self, delivery_number: str, record: dict, wild_key: str, task_number: str, nm_id: int, name: str,
                       col_index: dict) -> dict:
        """
        Формирует словарь значений для строки, где ключ – это номер колонки из col_index.
        В результирующем словаре данные заполняются согласно полям таблицы.
        """
        logger.info(f"Формирование строки для записи в google таблицу {nm_id}")
        scan_dt = record.get('scanDt')
        scan_date, scan_time = self.format_datetime(scan_dt) if scan_dt else ("", "")
        row_data = {
            "АРТИКУЛ": int(nm_id),
            "WILD": wild_key,
            "Название предмета": name,
            "Номер задания": task_number,
            "Номер поставки": delivery_number,
            "Дата сканирования поставки": scan_date,
            "Время скан. поставки": scan_time,
            "Название магазина": record.get('account', ''),
            "Сколько времени прошло с момента сканирования поставки": int(record.get('time_diff_minutes', ''))
        }
        return {col_index[key]: row_data[key] for key in row_data if key in col_index}

    def get_existing_rows_mapping(self, worksheet, col_index: dict) -> tuple:
        """
        Формирует отображение существующих строк по ключу (Номер задания, Номер поставки).
        Возвращает:
          - mapping: словарь {(task_number, delivery_number): номер_строки}
          - existing_rows: множество номеров всех найденных строк
        """
        logger.info("Получаем Номер задания, Номер поставки для сравнения строк для обновления и записи")
        data = worksheet.get_all_values()
        mapping = {}
        existing_rows = set()
        task_col = col_index.get("Номер задания")
        delivery_col = col_index.get("Номер поставки")
        if not task_col or not delivery_col:
            return mapping, existing_rows

        for i, row in enumerate(data[1:], start=2):
            if len(row) >= max(task_col, delivery_col):
                key = (row[task_col - 1], row[delivery_col - 1])
                mapping[key] = i
                existing_rows.add(i)
        return mapping, existing_rows

    def process_record_batch(self, col_index: dict, delivery_number: str, record: dict,
                             existing_mapping: dict, update_cells_list: list,
                             new_rows_list: list, valid_rows: set, total_columns: int):
        """
        Обрабатывает каждый заказ (каждый элемент в списке orders):
          - Если строка с уникальным ключом (Номер задания, Номер поставки) существует, подготавливает обновление ячеек.
          - Если такой строки нет – формирует новую строку фиксированной длины total_columns.
        """
        logger.info("Обработка каждого заказа для обновления существующих строк, и записи новых")
        for order in record.get('orders', []):
            task_number, wild_key = next(iter(order.items()))
            nm_id, name = order["nm_id"], order["name"]
            row_data = self.build_row_data(delivery_number, record, wild_key, task_number, nm_id, name, col_index)
            key = (str(task_number), delivery_number)
            if key in existing_mapping:
                row_number = existing_mapping[key]
                valid_rows.add(row_number)
                for col, value in row_data.items():
                    update_cells_list.append(Cell(row_number, col, value))
            else:
                new_row = ["" for _ in range(total_columns)]
                for col, value in row_data.items():
                    new_row[col - 1] = value
                new_rows_list.append(new_row)

    def update_status_unshipping_goods(self, order_reshipment_results: dict, gs_connect):
        """
        Обновляет Google таблицу:
          - Обновляет ячейки существующих строк.
          - Добавляет новые строки.
          - Удаляет строки, которых не оказалось в новом наборе данных.
        """
        logger.info("Обновление запись и удаление строк заказов")
        headers = gs_connect.row_values(1)
        total_columns = len(headers)
        col_index = self.get_update_headers_mapping(gs_connect)
        existing_mapping, existing_rows = self.get_existing_rows_mapping(gs_connect, col_index)

        update_cells_list = []
        new_rows_list = []
        valid_rows = set()

        for account, deliveries in order_reshipment_results.items():
            for delivery_number, record in deliveries.items():
                self.process_record_batch(col_index, delivery_number, record,
                                          existing_mapping, update_cells_list,
                                          new_rows_list, valid_rows, total_columns)

        if update_cells_list:
            gs_connect.update_cells(update_cells_list, value_input_option="USER_ENTERED")
        if new_rows_list:
            gs_connect.append_rows(new_rows_list, value_input_option="USER_ENTERED")

        rows_to_delete = existing_rows - valid_rows

        if rows_to_delete:
            for row in sorted(rows_to_delete, reverse=True):
                gs_connect.delete_rows(row)

    async def get_status_unshipping_goods(self):
        """
        Асинхронно получает данные заказов для каждого аккаунта и обновляет таблицу.
        Использует asyncio.gather для параллельного выполнения запросов.
        """
        logger.info("Получение данных для обновления и записи в таблицу google")
        hours, gs_connect = self.get_sheet_and_column_after_status_time()
        tokens = await get_wb_tokens()
        tasks = []
        accounts = []
        for account, token in tokens.items():
            task = OrderReshipment(token=token, account=account, hours=int(hours)).main()
            tasks.append(task)
            accounts.append(account)

        results = await asyncio.gather(*tasks)
        order_reshipment_results = {}
        for account, result in zip(accounts, results):
            order_reshipment_results[account] = result
        self.update_status_unshipping_goods(order_reshipment_results, gs_connect)


if __name__ == '__main__':
    asyncio.run(UnshippingGoods().get_status_unshipping_goods())
