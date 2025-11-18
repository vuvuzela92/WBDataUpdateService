import time

from googlesheet import PCGoogleSheet, retry_on_quota_exceeded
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

    def __init__(self):
        self.gs_connect = None
        self.headers = None
        self.hours = None
        self.col_index = None
        self.existing_mapping = None
        self.existing_rows = None
        self.total_columns = None

    def initialize_google_sheet_connection(self):
        """
        Инициализирует подключение к Google таблице и выполняет все необходимые
        операции по извлечению данных за одно подключение.
        """
        logger.info("Инициализация подключения к Google таблице и получение всех необходимых данных")
        self.gs_connect = PCGoogleSheet(
            creds_json=settings.CREEDS_FILE_NAME,
            sheet=settings.ASSEMBLY_TASKS_TEST_SHEET,
            spreadsheet=settings.ASSEMBLY_TASKS_TEST_SPREADSHEET
        ).sheet

        self.headers = self.gs_connect.row_values(1)
        self.total_columns = len(self.headers)

        try:
            index_status_time = self.headers.index("Время статуса")
            self.hours = self.headers[index_status_time + 1] if index_status_time + 1 < len(self.headers) else None
        except ValueError:
            logger.warning('Столбец "Время статуса" не найден в таблице')
            raise ValueError('Столбец "Время статуса" не найден в таблице')
        self.col_index = self.get_update_headers_mapping()
        self.existing_mapping, self.existing_rows = self.get_existing_rows_mapping()
        logger.info(f"Инициализация Google таблицы завершена. Получено {len(self.existing_rows)} существующих строк")
        return self.hours

    def get_headers_mapping(self):
        """
        Получает отображение заголовков таблицы (имя заголовка -> номер колонки).
        Пропускает пустые заголовки.
        """
        logger.info("Получение заголовков, пропуск пустых заголовков")
        return {header: index + 1 for index, header in enumerate(self.headers) if header}

    def get_update_headers_mapping(self):
        """
        Формирует mapping только для тех колонок, которые указаны в UPDATE_FIELDS.
        """
        logger.info("Формируем словарь только с теми заголовками которые указаны в атрибуте класса")
        full_mapping = self.get_headers_mapping()
        return {field: full_mapping[field] for field in self.UPDATE_FIELDS if field in full_mapping}

    def get_existing_rows_mapping(self) -> tuple:
        """
        Формирует отображение существующих строк по ключу (Номер задания, Номер поставки).
        Возвращает:
          - mapping: словарь {(task_number, delivery_number): номер_строки}
          - existing_rows: множество номеров всех найденных строк
        """
        logger.info("Получаем Номер задания, Номер поставки для сравнения строк для обновления и записи")
        data = self.gs_connect.get_all_values()
        mapping = {}
        existing_rows = set()
        task_col = self.col_index.get("Номер задания")
        delivery_col = self.col_index.get("Номер поставки")
        if not task_col or not delivery_col:
            return mapping, existing_rows

        for i, row in enumerate(data[1:], start=2):
            if len(row) >= max(task_col, delivery_col):
                key = (row[task_col - 1], row[delivery_col - 1])
                mapping[key] = i
                existing_rows.add(i)
        return mapping, existing_rows

    @staticmethod
    def format_datetime(scan_dt: datetime):
        """
        Преобразует дату и время в нужные строковые форматы.
        Возвращает кортеж (дата, время) в формате dd.mm.yyyy и HH:MM:SS.
        """
        return scan_dt.strftime("%d.%m.%Y"), scan_dt.strftime("%H:%M:%S")

    def build_row_data(self, delivery_number: str, record: dict, wild_key: str, task_number: str, nm_id: int,
                       name: str) -> dict:
        """
        Формирует словарь значений для строки, где ключ – это номер колонки из col_index.
        В результирующем словаре данные заполняются согласно полям таблицы.
        """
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
        return {self.col_index[key]: row_data[key] for key in row_data if key in self.col_index}

    def process_record_batch(self, delivery_number: str, record: dict,
                             update_cells_list: list, new_rows_list: list, valid_rows: set):
        """
        Обрабатывает каждый заказ (каждый элемент в списке orders):
          - Если строка с уникальным ключом (Номер задания, Номер поставки) существует, подготавливает обновление ячеек.
          - Если такой строки нет – формирует новую строку фиксированной длины total_columns.
        """
        for order in record.get('orders', []):
            task_number, wild_key = next(iter(order.items()))
            nm_id, name = order["nm_id"], order["name"]
            row_data = self.build_row_data(delivery_number, record, wild_key, task_number, nm_id, name)
            key = (str(task_number), delivery_number)
            if key in self.existing_mapping:
                row_number = self.existing_mapping[key]
                valid_rows.add(row_number)
                for col, value in row_data.items():
                    update_cells_list.append(Cell(row_number, col, value))
            else:
                new_row = ["" for _ in range(self.total_columns)]
                for col, value in row_data.items():
                    new_row[col - 1] = value
                new_rows_list.append(new_row)

    def prepare_batch_update(self, update_cells_list: list) -> tuple:
        """
        Преобразует список объектов Cell в формат, пригодный для batch_update.
        Возвращает:
          - update_values: список списков значений, сгруппированных по строкам
          - update_range: диапазон обновляемых данных
        """
        updates = {}
        for cell in update_cells_list:
            if cell.row not in updates:
                updates[cell.row] = [""] * self.total_columns
            updates[cell.row][cell.col - 1] = cell.value

        update_values = list(updates.values())
        update_range = f"A2:Z{len(update_values) + 1}"  # Диапазон обновления
        return update_range, update_values

    def work_to_table(self, update_cells_list: list, new_rows_list: list, valid_rows: set):
        logger.info(f"Обновление записей: {len(update_cells_list) //9}")
        if update_cells_list:
            update_range, update_values = self.prepare_batch_update(update_cells_list)
            self.gs_connect.batch_update([{"range": update_range, "values": update_values}])
        logger.info(f"Добавление новых строк: {len(new_rows_list)}")
        if new_rows_list:
            self.gs_connect.append_rows(new_rows_list, value_input_option="USER_ENTERED")

        rows_to_delete = sorted(self.existing_rows - valid_rows, reverse=True)
        logger.info(f"Удаление строк: {len(rows_to_delete)}")

        if rows_to_delete:
            delete_requests = []
            for row in rows_to_delete:
                delete_requests.append({"deleteDimension": {
                    "range": {"sheetId": self.gs_connect.id, "dimension": "ROWS", "startIndex": row - 1,
                              "endIndex": row}}})

            self.gs_connect.spreadsheet.batch_update({"requests": delete_requests})

    def update_status_unshipping_goods(self, order_reshipment_results: dict):
        """
        Обновляет Google таблицу:
          - Обновляет ячейки существующих строк.
          - Добавляет новые строки.
          - Удаляет строки, которых не оказалось в новом наборе данных.
        """
        logger.info("Обновление запись и удаление строк заказов")
        update_cells_list = []
        new_rows_list = []
        valid_rows = set()

        logger.info("Обработка каждого заказа для обновления существующих строк, и записи новых")
        for account, deliveries in order_reshipment_results.items():
            for delivery_number, record in deliveries.items():
                self.process_record_batch(delivery_number, record,
                                          update_cells_list, new_rows_list, valid_rows)

        self.work_to_table(update_cells_list, new_rows_list, valid_rows)

    async def get_status_unshipping_goods(self):
        """
        Асинхронно получает данные заказов для каждого аккаунта и обновляет таблицу.
        Использует asyncio.gather для параллельного выполнения запросов.
        """
        logger.info("Получение данных для обновления и записи в таблицу google")
        hours = self.initialize_google_sheet_connection()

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
        self.update_status_unshipping_goods(order_reshipment_results)


if __name__ == '__main__':
    asyncio.run(UnshippingGoods().get_status_unshipping_goods())
    time.sleep(30 * 60)
