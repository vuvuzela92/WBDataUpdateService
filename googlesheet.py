import asyncio
import time
from datetime import datetime
from typing import List, Dict, Any

import pandas

import gspread
import requests
from gspread import Client, service_account
from utils import column_index_to_letter
import pandas as pd
from logger import app_logger as logger


def safe_batch_update(
        sheet: gspread.Worksheet,
        updates: List[Dict[str, Any]],
        chunk_size: int = 3000,
        max_retries: int = 5,
) -> None:
    """
    Безопасное массовое обновление данных в Google Sheets с retry-логикой

    Args:
        sheet: Объект gspread Worksheet
        updates: Список словарей с обновлениями формата {'range': 'A1', 'values': [[value]]}
        chunk_size: Размер chunk'а (по умолчанию 3000)
        max_retries: Максимальное количество попыток (по умолчанию 5)
        value_input_option: Опция ввода данных ("USER_ENTERED" или "RAW")
    """
    total_updates = len(updates)
    if total_updates == 0:
        logger.info("Нет обновлений для выполнения")
        return

    total_chunks = (total_updates + chunk_size - 1) // chunk_size
    logger.info(f"Начинаем обновление: {total_updates} ячеек, {total_chunks} chunks")

    for chunk_index in range(0, total_updates, chunk_size):
        chunk = updates[chunk_index:chunk_index + chunk_size]
        chunk_number = chunk_index // chunk_size + 1

        for attempt in range(max_retries):
            try:
                sheet.batch_update(chunk)
                logger.info(
                    f"Успешно обновлен chunk {chunk_number}/{total_chunks} "
                    f"({len(chunk)} ячеек, всего {min(chunk_index + chunk_size, total_updates)}/{total_updates})"
                )
                break  # Успех, переходим к следующему chunk

            except gspread.exceptions.APIError as e:
                if '503' in str(e) and attempt < max_retries - 1:
                    wait_time = 2 ** attempt  # Экспоненциальная задержка
                    logger.warning(
                        f"Ошибка 503 в chunk {chunk_number}, "
                        f"попытка {attempt + 1}/{max_retries}, жду {wait_time} сек"
                    )
                    time.sleep(wait_time)
                else:
                    logger.error(
                        f"Не удалось обновить chunk {chunk_number} после {max_retries} попыток: {e}"
                    )
                    raise e
        else:
            logger.error(f"Chunk {chunk_number} не удалось обновить после {max_retries} попыток")
            raise Exception(f"Failed to update chunk {chunk_number} after {max_retries} attempts")

    logger.info(f"Все обновления завершены успешно: {total_updates} ячеек")


def retry_on_quota_exceeded(max_retries=10, delay=60):
    def decorator(func):
        def wrapper(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    return func(*args, **kwargs)
                except gspread.exceptions.APIError as e:
                    logger.warning(f"Error: {e} | time sleep 60 sec [сработал декоратор]")
                    time.sleep(delay)
                    retries += 1
            logger.info("Не удалось выполнить операцию после нескольких попыток.")
            raise Exception("Не удалось выполнить операцию после нескольких попыток.")

        return wrapper

    return decorator


def retry_on_quota_exceeded_async(max_retries=10, delay=60):
    def decorator(func):
        async def async_wrapper(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    return await func(*args, **kwargs)
                except gspread.exceptions.APIError as e:
                    logger.warning(f"Error: {e} | Async sleep {delay} sec [сработал декоратор]")
                    await asyncio.sleep(delay)
                    retries += 1
            logger.info("Не удалось выполнить операцию после нескольких попыток.")
            raise Exception("Не удалось выполнить операцию после нескольких попыток.")

        return async_wrapper

    return decorator


class PCGoogleSheet:
    def __init__(self, spreadsheet: str, sheet: str, creds_json='creds.json'):
        self.creds_json = creds_json
        self.spreadsheet = spreadsheet
        self.client = self.client_init_json()
        self.sheet = self.connect_to_sheet(sheet)

    def client_init_json(self) -> Client:
        """Создание клиента для работы с Google Sheets."""
        return service_account(filename=self.creds_json)

    def connect_to_sheet(self, sheet: str):
        """Попытка подключения к Google Sheets с повторными попытками в случае ошибки."""
        for _ in range(10):
            try:
                spreadsheet = self.client.open(self.spreadsheet)
                return spreadsheet.worksheet(sheet)
            except (gspread.exceptions.APIError, requests.exceptions.ConnectionError) as e:
                logger.warning(f"Error: {e} | Время: {datetime.now()} | Time sleep: 60 sec")
                time.sleep(60)
        logger.info("Не удалось подключиться к Google Sheets после 10 попыток.")
        raise Exception("Не удалось подключиться к Google Sheets после 10 попыток.")

    def insert_assembly_data_with_formatting(self, validated_data: List[Dict[str, Any]]) -> bool:
        """
        Вставляет валидированные данные в Google таблицу одним запросом

        Args:
            validated_data: Валидированные данные из функции validate_assembly_data
                           Формат: [{'wild': 'code', 'hours_passed': 12.5, 'order_id': 'id'}, ...]

        Returns:
            bool: True если успешно, False если ошибка
        """
        try:
            # Подготавливаем данные для вставки
            headers = [['wild', 'hours_passed', 'order_id']]
            data_rows = []

            for item in validated_data:
                data_rows.append([
                    item.get('wild', ''),
                    item.get('hours_passed', 0),
                    item.get('order_id', '')
                ])

            # Объединяем заголовки и данные в один массив
            all_data = headers + data_rows

            # Очищаем лист и вставляем все данные одним запросом
            self.sheet.clear()
            self.sheet.update('A1', all_data)

            print(f"Успешно вставлено {len(validated_data)} записей в Google таблицу")
            return True

        except gspread.exceptions.APIError as e:
            print(f"Ошибка Google Sheets API при вставке данных: {e}")
            return False
        except Exception as e:
            print(f"Неожиданная ошибка при вставке в Google таблицу: {e}")
            return False

    def mark_deleted_products(self, article_list: list, article_column: str = "Артикул", ad_column: str = "Реклама"):
        """
        Помечает товары как удаленные в столбце "Реклама" если их артикулы есть в списке.

        Args:
            article_list (list): Список артикулов для поиска
            article_column (str): Название столбца с артикулами (по умолчанию "Артикул")
            ad_column (str): Название столбца для пометки (по умолчанию "Реклама")
        """
        try:
            # Получаем все данные из листа
            data = self.sheet.get_all_records()

            # Находим индексы нужных столбцов
            headers = self.sheet.row_values(1)
            try:
                article_col_idx = headers.index(article_column) + 1  # +1 так как gspread использует 1-based индексы
                ad_col_idx = headers.index(ad_column) + 1
            except ValueError as e:
                logger.error(f"Не найден столбец: {e}")
                return False

            # Собираем строки для обновления
            updates = []
            for i, row in enumerate(data, start=2):  # start=2 так как первая строка - заголовки
                if str(row.get(article_column, "")).strip() in map(str, article_list):
                    updates.append({
                        'range': f"{gspread.utils.rowcol_to_a1(i, ad_col_idx)}",
                        'values': [["ТОВАР\n УДАЛЕН"]]
                    })

            # Пакетное обновление
            if updates:
                # self.sheet.batch_update(updates)
                safe_batch_update(
                    sheet=self.sheet,
                    updates=updates,
                    chunk_size=1000,  # Можно настроить под свои needs
                    max_retries=5,  # Можно настроить количество попыток
                )
                logger.info(f"Обновлено {len(updates)} записей в столбце '{ad_column}'")
                return True
            else:
                logger.info("Совпадений не найдено")
                return False

        except Exception as e:
            logger.error(f"Ошибка при обновлении товаров: {e}")
            return False

    def get_article_managers(self):
        all_data = self.sheet.get_all_values()
        headers = all_data[0]
        try:
            wild_idx = headers.index('Артикул')
            ostatok_idx = headers.index('Реклама')
        except ValueError as e:
            raise Exception(f'Отсутствует необходимый столбец: {e}')

        df = pd.DataFrame(all_data[1:], columns=headers)

        # Оптимизированное преобразование данных
        df['Артикул'] = pd.to_numeric(df['Артикул'], errors='coerce')
        df['Артикул'] = df['Артикул'].where(
            df['Артикул'].apply(lambda x: x.is_integer() if pd.notna(x) else False),
            None
        ).astype(pd.Int64Dtype())

        # Фильтрация и преобразование в список кортежей
        result = [
            (row['Артикул'], row['Реклама'], row['Название'])  # Добавляем значение "Реклама"
            for _, row in df.dropna(subset=['Артикул']).iterrows()
            if row['Реклама'] != "" or row['Название']  # Пропускаем строки, где "Реклама" является пустой строкой
        ]

        return result

    @retry_on_quota_exceeded_async()
    async def get_wild_stocks_data(self) -> list[tuple]:
        all_data = self.sheet.get_all_values()
        current_datetime = datetime.today()
        headers = all_data[1]
        try:
            wild_idx = headers.index('wild')
            ostatok_idx = headers.index('Остаток')
        except ValueError as e:
            raise Exception(f'Отсутствует необходимый столбец: {e}')

        df = pd.DataFrame(all_data[2:], columns=headers)

        # Оптимизированное преобразование данных
        df['Остаток'] = pd.to_numeric(df['Остаток'], errors='coerce')
        df['Остаток'] = df['Остаток'].where(
            df['Остаток'].apply(lambda x: x.is_integer() if pd.notna(x) else False),
            None
        ).astype(pd.Int64Dtype())

        # Фильтрация и преобразование в список кортежей
        result = [
            (row['wild'], int(row['Остаток']) if pd.notna(row['Остаток']) else None, current_datetime) for _, row in df.dropna(subset=['wild']).iterrows()
        ]

        return result

    @retry_on_quota_exceeded_async()
    async def get_warehouses_info(self) -> dict:
        """ Получить данные по региональным разделениям складов"""

        region_headers = ["Центральный", "Приволжский", "Южный", "Северо-Кавказский"]
        warehouses_by_region = self.sheet.get_all_records(
            expected_headers=region_headers)
        result_dict_data = {}
        df_war_by_reg = pandas.DataFrame(warehouses_by_region)

        for reg_name in region_headers:
            warehouse_names = df_war_by_reg[reg_name].tolist()
            for wh_name in warehouse_names:
                result_dict_data[wh_name] = reg_name

        return result_dict_data

    @retry_on_quota_exceeded()
    def check_last_day_header_from_table(self, header):
        headers = self.sheet.row_values(1)
        if header not in headers:
            logger.info(f"заголовка {header} нет в таблице")
            return True
        else:
            logger.info(f"Заголовок {header} уже есть в таблице")
            return False

    def create_lk_articles_dict(self, np_column_name="ЧП"):
        """Создает словарь из ключей кабинета и его Артикулов"""
        data = self.sheet.get_all_records()
        df = pd.DataFrame(data)
        lk_articles_dict = {}
        for index, row in df.iterrows():

            article = row['Артикул']
            lk = row['ЛК'].upper()
            profit = str(row[np_column_name]).replace('\xa0', '')
            # Пропускаем строки с пустыми значениями в столбце "ЛК" "Артикул"
            if pd.isna(lk) or lk == "":
                continue
            if pd.isna(article) or article == "":
                continue
            if str(profit).lstrip('-').isdigit() is False:
                logger.info(
                    f"невалидное значение ЧП: article:{article}, profit: {profit}, profit :{profit}, type:{type(profit)}")
                continue
            if lk.upper() not in lk_articles_dict:
                lk_articles_dict[lk.upper()] = {}
            lk_articles_dict[lk.upper()].update({article: profit})
        return lk_articles_dict

    def create_lk_articles_list(self):
        """Создает словарь из ключей кабинета и его Артикулов"""
        data = self.sheet.get_all_records()
        df = pd.DataFrame(data)
        lk_articles_dict = {}
        for index, row in df.iterrows():

            article = row['Артикул']
            lk = row['ЛК'].upper()
            # Пропускаем строки с пустыми значениями в столбце "ЛК" "Артикул"
            if pd.isna(lk) or lk == "":
                continue
            if pd.isna(article) or article == "":
                continue

            # если ячейки, выделенные для изменения, будут иметь число, то они не будут отобраны для обновления данных
            # if True in (str(row['Новая\nДлина (см)']).replace('\xa0', '').isdigit(),
            #             str(row['Новая\nШирина (см)']).replace('\xa0', '').isdigit(),
            #             str(row['Новая\nВысота (см)']).replace('\xa0', '').isdigit(),
            #             str(row['Установить новую цену']).replace('\xa0', '').isdigit(),
            #             str(row['Установить новую скидку %']).replace('\xa0', '').isdigit(),
            #             str(row["Новый остаток"]).replace('\xa0', '').isdigit()):
            #     continue
            if lk.upper() not in lk_articles_dict:
                lk_articles_dict[lk.upper()] = []
            lk_articles_dict[lk.upper()].append(article)
        return lk_articles_dict

    def shift_orders_header(self, day):
        all_values = self.sheet.get_all_values()
        all_formulas = self.sheet.get_all_values(value_render_option='FORMULA')
        logger.info("смещает столбцы листа ПРОДАЖИ в таблице 'Условный расчет' (столбцы = ЧП по дням)")
        # Преобразование в DataFrame
        df_values = pd.DataFrame(all_values[1:], columns=all_values[0])
        df_formulas = pd.DataFrame(all_formulas[1:], columns=all_values[0])

        # Сохраняем формулы из столбцов, которые не попадают в диапазон смещения
        formulas_to_preserve = df_formulas.iloc[:, 59:].values

        # Смещение заголовков и содержимого столбцов
        header_values = df_values.columns[29:59].tolist()  # Индексы столбцов
        shifted_header_values = header_values[:29]
        shifted_header_values.insert(0, day)
        # # Обновление заголовков
        df_values.columns = df_values.columns[:29].tolist() + shifted_header_values + df_values.columns[59:].tolist()

        df_formulas.columns = df_values.columns  # Обновляем заголовки в формулах
        # # Смещение содержимого столбцов
        df_values.iloc[:, 30:59] = df_values.iloc[:, 29:58].values
        df_values.iloc[:, 29] = ""  # Очистка первого столбца

        # # Восстанавливаем формулы в столбцах, которые не попадают в диапазон смещения
        df_formulas.iloc[:, 30:59] = df_formulas.iloc[:, 29:58].values
        df_formulas.iloc[:, 29] = ""  # Очистка первого столбца
        df_formulas.iloc[:, 59:] = formulas_to_preserve
        #
        # # Преобразование обратно в список списков
        updated_values = [df_values.columns.tolist()] + df_values.values.tolist()
        updated_formulas = [df_formulas.columns.tolist()] + df_formulas.values.tolist()
        #
        # # Обновление таблицы одним запросом
        self.sheet.update('A1', updated_values, value_input_option='USER_ENTERED')
        self.sheet.update('A1', updated_formulas, value_input_option='USER_ENTERED')

    def check_header(self, header):
        # Если заголовка нет в листе, то выдаст True, для функции которая будет добавлять новый header
        headers = self.sheet.row_values(1)
        if header not in headers:
            logger.info(f"заголовка {header} нет в таблице")
            return True
        else:
            logger.info(f"Заголовок {header} уже есть в таблице")
            return False

    def shift_revenue_by_orders_headers(self, day):

        all_values = self.sheet.get_all_values()
        all_formulas = self.sheet.get_all_values(value_render_option='FORMULA')
        logger.info("смещает столбцы листа ПРОДАЖИ в таблице 'Условный расчет' (столбцы = ЧП по дням)")
        # Преобразование в DataFrame
        df_values = pd.DataFrame(all_values[1:], columns=all_values[0])
        df_formulas = pd.DataFrame(all_formulas[1:], columns=all_values[0])

        # Сохраняем формулы из столбцов, которые не попадают в диапазон смещения
        formulas_to_preserve = df_formulas.iloc[:, 50:].values

        # Смещение заголовков и содержимого столбцов
        header_values = df_values.columns[20:50].tolist()  # Индексы столбцов
        # TODO Какую информацию несет
        logger.info(f"header_values : {header_values}")
        shifted_header_values = header_values[:29]
        shifted_header_values.insert(0, day)
        # # Обновление заголовков
        df_values.columns = df_values.columns[:20].tolist() + shifted_header_values + df_values.columns[50:].tolist()
        #
        df_formulas.columns = df_values.columns  # Обновляем заголовки в формулах
        # Смещение содержимого столбцов

        df_values.iloc[:, 21:50] = df_values.iloc[:, 20:49].values
        df_values.iloc[:, 20] = ""  # Очистка первого столбца

        # Восстанавливаем формулы в столбцах, которые не попадают в диапазон смещения
        df_formulas.iloc[:, 21:50] = df_formulas.iloc[:, 20:49].values
        df_formulas.iloc[:, 20] = ""  # Очистка первого столбца
        df_formulas.iloc[:, 50:] = formulas_to_preserve

        # Преобразование обратно в список списков
        updated_values = [df_values.columns.tolist()] + df_values.values.tolist()
        updated_formulas = [df_formulas.columns.tolist()] + df_formulas.values.tolist()

        # Обновление таблицы одним запросом
        self.sheet.update('A1', updated_values, value_input_option='USER_ENTERED')
        self.sheet.update('A1', updated_formulas, value_input_option='USER_ENTERED')

    def shift_revenue_columns_to_the_left(self, last_day):
        """
        Сдвигает содержимое столбцов (AJ-AQ) с выручкой влево и добавляет новый день в AQ.
        Функция задумана отрабатывать раз в день.
        Должна отрабатывать по условию если заголовок AQ это вчерашний день
        """
        all_values = self.sheet.get_all_values()
        all_formulas = self.sheet.get_all_values(value_render_option='FORMULA')

        # Преобразование в DataFrame
        df_values = pd.DataFrame(all_values[1:], columns=all_values[0])
        df_formulas = pd.DataFrame(all_formulas[1:], columns=all_values[0])

        # Сохраняем формулы из столбцов, которые не попадают в диапазон смещения
        formulas_to_preserve = df_formulas.iloc[:, 25:].values

        # Смещение заголовков и содержимого столбцов
        header_values = df_values.columns[19:25].tolist()  # Индексы столбцов
        shifted_header_values = header_values[1:]
        shifted_header_values.append(last_day)

        # # Обновление заголовков
        df_values.columns = df_values.columns[:19].tolist() + shifted_header_values + df_values.columns[25:].tolist()

        df_formulas.columns = df_values.columns  # Обновляем заголовки в формулах

        # Смещение содержимого столбцов
        df_values.iloc[:, 19:24] = df_values.iloc[:, 20:25].values

        # # Восстанавливаем формулы в столбцах, которые не попадают в диапазон смещения
        df_formulas.iloc[:, 19:24] = df_formulas.iloc[:, 20:25].values
        df_formulas.iloc[:, 24] = ""  # Очистка последнего столбца
        df_formulas.iloc[:, 25:] = formulas_to_preserve

        #
        # # Преобразование обратно в список списков
        updated_values = [df_values.columns.tolist()] + df_values.values.tolist()
        updated_formulas = [df_formulas.columns.tolist()] + df_formulas.values.tolist()
        #
        # # Обновление таблицы одним запросом
        self.sheet.update('A1', updated_values, value_input_option='USER_ENTERED')
        self.sheet.update('A1', updated_formulas, value_input_option='USER_ENTERED')

    def shift_headers_count_list(self, today):
        all_values = self.sheet.get_all_values()
        all_formulas = self.sheet.get_all_values(value_render_option='FORMULA')
        logger.info("Смещаем столбцы листа - Количество продаж")
        # Преобразование в DataFrame
        df_values = pd.DataFrame(all_values[1:], columns=all_values[0])
        df_formulas = pd.DataFrame(all_formulas[1:], columns=all_values[0])

        # Сохраняем формулы из столбцов, которые не попадают в диапазон смещения
        formulas_to_preserve = df_formulas.iloc[:, 33:].values

        # Смещение заголовков и содержимого столбцов
        header_values = df_values.columns[3:33].tolist()  # Индексы столбцов
        shifted_header_values = header_values[:29]
        shifted_header_values.insert(0, today)

        # Обновление заголовков
        # df_values.columns = df_values.columns[:3].tolist() + shifted_header_values + df_values.columns[33:].tolist()
        # df_formulas.columns = df_values.columns  # Обновляем заголовки в формулах
        # # Смещение содержимого столбцов
        # df_values.iloc[:, 4:33] = df_values.iloc[:, 3:32].values
        # df_values.iloc[:, 3] = ""  # Очистка первого столбца
        #
        # # Восстанавливаем формулы в столбцах, которые не попадают в диапазон смещения
        # df_formulas.iloc[:, 4:33] = df_formulas.iloc[:, 3:32].values
        # df_formulas.iloc[:, 3] = ""  # Очистка первого столбца
        # df_formulas.iloc[:, 33:] = formulas_to_preserve
        #
        # # Преобразование обратно в список списков
        # updated_values = [df_values.columns.tolist()] + df_values.values.tolist()
        # updated_formulas = [df_formulas.columns.tolist()] + df_formulas.values.tolist()
        #
        # # Обновление таблицы одним запросом
        # self.sheet.update('A1', updated_values, value_input_option='USER_ENTERED')
        # self.sheet.update('A1', updated_formulas, value_input_option='USER_ENTERED')

    @staticmethod
    def get_column_letter(col_idx: int) -> str:
        """Конвертирует индекс колонки в букву (A, B, C, ...)"""
        result = ""
        while col_idx > 0:
            col_idx, remainder = divmod(col_idx - 1, 26)
            result = chr(65 + remainder) + result
        return result

    def insert_wild_data_correct(self, data_dict: dict, sheet_header="wild") -> None:
        """
        Оптимизированная версия - обновляет данные целыми столбцами.
        """
        try:
            # Получаем заголовки таблицы
            headers = self.sheet.row_values(1)
            print(headers)

            # Находим индекс колонки wild
            wild_col_idx = None
            for idx, header in enumerate(headers):
                if sheet_header in header.lower():
                    wild_col_idx = idx
                    print(wild_col_idx)

            if wild_col_idx is None:
                logger.error(f"Колонка {sheet_header} не найдена в таблице")
                return

            # Находим индексы и диапазон наших целевых колонок
            # target_headers = list(next(iter(data_dict.values())).keys()) if data_dict else []
            target_headers = list(set().union(*data_dict.values())) if data_dict else []
            # === ДОБАВЛЕННЫЕ ЛОГИ ===
            logger.info(f"target_headers из data_dict: {target_headers}")

            target_indices = []

            for header in target_headers:
                if header in headers:
                    target_indices.append(headers.index(header))
                    logger.info(f"Найден заголовок '{header}' в таблице, индекс: {headers.index(header)}")
                else:
                    logger.warning(f"Заголовок '{header}' НЕ найден в таблице!")

            logger.info(f"target_indices: {target_indices}")
            logger.info(f"Найденные заголовки: {[headers[i] for i in target_indices]}")
            # === КОНЕЦ ЛОГОВ ===

            if not target_indices:
                logger.error("Целевые заголовки не найдены в таблице")
                return

            # Сортируем индексы и проверяем, что они идут подряд
            target_indices.sort()
            is_consecutive = all(target_indices[i] + 1 == target_indices[i + 1]
                                 for i in range(len(target_indices) - 1))

            # Получаем все данные таблицы
            all_data = self.sheet.get_all_values()

            # Создаем матрицу для обновления (строки x колонки)
            updates = []

            if is_consecutive and len(target_indices) > 1:
                # ОПТИМИЗАЦИЯ: обновляем целым диапазоном столбцов
                start_col = target_indices[0]
                end_col = target_indices[-1]

                # ПРАВИЛЬНО формируем диапазон: "AX2:BA5886"
                start_col_letter = self.get_column_letter(start_col + 1)
                end_col_letter = self.get_column_letter(end_col + 1)
                update_range = f"{start_col_letter}2:{end_col_letter}{len(all_data)}"

                logger.info(f"Обновляем диапазон: {update_range}")

                # Создаем матрицу обновлений
                update_matrix = [['' for _ in range(len(target_indices))] for _ in range(len(all_data) - 1)]

                # Заполняем матрицу данными
                for row_idx in range(1, len(all_data)):
                    row = all_data[row_idx]
                    if len(row) > wild_col_idx:
                        current_wild = row[wild_col_idx]
                        if current_wild in data_dict:
                            wild_data = data_dict[current_wild]
                            for i, col_idx in enumerate(target_indices):
                                header = headers[col_idx]
                                if header in wild_data:
                                    update_matrix[row_idx - 1][i] = wild_data[header]
                                else:
                                    # Сохраняем оригинальное значение если нет в словаре
                                    update_matrix[row_idx - 1][i] = row[col_idx] if col_idx < len(row) else ''
                        else:
                            # Сохраняем оригинальные значения для строк без совпадения
                            for i, col_idx in enumerate(target_indices):
                                update_matrix[row_idx - 1][i] = row[col_idx] if col_idx < len(row) else ''
                    else:
                        # Для строк без wild данных
                        for i, col_idx in enumerate(target_indices):
                            update_matrix[row_idx - 1][i] = row[col_idx] if col_idx < len(row) else ''

                updates.append({
                    'range': update_range,
                    'values': update_matrix
                })
            else:
                # Если колонки не подряд, обновляем каждую колонку отдельно
                for col_idx in target_indices:
                    header = headers[col_idx]
                    col_letter = self.get_column_letter(col_idx + 1)
                    # ПРАВИЛЬНЫЙ формат: "AX2:AX5886"
                    col_range = f"{col_letter}2:{col_letter}{len(all_data)}"

                    logger.info(f"Обновляем колонку: {col_range}")

                    # Подготавливаем данные для столбца
                    column_data = []
                    for row_idx in range(1, len(all_data)):
                        row = all_data[row_idx]
                        if len(row) > wild_col_idx:
                            current_wild = row[wild_col_idx]
                            if current_wild in data_dict and header in data_dict[current_wild]:
                                column_data.append([data_dict[current_wild][header]])
                            else:
                                column_data.append([row[col_idx] if col_idx < len(row) else ''])
                        else:
                            column_data.append([row[col_idx] if col_idx < len(row) else ''])

                    updates.append({
                        'range': col_range,
                        'values': column_data
                    })

            # Выполняем обновление
            if updates:
                for i, update in enumerate(updates):
                    try:
                        self.sheet.update(update['range'], update['values'], value_input_option='USER_ENTERED')
                        logger.info(f"Успешно обновлен диапазон {update['range']} ({i + 1}/{len(updates)})")
                    except Exception as e:
                        logger.error(f"Ошибка при обновлении {update['range']}: {e}")
                        # Можно добавить повторные попытки или продолжить

        except Exception as e:
            logger.error(f"Ошибка при вставке данных: {e}")
            raise
    @retry_on_quota_exceeded_async()
    async def update_revenue_rows(self, data_json, table_id="Артикул", batch_update=False):
        data = self.sheet.get_all_records(expected_headers=[])
        df = pd.DataFrame(data)

        # Преобразуем данные из словаря в DataFrame
        json_df = pd.DataFrame.from_dict(data_json, orient='index')

        # Преобразуем все значения в json_df в типы данных, которые могут быть сериализованы в JSON
        json_df = json_df.astype(object).where(pd.notnull(json_df), None)

        # Обновите данные в основном DataFrame на основе "Артикул"
        for index, row in json_df.iterrows():
            matching_rows = df[df[table_id] == index].index
            for idx in matching_rows:
                for column in row.index:
                    if column in df.columns and (pd.isna(df.at[idx, column]) or df.at[idx, column] == ""):
                        df.at[idx, column] = row[column]

        # Обновите Google Таблицу только для измененных строк
        updates = []
        headers = df.columns.tolist()
        for index, row in json_df.iterrows():
            matching_rows = df[df[table_id] == index].index
            for idx in matching_rows:
                row_number = idx + 2  # +2 потому что индексация в Google Таблицах начинается с 1, а первая строка - заголовки
                for column in row.index:
                    if column in headers:
                        # +1 потому что индексация в Google Таблицах начинается с 1 строки
                        column_index = headers.index(column) + 1
                        column_letter = column_index_to_letter(column_index)
                        updates.append({'range': f'{column_letter}{row_number}', 'values': [[row[column]]]})

        if batch_update:
            self.sheet.batch_update(updates)
            logger.info(f"Актуализированы данные по '{table_id}'")
            return None
        safe_batch_update(
            sheet=self.sheet,
            updates=updates,
            chunk_size=1000,  # Можно настроить под свои needs
            max_retries=5,  # Можно настроить количество попыток
        )
        logger.info(f"Актуализированы данные по '{table_id}'")
        return None

    async def check_quota(self):
        try:
            # Простой тестовый запрос
            value = self.sheet.acell('A1').value
            print(f"Тестовый запрос выполнен: {value}")
            return True
        except Exception as e:
            print(f"Ошибка тестового запроса: {e}")
            return False

    # async def get_cost_price_by_articles(self):
    #     data = self.sheet.get_all_records()
    #     pd_data = pandas.DataFrame(data)
    #     headers = list(data[0].keys())
    #
    #     index_p = 26  # "AA"
    #     index_r = 28  # "AC"
    #     # Получаем названия заголовков по индексам
    #     header_p = headers[index_p]
    #     header_r = headers[index_r]
    #     tax_and_percent = {
    #         'tax': header_r,
    #         'percent': header_p
    #     }
    #     pd_data['Стоимость в закупке (руб.)'] = pd_data['Стоимость в закупке (руб.)'].replace('\xa0', '',
    #                                                                                           regex=True)
    #     empty_values = ['', 'NA', '#N/A', 'None', 'null', 'нет в продаже', 'не можем продавать', '#N/A ()']
    #     # Удаляем строки, содержащие пустые значения в столбце 'A'
    #     df_filter = pd_data[
    #         ~pd_data['Артикул'].isin(empty_values) & ~pd_data['Стоимость в закупке (руб.)'].isin(empty_values)]
    #
    #     cost_price_by_article = dict(zip(df_filter['Артикул'], df_filter['Стоимость в закупке (руб.)'].astype(int)))
    #     return {"cost_price_by_article": cost_price_by_article, "tax_and_percent": tax_and_percent}

    # async def get_cost_price_by_articles(self):
    #     data = self.sheet.get_all_records()
    #     pd_data = pandas.DataFrame(data)
    #     headers = list(data[0].keys())
    #
    #     # Индексы и названия колонок
    #     article_col = 'Артикул'
    #     cost_col = 'Стоимость в закупке (руб.)'
    #     percent_col_index = 26  # "AA"
    #     tax_col_index = 28  # "AC"
    #
    #     header_r = headers[tax_col_index]
    #     # Получаем названия заголовков по индексам
    #     percent_col = headers[percent_col_index]
    #     tax_col = headers[tax_col_index] # содержимое ячейки
    #
    #     # Очищаем данные
    #     pd_data[cost_col] = pd_data[cost_col].replace('\xa0', '', regex=True).astype(str)
    #
    #     empty_values = ['', 'NA', '#N/A', 'None', 'null', 'нет в продаже', 'не можем продавать', '#N/A ()']
    #
    #     # Фильтруем данные
    #     df_filter = pd_data[
    #         ~pd_data[article_col].isin(empty_values) &
    #         ~pd_data[cost_col].isin(empty_values)
    #         ]
    #
    #     # Создаем словарь с данными для каждого артикула
    #     result = {}
    #     for _, row in df_filter.iterrows():
    #         article = row[article_col]
    #         print(type(row[percent_col]))
    #         print(row[percent_col])
    #         result[article] = {
    #             'cost_price': int(row[cost_col]),
    #             'percent': row[percent_col],
    #             'tax': float(header_r)
    #         }
    #
    #     return result

    async def get_cost_price_by_articles(self):
        # Получаем данные как есть, без автоматического преобразования
        raw_data = self.sheet.get_all_values()
        headers = raw_data[0]

        # Находим индексы колонок
        article_idx = headers.index('Артикул')
        cost_idx = headers.index('Стоимость в закупке (руб.)')
        percent_idx = 15  # P
        tax_idx = 17  # R

        tax_value = int(headers[tax_idx])  # Берем название столбца как значение tax

        result = {}

        for row in raw_data[1:]:  # пропускаем заголовок
            article = row[article_idx]
            cost = row[cost_idx]
            percent_str = row[percent_idx]
            # tax = row[tax_idx]

            # Пропускаем пустые/невалидные строки
            if not article or not article.strip() or article.lower() in ['нет в продаже', 'не можем продавать']:
                continue

            try:
                # Обрабатываем стоимость
                clean_cost = cost.replace('\xa0', '').replace(' ', '')
                cost_price = int(float(clean_cost)) if clean_cost else 0

                # Обрабатываем проценты (главная логика)
                if isinstance(percent_str, str):
                    # Заменяем запятую на точку для корректного преобразования
                    percent_str = percent_str.replace(',', '.')
                    # Удаляем возможные символы процента
                    percent_str = percent_str.replace('%', '')
                    percent_value = float(percent_str)
                else:
                    # Если число уже пришло как число (например, 14.5)
                    percent_value = float(percent_str)

                # Добавляем в результат
                result[int(article.strip())] = {
                    'cost_price': cost_price,
                    'percent': percent_value,
                    'tax': tax_value
                }

            except (ValueError, AttributeError) as e:
                logger.info(f"Ошибка обработки строки {row}: {e}")
                continue

        return result

    async def get_purchase_cost_from_sopost(self):
        data = self.sheet.get_all_records(expected_headers=['wild', 'Стоимость в закупке (руб.)'])
        pd_data = pandas.DataFrame(data)
        pd_data['Стоимость в закупке (руб.)'] = pd_data['Стоимость в закупке (руб.)'].replace('\xa0', '',
                                                                                              regex=True)

        empty_values = ['', 'NA', '#N/A', 'None', 'null', '#N/A ()']
        # Удаляем строки, содержащие пустые значения в столбце 'A'
        df_filter = pd_data[
            ~pd_data['wild'].isin(empty_values) & ~pd_data['Стоимость в закупке (руб.)'].isin(empty_values)]

        cost_price_by_lvc = dict(zip(df_filter['wild'], df_filter['Стоимость в закупке (руб.)']))

        return cost_price_by_lvc

    async def clean_rows(self):
        """Устаревший метод очистки содержимого таблицы"""

        # Функция для конвертации столбца в число
        def col_to_num(col):
            num = 0
            for c in col:
                num = num * 26 + (ord(c.upper()) - ord('A') + 1)
            return num

        # 3. Чтение данных в DataFrame
        data = self.sheet.get_all_values()
        header = data[0]
        values = data[1:]
        df = pd.DataFrame(values, columns=header)

        # 4. Конвертация столбцов "O" и "BG" в числовые индексы
        start_col = col_to_num('O') - 1  # Минус 1 для нулевой индексации в pandas
        end_col = col_to_num('BG') - 1

        # 5. Очистка содержимого указанных столбцов
        df.iloc[:, start_col:end_col + 1] = ''

        # 6. Обновление листа в Google Sheets
        self.sheet.update([header] + df.values.tolist(), value_input_option='USER_ENTERED')

    async def clean_rows_save_formulas(self):
        def col_letter_to_index(col):
            index = 0
            for char in col:
                index = index * 26 + (ord(char.upper()) - ord('A') + 1)
            return index

        START_COLUMN = 'S'
        END_COLUMN = 'BG'
        START_ROW = 2  # Start from row 2 to preserve headers

        start_col_index = col_letter_to_index(START_COLUMN)
        col_values = self.sheet.col_values(start_col_index)
        last_row = len(col_values)

        # Define the range to clear
        start_cell = f'{START_COLUMN}{START_ROW}'
        end_cell = f'{END_COLUMN}{last_row}'
        range_to_clear = f'{start_cell}:{end_cell}'

        # Calculate the number of rows and columns to clear
        num_rows = last_row - START_ROW + 1
        num_cols = col_letter_to_index(END_COLUMN) - col_letter_to_index(START_COLUMN) + 1

        # Prepare a list of empty values to update
        empty_values = [[''] * num_cols for _ in range(num_rows)]

        # Update the range with empty values
        try:
            self.sheet.update(range_to_clear, empty_values)
        except gspread.exceptions.APIError as e:
            logger.error(f"Error : {e}")
            # Handle rate limit errors by waiting and retrying
            if 'Rate Limit Exceeded' in str(e):
                await asyncio.sleep(60)  # Wait for a minute
                self.sheet.update(range_to_clear, empty_values)
            else:
                raise e

        logger.info(f'Values in range {START_COLUMN}{START_ROW}:{END_COLUMN}{last_row} have been cleared.')

    @retry_on_quota_exceeded()
    async def add_data_to_count_list(self, dict_data, index_row='Артикул'):
        # сначала мы добавляем новые nmId которых нет в листе
        nm_ids_list = list(dict_data.keys())

        existing_data = self.sheet.get_all_records()
        existing_articles = {row[index_row] for row in existing_data}

        # Собираем все отсутствующие артикулы
        missing_articles = [article for article in nm_ids_list if article not in existing_articles]

        # Добавляем все отсутствующие артикулы одним запросом
        if missing_articles:
            self.sheet.append_rows([[article] for article in missing_articles])

        # на всякий пожарный, что бы гугл не ныл на спам запросов
        await asyncio.sleep(10)

        data = self.sheet.get_all_records(expected_headers=[])
        df = pd.DataFrame(data)

        # Преобразуем данные из словаря в DataFrame
        json_df = pd.DataFrame.from_dict(dict_data, orient='index')

        # Преобразуем все значения в json_df в типы данных, которые могут быть сериализованы в JSON
        json_df = json_df.astype(object).where(pd.notnull(json_df), None)

        # Обновите данные в основном DataFrame на основе "Артикул"
        for index, row in json_df.iterrows():
            matching_rows = df[df[index_row] == index].index
            for idx in matching_rows:
                for column in row.index:
                    if column in df.columns and (pd.isna(df.at[idx, column]) or df.at[idx, column] == ""):
                        df.at[idx, column] = row[column]

        # Обновите Google Таблицу только для измененных строк
        updates = []
        headers = df.columns.tolist()
        for index, row in json_df.iterrows():
            matching_rows = df[df[index_row] == index].index
            for idx in matching_rows:
                row_number = idx + 2  # +2 потому что индексация в Google Таблицах начинается с 1, а первая строка - заголовки
                for column in row.index:
                    if column in headers:
                        # +1 потому что индексация в Google Таблицах начинается с 1
                        column_index = headers.index(column) + 1
                        column_letter = column_index_to_letter(column_index)
                        updates.append({'range': f'{column_letter}{row_number}', 'values': [[row[column]]]})

        # self.sheet.batch_update(updates)
        safe_batch_update(
            sheet=self.sheet,
            updates=updates,
            chunk_size=1000,  # Можно настроить под свои needs
            max_retries=5,  # Можно настроить количество попыток
        )

    @retry_on_quota_exceeded()
    async def add_current_time(self, current_time):
        # Find the column index of "дата"
        header_row = self.sheet.row_values(1)
        date_col = header_row.index('Дата') + 1  # Columns are 1-indexed in gspread

        # Find the first empty row in the "дата" column
        last_row = 2

        # Insert the current time
        self.sheet.update_cell(last_row, date_col, current_time)

    # async def test_update(self, data_to_update, header_id='id'):
    #     """Метод добавления данных по id. P.S. пока выглядит лучшим решением обновления данных по уникальному значению"""
    #     # Читаем существующие данные в DataFrame
    #     all_values = self.sheet.get_all_values()
    #
    #     # Разделение заголовков и записей
    #     headers = all_values[0]
    #     records = all_values[1:]
    #
    #     # Создание DataFrame с указанными заголовками
    #     df_existing = pd.DataFrame(records, columns=headers)
    #
    #     try:
    #         df_existing[header_id] = df_existing[header_id].astype(int)
    #     except ValueError as e:
    #         print(f"Ошибка при конвертации 'id' в целые числа: {e}")
    #
    #     # Установка 'id' в качестве индекса
    #     df_existing.set_index(header_id, inplace=True)
    #
    #     df_data = pd.DataFrame(data_to_update)
    #     df_data.set_index(header_id, inplace=True)
    #
    #     # Обновление существующих записей
    #     df_existing.update(df_data)
    #
    #     # Добавление новых записей
    #     new_records = df_data[~df_data.index.isin(df_existing.index)]
    #     if not new_records.empty:
    #         df_existing = pd.concat([df_existing, new_records])
    #
    #     # Преобразование DataFrame обратно в список списков
    #     updated_data = df_existing.reset_index().values.tolist()
    #
    #     # Обновление листа, начиная со второй строки (пропустите заголовки)
    #     self.sheet.update('A2', updated_data)

    # async def test_update(self, data_to_update, header_id='id'):
    #     """Метод добавления данных по заданному заголовку, не затрагивая данные слева от него."""
    #     # Читаем существующие данные в DataFrame
    #     all_values = self.sheet.get_all_values()
    #
    #     # Разделение заголовков и записей
    #     headers = all_values[0]
    #     records = all_values[1:]
    #
    #     # Найти индекс заданного заголовка
    #     try:
    #         header_index = headers.index(header_id)
    #     except ValueError:
    #         print(f"Заголовок '{header_id}' не найден в таблице.")
    #         return
    #
    #     # Получить столбец для обновления
    #     from string import ascii_uppercase
    #     def get_column_letter(index):
    #         column = ""
    #         while index > 0:
    #             index -= 1
    #             column = chr(65 + index % 26) + column
    #             index = index // 26
    #         return column
    #
    #     start_col = get_column_letter(header_index + 1)  # +1 because columns are 1-indexed
    #
    #     # Создание DataFrame с существующими данными, начиная с указанного заголовка
    #     existing_columns = headers[header_index:]
    #     existing_data = [row[header_index:] for row in records]
    #     df_existing = pd.DataFrame(existing_data, columns=existing_columns)
    #
    #     # Установка указанного заголовка в качестве индекса
    #     df_existing.set_index(header_id, inplace=True)
    #
    #     # Создание DataFrame с новыми данными
    #     df_data = pd.DataFrame(data_to_update)
    #     df_data.set_index(header_id, inplace=True)
    #
    #     # Обновление существующих записей
    #     df_existing.update(df_data)
    #
    #     # Добавление новых записей
    #     new_records = df_data[~df_data.index.isin(df_existing.index)]
    #     if not new_records.empty:
    #         df_existing = pd.concat([df_existing, new_records])
    #
    #     # Сброс индекса и преобразование в список списков
    #     updated_df = df_existing.reset_index()
    #     updated_data = updated_df.values.tolist()
    #
    #     # Определить диапазон для обновления
    #     start_row = 2  # Since headers are in row 1
    #     end_col = get_column_letter(header_index + len(existing_columns))
    #     range_str = f"{start_col}{start_row}:{end_col}{start_row + len(updated_data) - 1}"
    #
    #     # Обновление листа в указанном диапазоне
    #     self.sheet.update(range_str, updated_data)
    #
    #     print(f"Данные обновлены в диапазоне {range_str}")
    @retry_on_quota_exceeded()
    async def test_update(self, data_to_update, header_id='id'):
        """Метод добавления данных по заданному заголовку, не затрагивая данные слева от него."""
        # Читаем существующие данные в DataFrame
        all_values = self.sheet.get_all_values()

        # Разделение заголовков и записей
        headers = all_values[0]
        records = all_values[1:]

        # Найти индекс заданного заголовка
        try:
            header_index = headers.index(header_id)
        except ValueError as e:
            logger.warning(f"Error : {e}")
            logger.info(f"Заголовок '{header_id}' не найден в таблице.")
            return

        # Получить столбец для обновления
        def get_column_letter(index):
            column = ""
            while index > 0:
                index -= 1
                column = chr(65 + index % 26) + column
                index = index // 26
            return column

        start_col = get_column_letter(header_index + 1)  # +1 because columns are 1-indexed

        # Создание DataFrame с существующими данными, начиная с указанного заголовка
        existing_columns = headers[header_index:]
        existing_data = [row[header_index:] for row in records]
        df_existing = pd.DataFrame(existing_data, columns=existing_columns)

        # Установка указанного заголовка в качестве индекса
        df_existing.set_index(header_id, inplace=True)

        # Создание DataFrame с новыми данными
        df_data = pd.DataFrame(data_to_update)
        df_data.set_index(header_id, inplace=True)

        # Обновление существующих записей
        df_existing.update(df_data)

        # Добавление новых записей
        new_records = df_data[~df_data.index.isin(df_existing.index)]
        logger.info(f'new_records : {new_records}')
        if not new_records.empty:
            df_existing = pd.concat([df_existing, new_records])
            df_existing = df_existing.dropna(axis='rows')
            logger.info(f'df_existing : {df_existing}')

        # Замена NaN на пустые строки
        df_existing.fillna('', inplace=True)

        # Удаление строк, где все значения (кроме индекса) пусты
        df_existing = df_existing[df_existing.iloc[:, :].ne('').any(axis=1)]

        logger.info(f'df_existing : {df_existing}')
        # Сброс индекса и преобразование в список списков
        updated_df = df_existing.reset_index()
        updated_data = updated_df.values.tolist()

        logger.info(f'updated_data : {updated_data}')

        # Определить диапазон для обновления
        start_row = 2  # Since headers are in row 1
        end_col = get_column_letter(header_index + len(existing_columns))
        range_str = f"{start_col}{start_row}:{end_col}{start_row + len(updated_data) - 1}"

        # Обновление листа в указанном диапазоне
        self.sheet.update(range_str, updated_data)

        logger.info(f"Данные обновлены в диапазоне {range_str}")

    async def update_data_by_wild_and_account(self, data_to_update):
        """Метод добавления данных по уникальным значениям 'ЛК' и 'wild'."""
        # Читаем существующие данные в DataFrame
        all_values = self.sheet.get_all_values()

        # Разделение заголовков и записей
        headers = all_values[0]
        records = all_values[1:]

        # Создание DataFrame с указанными заголовками
        df_existing = pd.DataFrame(records, columns=headers)

        # Установка 'ЛК' и 'wild' в качестве индекса
        df_existing.set_index(['ЛК', 'wild'], inplace=True)

        # Подготовка новых данных
        df_new = pd.DataFrame(data_to_update)
        df_new.set_index(['ЛК', 'wild'], inplace=True)

        # Обновление существующих записей
        df_existing.update(df_new)

        # Добавление новых записей
        new_records = df_new[~df_new.index.isin(df_existing.index)]
        if not new_records.empty:
            df_existing = pd.concat([df_existing, new_records])

        # Сброс индекса и сохранение порядка столбцов
        df_existing = df_existing.reset_index()[headers]

        # Преобразование DataFrame в список списков для записи
        data_to_write = df_existing.values.tolist()
        # Обновление данных в листе, начиная со второй строки
        self.sheet.update('A2', data_to_write, value_input_option="USER_ENTERED")

    async def get_metawild_data(self):
        all_values = self.sheet.get_all_values()
        headers = all_values[0]
        # records = all_values[1:]
        betawild_list = []
        result_data = {}
        # print(all_values)
        index = 0
        for header in headers:
            if header.startswith("wild"):
                result_data[header] = {}
                for values_list in all_values[1:]:
                    if values_list[index] != '' and str(values_list[index + 1]).isdigit():
                        result_data[header][values_list[index]] = int(values_list[index + 1])
                        betawild_list.append(values_list[index])
            index += 1
        logger.info(f"result_data : {result_data}")
        logger.info(f"betawild_list : {betawild_list}")
        return {"metawilds_data": result_data, "betawild_list": betawild_list}
        # df_data = pd.DataFrame(all_values, columns=columns)
        # print(df_data)
        # print(df_data.columns['wild154'])
        # print(df_data['wild154'])
        # # Создание DataFrame с указанными заголовками
        # df_existing = pd.DataFrame(records, columns=headers)

    def get_row_values_by_headers(self, header_row_index, headers):
        """
        Получает значения из указанных столбцов (по названиям) в конкретной строке.

        :param worksheet_name: Название листа (str) или его индекс (int)
        :param row_number: Номер строки (int, начинается с 1)
        :param headers: Список названий столбцов (list[str])
        :return: Список значений в порядке headers (list)
        """
        all_data = self.sheet.get_all_values()  # Все данные листа (включая заголовки)

        # Проверка, что строка с заголовками существует
        if header_row_index > len(all_data):
            return []

        header_row = all_data[header_row_index - 1]  # Получаем заголовки
        col_indices = []

        # Находим индексы столбцов для выбранных заголовков
        for header in headers:
            try:
                col_indices.append(header_row.index(header))
            except ValueError:
                col_indices.append(-1)  # Если заголовок не найден

        # Собираем данные из всех строк ниже заголовков
        result = []
        for row in all_data[header_row_index:]:  # Пропускаем строку с заголовками
            row_values = []
            append_status = True
            for idx in col_indices:
                # if row[idx] == '':
                #     append_status = False
                if idx != -1 and idx < len(row):
                    row_values.append(row[idx])
                else:
                    row_values.append(None)  # Если столбец отсутствует
            if append_status:
                a = tuple(row_values)
                result.append(a)

        return result


def update_columns_in_purchase_calculation(worksheet_name="Продажи"):
    # Дает права на взаимодействие с гугл-таблицами
    gc = gspread.service_account(filename='creds.json')

    # Таблица из которой берем данные
    table_from = gc.open("UNIT 2.0 (tested)")

    #  Таблица в которую закидываем данные
    table_to = gc.open("Условный расчет")

    # Лист откуда берем данные
    sheet_from = table_from.worksheet('MAIN (tested)').get_all_values()
    # Лист куда вставляем данные
    sheet_to = table_to.worksheet(worksheet_name)
    sheet_from_df = pd.DataFrame(sheet_from[1:], columns=sheet_from[0])
    sheet_from_before = sheet_from_df.iloc[:, :3]
    # Данные для вставки в гугл таблицу
    sheet_from_before_data = [sheet_from_before.columns.values.tolist()] + sheet_from_before.values.tolist()
    sheet_to.update(sheet_from_before_data, 'A:C', value_input_option='USER_ENTERED')

    # Данные для вставки в гугл таблицу
    sheet_from_after = sheet_from_df.iloc[:, 4:11]
    sheet_from_after_data = [sheet_from_after.columns.values.tolist()] + sheet_from_after.values.tolist()
    sheet_to.update(sheet_from_after_data, 'E:K', value_input_option='USER_ENTERED')

# # update_columns_in_purchase_calculation()
# #
# from settings import Setting
#
# test = PCGoogleSheet(
#     spreadsheet=Setting().SPREADSHEET,
#     sheet=Setting().SHEET,
#     creds_json=Setting().CREEDS_FILE_NAME
# )
# test.get_cost_price_by_articles()
# # # for i in range(60):
# # #     test.check_last_day_header_from_table('11-02')
