from __future__ import annotations

import argparse
import asyncio
import json
from collections import Counter
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

import aiohttp
import pandas as pd

from infrastructure.API.rate_limiters.wb_limiter import global_wb_rate_limiter
from infrastructure.API.wildberries.content.cards import CardsWBAPI
from logger import get_logger
from settings import get_wb_tokens


logger = get_logger()

DocumentType = Literal["сертификат", "декларация"]

DECLARATION_CHAR_ID = 15001135
CERTIFICATE_CHAR_ID = 15001136
DATE_FROM_CHAR_ID = 15001137
DATE_TO_CHAR_ID = 15001138

DEFAULT_DATE_FORMAT = "%d.%m.%Y"
DATE_FORMATS = (
    ("%d.%m.%Y", "%d.%m.%Y"),
    ("%Y-%m-%d", "%Y-%m-%d"),
    ("%d/%m/%Y", "%d/%m/%Y"),
)

HEADER_ALIASES: dict[str, set[str]] = {
    "nm_id": {"артикул", "nmid", "nm id", "nm_id"},
    "account": {"лк", "кабинет", "аккаунт", "account"},
    "wild": {"wild", "вайлд", "наш артикул"},
    "title": {"название", "наименование"},
    "subject": {"предмет", "категория"},
    "document_number": {"номер", "номер документа"},
    "date_from": {"дата начала", "начало", "дата начала действия", "действует с"},
    "date_to": {"дата окончания", "окончание", "дата окончания действия", "действует до"},
}


class RowValidationError(ValueError):
    """Ошибка валидации строки Excel."""


@dataclass(slots=True)
class CertificateRow:
    excel_row_number: int
    account_raw: str
    account: str
    nm_id: int | None
    wild: str
    title: str
    subject: str
    document_type: DocumentType | str
    document_number: str
    date_from: date | None
    date_to: date | None
    validation_error: str = ""


@dataclass(slots=True)
class PayloadPreviewEntry:
    account: str
    nm_id: int
    characteristic_id: int
    old_value: str
    new_value: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "account": self.account,
            "nmID": self.nm_id,
            "characteristic_id": self.characteristic_id,
            "old_value": self.old_value,
            "new_value": self.new_value,
        }


@dataclass(slots=True)
class ProcessingResult:
    excel_row_number: int
    account: str
    nm_id: str
    wild: str
    title: str
    subject: str
    document_type: str
    document_number: str
    date_from: str
    date_to: str
    status: str
    error: str
    wb_request_sent: bool
    processed_at: str
    error_category: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "excel_row_number": self.excel_row_number,
            "account": self.account,
            "nmID": self.nm_id,
            "wild": self.wild,
            "Название": self.title,
            "Предмет": self.subject,
            "document_type": self.document_type,
            "document_number": self.document_number,
            "date_from": self.date_from,
            "date_to": self.date_to,
            "status": self.status,
            "error": self.error,
            "wb_request_sent": self.wb_request_sent,
            "processed_at": self.processed_at,
            "error_category": self.error_category,
        }


class OneTimeWBCertificatesUploader:
    def __init__(
        self,
        file_path: Path,
        dry_run: bool,
        limit: int | None = None,
        only_accounts: set[str] | None = None,
        only_nm_ids: set[int] | None = None,
        report_dir: Path | None = None,
        debug_save_limit: int = 0,
    ) -> None:
        self.file_path = file_path
        self.dry_run = dry_run
        self.limit = limit
        self.only_accounts = {account.capitalize() for account in (only_accounts or set())}
        self.only_nm_ids = only_nm_ids or set()
        self.report_dir = report_dir or Path("reports")
        self.debug_save_limit = debug_save_limit
        self._debug_saved = 0
        self._processed_keys: set[tuple[str, int]] = set()
        self._wild_resolution_cache: dict[
            tuple[tuple[str, ...], str],
            list[tuple[str, dict[str, Any]]] | str,
        ] = {}

    async def run(self) -> Path:
        tokens = await get_wb_tokens()
        global_wb_rate_limiter.set_active_accounts(list(tokens.keys()))

        rows = self._load_rows()
        results: list[ProcessingResult] = []
        payload_preview: list[PayloadPreviewEntry] = []

        async with aiohttp.ClientSession() as session:
            for row in rows:
                row_results, preview_entries = await self._process_row(row=row, session=session, tokens=tokens)
                results.extend(row_results)
                payload_preview.extend(preview_entries)
                for result in row_results:
                    logger.info(
                        "[{}] Результат nmID={}: status={}, wb_request_sent={}, error={}",
                        result.account,
                        result.nm_id or "n/a",
                        result.status,
                        result.wb_request_sent,
                        result.error or "-",
                    )

        report_path = self._write_report(results=results, payload_preview=payload_preview)
        logger.info("Разовая загрузка сертификатов завершена. Отчёт: {}", report_path)
        return report_path

    def _load_rows(self) -> list[CertificateRow]:
        logger.info("Чтение Excel-файла сертификатов: {}", self.file_path)
        dataframe = pd.read_excel(self.file_path, dtype=object)
        column_map = self._resolve_columns(list(dataframe.columns))

        rows: list[CertificateRow] = []
        for index, raw_row in dataframe.iterrows():
            excel_row_number = index + 2

            try:
                row = self._parse_row(raw_row=raw_row, excel_row_number=excel_row_number, column_map=column_map)
            except RowValidationError as exc:
                account_column = column_map.get("account")
                account_raw = self._stringify_cell(raw_row.get(account_column)) if account_column else ""
                row = CertificateRow(
                    excel_row_number=excel_row_number,
                    account_raw=account_raw,
                    account=account_raw.capitalize(),
                    nm_id=None,
                    wild=self._stringify_cell(raw_row.get(column_map.get("wild"))),
                    title=self._stringify_cell(raw_row.get(column_map.get("title"))),
                    subject=self._stringify_cell(raw_row.get(column_map.get("subject"))),
                    document_type="",
                    document_number=self._stringify_cell(raw_row.get(column_map.get("document_number"))),
                    date_from=None,
                    date_to=None,
                    validation_error=str(exc),
                )

            if self.only_accounts and row.account and row.account not in self.only_accounts:
                continue

            if self.only_nm_ids and row.nm_id is not None and row.nm_id not in self.only_nm_ids:
                continue

            rows.append(row)

            if self.limit is not None and len(rows) >= self.limit:
                break

        return rows

    def _resolve_columns(self, headers: list[Any]) -> dict[str, Any]:
        original_headers = ["" if pd.isna(header) else str(header).strip() for header in headers]
        normalized_headers = [self._normalize_header(header) for header in original_headers]

        def find_by_alias(field_name: str) -> Any | None:
            aliases = HEADER_ALIASES.get(field_name, set())
            for original, normalized in zip(original_headers, normalized_headers, strict=False):
                if normalized in aliases:
                    return original
            return None

        nm_id_column = find_by_alias("nm_id")
        account_column = find_by_alias("account")
        number_column = find_by_alias("document_number")
        wild_column = find_by_alias("wild")
        title_column = find_by_alias("title")
        subject_column = find_by_alias("subject")

        doc_type_column = None
        for original, normalized in zip(original_headers, normalized_headers, strict=False):
            if normalized in {
                "докумнет из реестра",
                "документ из реестра",
                "разрешительные документы для wb",
                "разрешительные документы",
                "тип документа",
            }:
                doc_type_column = original
                break
            if ("докум" in normalized and "реестр" in normalized) or (
                "документ" in normalized and "реестр" in normalized
            ):
                doc_type_column = original
                break
            if "разрешительн" in normalized and "документ" in normalized:
                doc_type_column = original
                break

        if not nm_id_column and not wild_column:
            raise RowValidationError("Не найдена колонка 'Артикул' или 'wild'.")
        if not doc_type_column:
            raise RowValidationError("Не найдена колонка типа документа.")
        if not number_column:
            raise RowValidationError("Не найдена колонка 'Номер'.")

        date_from_column = find_by_alias("date_from")
        date_to_column = find_by_alias("date_to")

        number_index = original_headers.index(number_column)
        if date_from_column is None and len(original_headers) > number_index + 1:
            date_from_column = original_headers[number_index + 1]
        if date_to_column is None and len(original_headers) > number_index + 2:
            date_to_column = original_headers[number_index + 2]

        if date_from_column is None or date_to_column is None:
            raise RowValidationError("Не удалось определить две колонки с датами после колонки 'Номер'.")

        return {
            "nm_id": nm_id_column,
            "account": account_column,
            "wild": wild_column,
            "title": title_column,
            "subject": subject_column,
            "document_type": doc_type_column,
            "document_number": number_column,
            "date_from": date_from_column,
            "date_to": date_to_column,
        }

    def _parse_row(
        self,
        raw_row: pd.Series,
        excel_row_number: int,
        column_map: dict[str, Any],
    ) -> CertificateRow:
        nm_id = self._parse_optional_nm_id(raw_row.get(column_map.get("nm_id")))
        account_column = column_map.get("account")
        account_raw = self._stringify_cell(raw_row.get(account_column)) if account_column else ""
        wild = self._stringify_cell(raw_row.get(column_map.get("wild")))

        if nm_id is None and not wild:
            raise RowValidationError("Строка не содержит ни nmID, ни wild.")
        if nm_id is not None and account_column and not account_raw:
            raise RowValidationError("Пустой ЛК.")

        document_type = self._parse_document_type(raw_row.get(column_map["document_type"]))
        document_number = self._stringify_cell(raw_row.get(column_map["document_number"]))
        if not document_number:
            raise RowValidationError("Пустой номер документа.")

        date_from = self._parse_excel_date(raw_row.get(column_map["date_from"]), "дата начала")
        date_to = self._parse_excel_date(raw_row.get(column_map["date_to"]), "дата окончания")
        if date_to < date_from:
            raise RowValidationError("Дата окончания раньше даты начала.")

        return CertificateRow(
            excel_row_number=excel_row_number,
            account_raw=account_raw,
            account=account_raw.capitalize(),
            nm_id=nm_id,
            wild=wild,
            title=self._stringify_cell(raw_row.get(column_map.get("title"))),
            subject=self._stringify_cell(raw_row.get(column_map.get("subject"))),
            document_type=document_type,
            document_number=document_number,
            date_from=date_from,
            date_to=date_to,
        )

    async def _process_row(
        self,
        row: CertificateRow,
        session: aiohttp.ClientSession,
        tokens: dict[str, str],
    ) -> tuple[list[ProcessingResult], list[PayloadPreviewEntry]]:
        processed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        if row.validation_error:
            return (
                [
                    self._build_result(
                        row=row,
                        status="error",
                        error=row.validation_error,
                        wb_request_sent=False,
                        processed_at=processed_at,
                        error_category="validation",
                    )
                ],
                [],
            )

        if row.date_from is None or row.date_to is None:
            return (
                [
                    self._build_result(
                        row=row,
                        status="error",
                        error="Строка не содержит валидных обязательных данных.",
                        wb_request_sent=False,
                        processed_at=processed_at,
                        error_category="validation",
                    )
                ],
                [],
            )

        try:
            resolved_rows_and_cards = await self._resolve_rows_and_cards(row=row, session=session, tokens=tokens)
        except RowValidationError as exc:
            return (
                [
                    self._build_result(
                        row=row,
                        status="error",
                        error=str(exc),
                        wb_request_sent=False,
                        processed_at=processed_at,
                        error_category="validation",
                    )
                ],
                [],
            )
        except Exception as exc:
            logger.exception(
                "[{}] Ошибка разрешения карточки для wild={} nmID={}: {}",
                row.account or "-",
                row.wild or "-",
                row.nm_id or "n/a",
                exc,
            )
            return (
                [
                    self._build_result(
                        row=row,
                        status="error",
                        error=f"Ошибка чтения карточки WB: {exc}",
                        wb_request_sent=False,
                        processed_at=processed_at,
                        error_category="wb",
                    )
                ],
                [],
            )

        results: list[ProcessingResult] = []
        payload_preview: list[PayloadPreviewEntry] = []

        for resolved_row, raw_card in resolved_rows_and_cards:
            result, preview_entries = await self._process_resolved_row(
                row=resolved_row,
                raw_card=raw_card,
                session=session,
                processed_at=processed_at,
            )
            results.append(result)
            payload_preview.extend(preview_entries)

        return results, payload_preview

    def _build_update_payload(
        self,
        raw_card: dict[str, Any],
        row: CertificateRow,
    ) -> tuple[dict[str, Any], list[PayloadPreviewEntry], bool]:
        if row.nm_id is None or row.date_from is None or row.date_to is None:
            raise RowValidationError("Для обновления карточки не хватает обязательных данных строки.")
        if "vendorCode" not in raw_card:
            raise RowValidationError("В карточке WB отсутствует vendorCode.")
        if "dimensions" not in raw_card:
            raise RowValidationError("В карточке WB отсутствуют dimensions.")
        if not raw_card.get("sizes"):
            raise RowValidationError("В карточке WB отсутствуют sizes.")

        payload = {
            "nmID": raw_card["nmID"],
            "vendorCode": raw_card["vendorCode"],
            "dimensions": self._build_dimensions_payload(raw_card["dimensions"]),
            "characteristics": self._build_characteristics_payload(raw_card.get("characteristics", [])),
            "sizes": self._build_sizes_payload(raw_card["sizes"]),
        }

        kiz_marked = raw_card.get("kizMarked", raw_card.get("needKiz"))
        if kiz_marked is not None:
            payload["kizMarked"] = kiz_marked

        for optional_field in ("brand", "title", "description"):
            if optional_field in raw_card:
                payload[optional_field] = raw_card.get(optional_field)

        target_doc_char_id = CERTIFICATE_CHAR_ID if row.document_type == "сертификат" else DECLARATION_CHAR_ID
        existing_map = {item["id"]: item for item in payload["characteristics"] if "id" in item}

        date_from_value = self._format_date_for_characteristic(
            existing_value=existing_map.get(DATE_FROM_CHAR_ID, {}).get("value"),
            target_date=row.date_from,
        )
        date_to_value = self._format_date_for_characteristic(
            existing_value=existing_map.get(DATE_TO_CHAR_ID, {}).get("value"),
            target_date=row.date_to,
        )

        updates = {
            target_doc_char_id: row.document_number,
            DATE_FROM_CHAR_ID: date_from_value,
            DATE_TO_CHAR_ID: date_to_value,
        }

        preview_entries: list[PayloadPreviewEntry] = []
        changed = False
        for char_id, new_value in updates.items():
            old_value, updated_value, item_changed = self._upsert_characteristic(
                characteristics=payload["characteristics"],
                characteristic_id=char_id,
                new_value=new_value,
            )
            preview_entries.append(
                PayloadPreviewEntry(
                    account=row.account,
                    nm_id=row.nm_id,
                    characteristic_id=char_id,
                    old_value=old_value,
                    new_value=updated_value,
                )
            )
            changed = changed or item_changed

        return payload, preview_entries, changed

    @staticmethod
    def _build_dimensions_payload(dimensions: dict[str, Any]) -> dict[str, Any]:
        result = {
            "length": dimensions["length"],
            "width": dimensions["width"],
            "height": dimensions["height"],
        }
        if "weightBrutto" in dimensions:
            result["weightBrutto"] = dimensions["weightBrutto"]
        return result

    @staticmethod
    def _build_characteristics_payload(characteristics: list[dict[str, Any]]) -> list[dict[str, Any]]:
        payload_characteristics: list[dict[str, Any]] = []
        for item in characteristics:
            if "id" not in item:
                continue
            payload_characteristics.append(
                {
                    "id": item["id"],
                    "value": deepcopy(item.get("value")),
                }
            )
        return payload_characteristics

    @staticmethod
    def _build_sizes_payload(sizes: list[dict[str, Any]]) -> list[dict[str, Any]]:
        payload_sizes: list[dict[str, Any]] = []
        for item in sizes:
            size_payload = {
                "chrtID": item["chrtID"],
                "techSize": item.get("techSize"),
                "wbSize": item.get("wbSize"),
                "skus": list(item.get("skus", [])),
            }
            if item.get("price") is not None:
                size_payload["price"] = item["price"]
            payload_sizes.append(size_payload)
        return payload_sizes

    def _upsert_characteristic(
        self,
        characteristics: list[dict[str, Any]],
        characteristic_id: int,
        new_value: str,
    ) -> tuple[str, str, bool]:
        for item in characteristics:
            if item.get("id") != characteristic_id:
                continue

            old_value = self._stringify_characteristic_value(item.get("value"))
            item["value"] = self._shape_characteristic_value(
                current_value=item.get("value"),
                replacement_value=new_value,
            )
            updated_value = self._stringify_characteristic_value(item.get("value"))
            return old_value, updated_value, old_value != updated_value

        characteristics.append({"id": characteristic_id, "value": [new_value]})
        return "", new_value, True

    def _format_date_for_characteristic(self, existing_value: Any, target_date: date) -> str:
        existing_string = self._stringify_characteristic_value(existing_value)
        for parse_format, output_format in DATE_FORMATS:
            try:
                datetime.strptime(existing_string, parse_format)
                return target_date.strftime(output_format)
            except ValueError:
                continue

        return target_date.strftime(DEFAULT_DATE_FORMAT)

    @staticmethod
    def _shape_characteristic_value(current_value: Any, replacement_value: str) -> Any:
        if isinstance(current_value, list):
            return [replacement_value]
        return replacement_value

    @staticmethod
    def _stringify_characteristic_value(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, list):
            return ", ".join(str(item).strip() for item in value if item not in (None, ""))
        return str(value).strip()

    def _save_debug_payload_if_needed(self, row: CertificateRow, payload: dict[str, Any]) -> None:
        if self.debug_save_limit <= 0 or self._debug_saved >= self.debug_save_limit:
            return

        debug_dir = self.report_dir / "debug"
        debug_dir.mkdir(parents=True, exist_ok=True)
        filename = f"{row.account}_{row.nm_id}_{self._debug_saved + 1}.json"
        path = debug_dir / filename
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        self._debug_saved += 1

    def _write_report(
        self,
        results: list[ProcessingResult],
        payload_preview: list[PayloadPreviewEntry],
    ) -> Path:
        self.report_dir.mkdir(parents=True, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        report_path = self.report_dir / f"wb_certificates_upload_report_{timestamp}.xlsx"

        details_df = pd.DataFrame([result.to_dict() for result in results])
        preview_df = pd.DataFrame([entry.to_dict() for entry in payload_preview])

        status_counter = Counter(result.status for result in results)
        error_category_counter = Counter(result.error_category for result in results if result.error_category)
        account_counter = Counter(result.account for result in results if result.account)

        summary_df = pd.DataFrame(
            [
                {"metric": "total_rows", "value": len(results)},
                {"metric": "success", "value": status_counter.get("success", 0)},
                {"metric": "skipped", "value": status_counter.get("skipped", 0)},
                {"metric": "error", "value": status_counter.get("error", 0)},
                {"metric": "validation_errors", "value": error_category_counter.get("validation", 0)},
                {"metric": "wb_errors", "value": error_category_counter.get("wb", 0)},
                {"metric": "duplicates", "value": error_category_counter.get("duplicate", 0)},
                {"metric": "dry_run_prepared", "value": error_category_counter.get("dry_run", 0)},
                {"metric": "no_changes", "value": error_category_counter.get("noop", 0)},
            ]
        )

        accounts_df = pd.DataFrame(
            [
                {"account": account, "rows": count}
                for account, count in sorted(account_counter.items())
            ]
        )

        with pd.ExcelWriter(report_path, engine="openpyxl") as writer:
            summary_df.to_excel(writer, sheet_name="summary", index=False)
            accounts_df.to_excel(writer, sheet_name="summary", index=False, startrow=len(summary_df) + 2)
            details_df.to_excel(writer, sheet_name="details", index=False)
            preview_df.to_excel(writer, sheet_name="payload_preview", index=False)

        return report_path

    def _build_result(
        self,
        row: CertificateRow,
        status: str,
        error: str,
        wb_request_sent: bool,
        processed_at: str,
        error_category: str,
    ) -> ProcessingResult:
        return ProcessingResult(
            excel_row_number=row.excel_row_number,
            account=row.account or row.account_raw,
            nm_id="" if row.nm_id is None else str(row.nm_id),
            wild=row.wild,
            title=row.title,
            subject=row.subject,
            document_type=row.document_type,
            document_number=row.document_number,
            date_from="" if row.date_from is None else row.date_from.strftime(DEFAULT_DATE_FORMAT),
            date_to="" if row.date_to is None else row.date_to.strftime(DEFAULT_DATE_FORMAT),
            status=status,
            error=error,
            wb_request_sent=wb_request_sent,
            processed_at=processed_at,
            error_category=error_category,
        )

    async def _process_resolved_row(
        self,
        row: CertificateRow,
        raw_card: dict[str, Any],
        session: aiohttp.ClientSession,
        processed_at: str,
    ) -> tuple[ProcessingResult, list[PayloadPreviewEntry]]:
        if self.only_nm_ids and row.nm_id not in self.only_nm_ids:
            return (
                self._build_result(
                    row=row,
                    status="skipped",
                    error="Строка не входит в фильтр --only-nm-id после разрешения wild.",
                    wb_request_sent=False,
                    processed_at=processed_at,
                    error_category="filter",
                ),
                [],
            )

        key = (row.account, row.nm_id)
        if key in self._processed_keys:
            return (
                self._build_result(
                    row=row,
                    status="skipped",
                    error="Повторная строка для account + nmID в одном файле.",
                    wb_request_sent=False,
                    processed_at=processed_at,
                    error_category="duplicate",
                ),
                [],
            )

        self._processed_keys.add(key)
        logger.info(
            "[{}] Подготовка обновления сертификата для nmID={} wild={}",
            row.account,
            row.nm_id,
            row.wild or "-",
        )
        client = CardsWBAPI(session=session, account_name=row.account)

        logger.info(
            "[{}] Карточка nmID={} прочитана. vendorCode={}",
            row.account,
            row.nm_id,
            raw_card.get("vendorCode", ""),
        )

        try:
            payload, preview_entries, changed = self._build_update_payload(raw_card=raw_card, row=row)
        except RowValidationError as exc:
            return (
                self._build_result(
                    row=row,
                    status="error",
                    error=str(exc),
                    wb_request_sent=False,
                    processed_at=processed_at,
                    error_category="validation",
                ),
                [],
            )

        logger.info(
            "[{}] Payload для nmID={} собран. changed={}, preview_changes={}",
            row.account,
            row.nm_id,
            changed,
            len(preview_entries),
        )

        if not changed:
            return (
                self._build_result(
                    row=row,
                    status="skipped",
                    error="Требуемые значения уже совпадают с карточкой WB.",
                    wb_request_sent=False,
                    processed_at=processed_at,
                    error_category="noop",
                ),
                preview_entries,
            )

        self._save_debug_payload_if_needed(row=row, payload=payload)

        if self.dry_run:
            logger.info(
                "[{}] dry_run для nmID={} готов. Update в WB не отправляется.",
                row.account,
                row.nm_id,
            )
            return (
                self._build_result(
                    row=row,
                    status="skipped",
                    error="dry_run: payload подготовлен, запрос в WB не отправлялся.",
                    wb_request_sent=False,
                    processed_at=processed_at,
                    error_category="dry_run",
                ),
                preview_entries,
            )

        try:
            logger.info("[{}] Отправка update для nmID={} в WB...", row.account, row.nm_id)
            update_response = await client.update_card(payload)
        except Exception as exc:
            logger.exception("[{}] Ошибка обновления карточки nmID={}: {}", row.account, row.nm_id, exc)
            return (
                self._build_result(
                    row=row,
                    status="error",
                    error=f"Ошибка update WB: {exc}",
                    wb_request_sent=True,
                    processed_at=processed_at,
                    error_category="wb",
                ),
                preview_entries,
            )

        logger.info(
            "[{}] Update для nmID={} завершён успешно. Ключи ответа: {}",
            row.account,
            row.nm_id,
            sorted(update_response.keys())[:8] if isinstance(update_response, dict) else [],
        )

        return (
            self._build_result(
                row=row,
                status="success",
                error="",
                wb_request_sent=True,
                processed_at=processed_at,
                error_category="",
            ),
            preview_entries,
        )

    async def _resolve_rows_and_cards(
        self,
        row: CertificateRow,
        session: aiohttp.ClientSession,
        tokens: dict[str, str],
    ) -> list[tuple[CertificateRow, dict[str, Any]]]:
        if row.nm_id is not None:
            if not row.account:
                raise RowValidationError("Для строки с nmID не указан кабинет WB.")
            if row.account not in tokens:
                raise RowValidationError(f"Не найден токен WB для кабинета '{row.account_raw}'.")

            client = CardsWBAPI(session=session, account_name=row.account)
            raw_card = await client.get_card_raw(nm_id=row.nm_id)
            if not raw_card:
                raise RowValidationError("Карточка WB не найдена по account + nmID.")
            return [(row, raw_card)]

        if not row.wild:
            raise RowValidationError("Для поиска карточки без nmID нужен заполненный wild.")

        accounts_scope = self._get_accounts_scope(row=row, tokens=tokens)
        if not accounts_scope:
            raise RowValidationError("Не найдено ни одного кабинета WB для поиска карточки по wild.")

        cache_key = (tuple(accounts_scope), self._normalize_vendor_code(row.wild))
        cached_value = self._wild_resolution_cache.get(cache_key)
        if isinstance(cached_value, str):
            raise RowValidationError(cached_value)
        if cached_value is not None:
            return [
                (self._apply_resolved_identity(row=row, account_name=account_name, raw_card=raw_card), raw_card)
                for account_name, raw_card in cached_value
            ]

        target_wild = self._normalize_vendor_code(row.wild)
        matches: list[tuple[str, dict[str, Any]]] = []

        for account_name in accounts_scope:
            client = CardsWBAPI(session=session, account_name=account_name)
            async for candidate in client.iter_exists_cards_raw(vendor_code=row.wild):
                candidate_vendor_code = self._normalize_vendor_code(candidate.get("vendorCode"))
                if candidate_vendor_code != target_wild:
                    continue
                matches.append((account_name, candidate))
                break

        if not matches:
            error_message = f"Карточка WB не найдена по wild='{row.wild}' в выбранных кабинетах."
            self._wild_resolution_cache[cache_key] = error_message
            raise RowValidationError(error_message)

        self._wild_resolution_cache[cache_key] = matches
        return [
            (self._apply_resolved_identity(row=row, account_name=account_name, raw_card=raw_card), raw_card)
            for account_name, raw_card in matches
        ]

    def _apply_resolved_identity(
        self,
        row: CertificateRow,
        account_name: str,
        raw_card: dict[str, Any],
    ) -> CertificateRow:
        return replace(
            row,
            account_raw=row.account_raw or account_name,
            account=account_name,
            nm_id=int(raw_card["nmID"]),
            wild=self._stringify_cell(raw_card.get("vendorCode")) or row.wild,
            title=row.title or self._stringify_cell(raw_card.get("title")),
            subject=row.subject or self._stringify_cell(raw_card.get("subjectName") or raw_card.get("object")),
        )

    def _get_accounts_scope(self, row: CertificateRow, tokens: dict[str, str]) -> list[str]:
        if row.account:
            return [row.account] if row.account in tokens else []
        if self.only_accounts:
            return [account for account in sorted(self.only_accounts) if account in tokens]
        return sorted(tokens.keys())

    @staticmethod
    def _normalize_vendor_code(value: Any) -> str:
        return str(value or "").strip().lower()

    @staticmethod
    def _normalize_header(value: str) -> str:
        return " ".join(value.replace("\n", " ").replace("\t", " ").lower().replace("ё", "е").split())

    @staticmethod
    def _stringify_cell(value: Any) -> str:
        if value is None or pd.isna(value):
            return ""
        if isinstance(value, float) and value.is_integer():
            return str(int(value))
        return str(value).strip()

    def _parse_nm_id(self, value: Any) -> int:
        string_value = self._stringify_cell(value)
        if not string_value:
            raise RowValidationError("Пустой Артикул.")
        if string_value.endswith(".0"):
            string_value = string_value[:-2]
        if not string_value.isdigit():
            raise RowValidationError(f"Артикул должен быть числом: {string_value}")
        return int(string_value)

    def _parse_optional_nm_id(self, value: Any) -> int | None:
        string_value = self._stringify_cell(value)
        if not string_value:
            return None
        return self._parse_nm_id(value)

    def _parse_document_type(self, value: Any) -> DocumentType:
        string_value = self._stringify_cell(value).lower().replace("ё", "е")
        if "сертифик" in string_value:
            return "сертификат"
        if "декларац" in string_value:
            return "декларация"
        raise RowValidationError(f"Неизвестный тип документа: {string_value}")

    def _parse_excel_date(self, value: Any, field_name: str) -> date:
        if value is None or pd.isna(value):
            raise RowValidationError(f"Пустая {field_name}.")

        if isinstance(value, pd.Timestamp):
            return value.date()
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value

        if isinstance(value, (int, float)) and not isinstance(value, bool):
            converted = pd.to_datetime(value, unit="D", origin="1899-12-30", errors="coerce")
            if pd.notna(converted):
                return converted.date()

        string_value = self._stringify_cell(value)
        if not string_value:
            raise RowValidationError(f"Пустая {field_name}.")

        parsed = pd.to_datetime(string_value, dayfirst=True, errors="coerce")
        if pd.isna(parsed):
            raise RowValidationError(f"Не удалось распознать {field_name}: {string_value}")

        return parsed.date()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Разовая загрузка сертификатов/деклараций в карточки WB.")
    parser.add_argument("--file", required=True, help="Путь к Excel-файлу с сертификатами.")
    parser.add_argument("--dry-run", action="store_true", help="Подготовить payload и отчёт без отправки в WB.")
    parser.add_argument("--apply", action="store_true", help="Отправить update-запросы в WB.")
    parser.add_argument("--limit", type=int, default=None, help="Ограничить обработку первыми N строками.")
    parser.add_argument(
        "--only-account",
        dest="only_accounts",
        action="append",
        default=[],
        help="Ограничить обработку выбранным кабинетом WB. Можно передать несколько раз.",
    )
    parser.add_argument(
        "--only-nm-id",
        dest="only_nm_ids",
        action="append",
        type=int,
        default=[],
        help="Ограничить обработку выбранным nmID. Можно передать несколько раз.",
    )
    parser.add_argument(
        "--report-dir",
        default="reports",
        help="Директория для Excel-отчёта и debug payload.",
    )
    parser.add_argument(
        "--debug-save-limit",
        type=int,
        default=0,
        help="Сохранить первые N payload в JSON для отладки.",
    )
    return parser.parse_args()


async def async_main() -> Path:
    args = parse_args()
    if args.apply and args.dry_run:
        raise ValueError("Нельзя одновременно использовать --apply и --dry-run.")

    dry_run = not args.apply

    uploader = OneTimeWBCertificatesUploader(
        file_path=Path(args.file),
        dry_run=dry_run,
        limit=args.limit,
        only_accounts=set(args.only_accounts),
        only_nm_ids=set(args.only_nm_ids),
        report_dir=Path(args.report_dir),
        debug_save_limit=args.debug_save_limit,
    )
    return await uploader.run()


def main() -> None:
    report_path = asyncio.run(async_main())
    print(report_path)


if __name__ == "__main__":
    main()
