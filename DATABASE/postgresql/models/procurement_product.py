from enum import StrEnum

from pydantic import BaseModel, Field, field_validator


class ProcurementProductCertificationType(StrEnum):
    """
    Тип сертификации товара из таблицы закупщиков.
    """

    STR = "СТР"
    EAC = "ЕАС"
    NONE = "NONE"


class ProcurementProductSheetRow(BaseModel):
    """
    Данные товара из Google-таблицы закупщиков.
    """

    product_id: str = Field(..., description="Артикул")
    title: str = Field(..., description="Название")
    items_per_box: int | None = Field(None, description="Количество товара в одном коробе")
    width: float | None = Field(None, description="Ширина, м")
    length: float | None = Field(None, description="Длина, м")
    height: float | None = Field(None, description="Высота, м")
    gross_weight: float | None = Field(None, description="Вес брутто транспортного короба, кг")
    certification_type: ProcurementProductCertificationType | None = Field(
        default=ProcurementProductCertificationType.NONE,
        description="Тип сертификации",
    )
    color: str | None = Field(None, description="Цвет")
    material: str | None = Field(None, description="Материал")
    supplier: str | None = Field(None, description="Поставщик")

    @field_validator("product_id", mode="before")
    @classmethod
    def normalize_product_id(cls, value):
        if isinstance(value, str):
            value = value.strip()

        return value

    @field_validator("title", "color", "material", mode="before")
    @classmethod
    def normalize_capitalized_string(cls, value):
        value = normalize_nullable_string(value)

        if value is None:
            return None

        return value.lower().capitalize()

    @field_validator("supplier", mode="before")
    @classmethod
    def normalize_supplier(cls, value):
        return normalize_nullable_string(value)

    @field_validator("items_per_box", mode="before")
    @classmethod
    def normalize_items_per_box(cls, value):
        value = normalize_nullable_string(value)
        if value is None:
            return None

        if isinstance(value, str):
            return int(float(value.replace(",", ".")))

        return value

    @field_validator("width", "length", "height", mode="before")
    @classmethod
    def normalize_size(cls, value):
        value = normalize_nullable_float(value)
        if value is None:
            return None

        return value

    @field_validator("gross_weight", mode="before")
    @classmethod
    def normalize_gross_weight(cls, value):
        return normalize_nullable_float(value)

    @field_validator("certification_type", mode="before")
    @classmethod
    def normalize_certification_type(cls, value):
        value = normalize_nullable_string(value)

        if value is None:
            return None

        normalized = value.upper()

        if normalized == "STR":
            return ProcurementProductCertificationType.STR

        # если передано латиницей
        if normalized == "EAC":
            return ProcurementProductCertificationType.EAC

        if normalized not in ProcurementProductCertificationType:
            return ProcurementProductCertificationType.NONE
        
        return normalized


def normalize_nullable_string(value):
    if isinstance(value, str):
        value = value.strip()
        return value or None

    return value


def normalize_nullable_float(value):
    value = normalize_nullable_string(value)
    if value is None:
        return None

    if isinstance(value, str):
        return float(value.replace(",", "."))

    return value
