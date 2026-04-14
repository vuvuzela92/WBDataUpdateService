from enum import Enum

from pydantic import BaseModel, Field


class CertificationType(str, Enum):
    """Тип сертификата или знака соответствия."""
    EAC = "ЕАС"       # Евразийское соответствие
    STR = "СТР"       # Свидетельство о госрегистрации
    NONE = "NONE"     # Отсутствует / Не требуется


class BoxSize(BaseModel):
    "Размер короба."
    length: float = Field(..., gt=0, description="Длина, см")
    width: float = Field(..., gt=0, description="Ширина, см")
    height: float = Field(..., gt=0, description="Высота, см")


class BoxDataRequest(BaseModel):
    """Данные для одного короба."""
    name: str = Field(..., description="Название", max_length=128)
    article: str = Field(..., description="Артикул", max_length=16)
    color: str | None = Field(None, description="Цвет", max_length=64)
    gross_weight: float = Field(..., description="Вес брутто, кг", gt=0)
    net_weight: float = Field(..., description="Вес нетто, кг", gt=0)
    box_size: BoxSize = Field(..., description="Размер короба, см")
    produced_in: str | None = Field(None, description="Произведено в", max_length=64)
    proforma_number: str | None = Field(None, description="Номер проформы", max_length=128)
    items_per_box: int | None = Field(None, description="Количество в коробе", gt=0)
    total_boxes: int = Field(..., description="Количество коробов", gt=0, le=500)
    name_en: str | None = Field(None, description="Название, en", max_length=128)
    color_en: str | None = Field(None, description="Цвет, en", max_length=64)
    produced_in_en: str | None = Field(None, description="Произведено в, en", max_length=64)
    certification_type: CertificationType = Field(
        default=CertificationType.NONE, 
        description="Тип сертификата соответствия (ЕАС, СТР или отсутствует)"
    )

