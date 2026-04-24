from enum import Enum

from pydantic import BaseModel, Field, field_validator


class CertificationType(str, Enum):
    """Тип сертификата или знака соответствия."""
    EAC = "ЕАС"       # Евразийское соответствие
    STR = "СТР"       # Свидетельство о госрегистрации
    NONE = "NONE"     # Отсутствует / Не требуется

    
class BoxSize(BaseModel):
    "Размер короба."
    length: float = Field(..., ge=0, description="Длина, см") # >=0 нужно потому что заполнил нулями пустоты в файле (согласовано)
    width: float = Field(..., ge=0, description="Ширина, см") # >=0 нужно потому что заполнил нулями пустоты в файле (согласовано)
    height: float = Field(..., ge=0, description="Высота, см") # >=0 нужно потому что заполнил нулями пустоты в файле (согласовано)

    @field_validator("length", "width", "height", mode="before")
    @classmethod
    def normalize_float(cls, value):
        if value is None:
            return value

        if isinstance(value, str):
            value = value.strip().replace(",", ".")
            return value or None

        return value


class BoxData(BaseModel): #TODO: не добавил поля с английскими названиями
    """Данные для одного короба."""
    name: str = Field(..., description="Название", max_length=128)
    article: str = Field(..., description="Артикул", max_length=16)
    color: str | None = Field(None, description="Цвет", max_length=64)
    gross_weight: float = Field(..., description="Вес брутто, кг", ge=0) # данные в файле битые, пустоты заменил на 0 и пришлось делать проверку >=0
    # net_weight: float | None = Field(..., description="Вес нетто, кг", gt=0)
    box_size: BoxSize = Field(..., description="Размер короба, см")
    produced_in: str | None = Field(None, description="Произведено в", max_length=64)
    proforma_number: str | None = Field(None, description="Номер проформы", max_length=128)
    items_per_box: int | None = Field(None, description="Количество в коробе", gt=0)
    # total_boxes: int = Field(..., description="Количество коробов", gt=0, le=500)
    name_en: str | None = Field(None, description="Название, en", max_length=128)
    color_en: str | None = Field(None, description="Цвет, en", max_length=64)
    produced_in_en: str | None = Field(None, description="Произведено в, en", max_length=64)
    material: str | None = Field(None, description="Материал", max_length=128)
    certification_type: CertificationType = Field(
        default=CertificationType.NONE, 
        description="Тип сертификата соответствия (ЕАС, СТР или отсутствует)"
    )

    # ALTER TABLE public.stickers_storage
    #     DROP COLUMN IF EXISTS name_en,
    #     DROP COLUMN IF EXISTS color_en,
    #     DROP COLUMN IF EXISTS produced_in_en;

    @field_validator(
                    "name",
                    "article",
                    "produced_in",
                    "proforma_number",
                    "name_en",
                    "color",
                    "color_en",
                    "produced_in_en",
                    "material",
                    mode="before",
                    ) #TODO: добавить поля с переводами для валидации и нормирования 
    @classmethod
    def normalize_str(cls, value):
        if value is None:
            return None

        if isinstance(value, str):
            value = value.strip()
            return value or None

        return value
    
    @field_validator("items_per_box", mode="before")
    @classmethod
    def normalize_int(cls, value):
        if value is None:
            return value

        if isinstance(value, str):
            value = value.strip()
            if value == "":
                return None

            value = value.replace(",", ".")
            if "." in value:
                return int(float(value))
        return value
    
    @field_validator("gross_weight", mode="before")
    @classmethod
    def normalize_float(cls, value):
        if value is None:
            return value

        if isinstance(value, str):
            value = value.strip().replace(",", ".")
            return value or None

        return value
    
    @field_validator("certification_type", mode="before")
    @classmethod
    def normalize_certification_type(cls, value):
        if value is None:
            return CertificationType.NONE

        if isinstance(value, str):
            value = value.strip()
            if not value:
                return CertificationType.NONE

            mapping = {
                "ЕАС": CertificationType.EAC,
                "EAC": CertificationType.EAC,
                "СТР": CertificationType.STR,
                "STR": CertificationType.STR,
                "NONE": CertificationType.NONE,
                "НЕТ": CertificationType.NONE,
                "НЕ ТРЕБУЕТСЯ": CertificationType.NONE,
                "НИЧЕГО": CertificationType.NONE,
                "#N/A": CertificationType.NONE,
            }

            return mapping.get(value.upper(), value)

        return value
    


class BoxDataFromGSheet(BaseModel):
    article: str
    name: str | None = None
    items_per_box: int | None = None
    gross_weight: float | None = None
    box_size: BoxSize | None = None
    certification_type: CertificationType | None = None
    color: str | None = None
    material: str | None = None

    @field_validator("certification_type", mode="before")
    @classmethod
    def normalize_certification_type(cls, value):
        if value is None:
            return CertificationType.NONE

        if isinstance(value, str):
            value = value.strip()
            if not value:
                return CertificationType.NONE
            mapping = {
                "ЕАС": CertificationType.EAC,
                "EAC": CertificationType.EAC,
                "СТР": CertificationType.STR,
                "STR": CertificationType.STR,
                "NONE": CertificationType.NONE,
                "НЕТ": CertificationType.NONE,
                "НЕ ТРЕБУЕТСЯ": CertificationType.NONE,
                "НИЧЕГО": CertificationType.NONE,
                "#N/A": CertificationType.NONE,
            }
            return mapping.get(value.upper(), value)
        return value
    
    @field_validator(
                "name",
                "article",
                "color",
                "material",
                mode="before",
                ) #TODO: добавить поля с переводами для валидации и нормирования 
    @classmethod
    def normalize_str(cls, value):
        if value is None:
            return None

        if isinstance(value, str):
            value = value.strip()
            return value or None

        return value
    
    @field_validator("gross_weight", mode="before")
    @classmethod
    def normalize_float(cls, value):
        if value is None:
            return value

        if isinstance(value, str):
            value = value.strip().replace(",", ".")
            return value or None

        return value
    
    @field_validator("items_per_box", mode="before")
    @classmethod
    def normalize_int(cls, value):
        if value is None:
            return value

        if isinstance(value, str):
            value = value.strip()
            if value == "":
                return None

            value = value.replace(",", ".")
            if "." in value:
                return int(float(value))
        return value

