
from datetime import date
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    StrictInt,
    field_validator,
    model_validator,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "config"


def load_yaml(file_path: Path) -> dict[str, Any]:
    with file_path.open(encoding="utf-8") as file:
        data = yaml.safe_load(file)

    if not isinstance(data, dict):
        raise ValueError(f"Expected a YAML mapping in {file_path}")

    return data


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ProvinceConfig(Model):
    active_province_ids: list[StrictInt] = Field(min_length=1)

    @field_validator("active_province_ids")
    @classmethod
    def validate_ids(cls, ids):
        if min(ids) <= 0 or len(ids) != len(set(ids)):
            raise ValueError("Province IDs must be positive and unique")
        return ids


class ReferenceSource(Model):
    provider: Literal["turkiyeapi"]
    endpoint: HttpUrl
    enabled: bool


class EnvironmentalSource(Model):
    provider: Literal["open_meteo"]
    endpoint: HttpUrl
    enabled: bool
    model_parameter: Literal["models", "domains"]
    model: str
    timezone: Literal["UTC"]
    hourly_variables: list[str] = Field(min_length=1)

    @field_validator("hourly_variables")
    @classmethod
    def unique_variables(cls, values):
        if any(not v.strip() for v in values) or len(set(values)) != len(values):
            raise ValueError("Variables must be nonempty and unique")
        return values


class Sources(Model):
    reference: ReferenceSource
    weather: EnvironmentalSource
    air_quality: EnvironmentalSource

    @model_validator(mode="after")
    def check_models(self):
        if (
            (self.weather.model_parameter, self.weather.model)
            != ("models", "era5")
            or (self.air_quality.model_parameter, self.air_quality.model)
            != ("domains", "cams_europe")
        ):
            raise ValueError("Unapproved model selection")
        return self


class Interval(Model):
    start_date: date
    end_date: date

    @model_validator(mode="after")
    def ordered(self):
        if self.start_date > self.end_date:
            raise ValueError("Start date must not follow end date")
        return self


class Historical(Interval):
    source_overrides: dict[
        Literal["weather", "air_quality"], Interval
    ] = Field(default_factory=dict)


class Batching(Model):
    preferred_granularity: Literal["yearly", "monthly", "weekly"]
    fallback_granularities: list[Literal["monthly", "weekly"]]


class Execution(Model):
    mode: Literal["sequential"]


class Pacing(Model):
    min_interval_seconds: float = Field(ge=2)
    max_interval_seconds: float = Field(ge=2)

    @model_validator(mode="after")
    def ordered(self):
        if self.min_interval_seconds > self.max_interval_seconds:
            raise ValueError("Invalid pacing range")
        return self


class Quota(Model):
    per_minute: int = Field(gt=0, le=600)
    per_hour: int = Field(gt=0, le=5000)
    per_day: int = Field(gt=0, le=10000)
    per_month: int = Field(gt=0, le=300000)


class Http(Model):
    connect_timeout_seconds: float = Field(gt=0)
    read_timeout_seconds: float = Field(gt=0)


class Retry(Model):
    max_attempts: int = Field(ge=1, le=3)
    initial_delay_seconds: float = Field(gt=0)
    max_delay_seconds: float = Field(gt=0)
    exponential_backoff: bool
    jitter: bool

    @model_validator(mode="after")
    def ordered(self):
        if self.initial_delay_seconds > self.max_delay_seconds:
            raise ValueError("Invalid retry delays")
        return self


class Storage(Model):
    raw_dir: Path
    manifest_db: Path

    @field_validator("raw_dir", "manifest_db")
    @classmethod
    def relative_path(cls, value):
        if (
            value.is_absolute()
            or ".." in value.parts
            or not value.parts
            or value.parts[0] != "data"
        ):
            raise ValueError("Storage paths must remain under project data/")
        return value


class Logging(Model):
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class Ingestion(Model):
    historical: Historical
    batching: Batching
    execution: Execution
    pacing: Pacing
    quota: Quota
    http: Http
    retry: Retry
    storage: Storage
    logging: Logging


class Config(Model):
    provinces: ProvinceConfig
    sources: Sources
    ingestion: Ingestion


def load_config(directory: Path = CONFIG_DIR) -> Config:
    return Config.model_validate(
        {
            name: load_yaml(directory / f"{name}.yaml")
            for name in ("provinces", "sources", "ingestion")
        }
    )
