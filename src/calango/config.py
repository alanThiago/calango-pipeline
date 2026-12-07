from functools import lru_cache

from psycopg.conninfo import make_conninfo
from pydantic import (
    BaseModel,
    Field,
    HttpUrl,
    SecretStr,
    ValidationError,
    ValidationInfo,
    field_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict


class _EnvironmentSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore", hide_input_in_errors=True
    )


class ApiSettings(_EnvironmentSettings):
    model_config = SettingsConfigDict(env_prefix="CALANGO_API_")

    base_url: HttpUrl = HttpUrl("https://fakestoreapi.com")
    timeout_seconds: float = Field(default=10, gt=0, allow_inf_nan=False)
    max_retries: int = Field(default=4, ge=0)
    user_agent: str = Field(default="calango-pipeline", min_length=1)


class DatabaseSettings(_EnvironmentSettings):
    model_config = SettingsConfigDict(env_prefix="CALANGO_DB_")

    host: str = Field(default="localhost", min_length=1)
    port: int = Field(default=5433, ge=1, le=65535)
    name: str = Field(default="marketplace", min_length=1)
    user: str = Field(default="postgres", min_length=1)
    password: SecretStr = SecretStr("calango-local")

    @property
    def conninfo(self) -> str:
        return make_conninfo(
            host=self.host,
            port=self.port,
            dbname=self.name,
            user=self.user,
            password=self.password.get_secret_value(),
        )


class Settings(BaseModel):
    api: ApiSettings
    database: DatabaseSettings


class AutoscalerSettings(_EnvironmentSettings):
    model_config = SettingsConfigDict(env_prefix="CALANGO_AUTOSCALER_")

    min_workers: int = Field(default=1, ge=1, le=5)
    max_workers: int = Field(default=5, ge=1, le=5)
    poll_interval_seconds: float = Field(default=10, gt=0, allow_inf_nan=False)
    scale_down_cooldown_seconds: float = Field(default=60, ge=0, allow_inf_nan=False)
    drain_timeout_seconds: float = Field(default=120, gt=0, allow_inf_nan=False)
    stop_timeout_seconds: int = Field(default=300, gt=0)
    worker_concurrency: int = Field(default=2, ge=1, validation_alias="WORKER_CONCURRENCY")

    @field_validator("max_workers")
    @classmethod
    def check_limits(cls, maximum: int, info: ValidationInfo) -> int:
        if maximum < info.data.get("min_workers", 1):
            raise ValueError("max_workers must be greater than or equal to min_workers")
        return maximum


class AirflowMetadataSettings(DatabaseSettings):
    model_config = SettingsConfigDict(env_prefix="AIRFLOW_DB_")

    host: str = "postgres-meta"
    port: int = 5432
    name: str = "airflow"
    user: str = "airflow"
    password: SecretStr = SecretStr("airflow")


class AirflowLocalSettings(_EnvironmentSettings):
    model_config = SettingsConfigDict(env_prefix="AIRFLOW_")

    api_port: int = Field(default=8080, ge=1, le=65535)
    admin_user: str = "airflow"
    admin_password: SecretStr = SecretStr("airflow")


def _load[T: _EnvironmentSettings](settings_type: type[T]) -> T:
    try:
        return settings_type()
    except ValidationError as exc:
        prefix = settings_type.model_config["env_prefix"]
        variables = ", ".join(f"{prefix}{error['loc'][0]}".upper() for error in exc.errors())
        exc.add_note(f"Verifique as variáveis de configuração: {variables}")
        raise


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load settings once per process. Tests can call get_settings.cache_clear()."""
    return Settings(api=_load(ApiSettings), database=_load(DatabaseSettings))
