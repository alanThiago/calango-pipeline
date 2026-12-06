from functools import lru_cache

from psycopg.conninfo import make_conninfo
from pydantic import BaseModel, Field, HttpUrl, SecretStr, ValidationError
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
