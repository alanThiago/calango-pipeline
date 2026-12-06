import ast
import logging
from pathlib import Path

import pytest
from dotenv import dotenv_values
from psycopg.conninfo import conninfo_to_dict
from pydantic import ValidationError

from calango.config import ApiSettings, DatabaseSettings, get_settings

ROOT = Path(__file__).resolve().parents[2]
ENV_EXAMPLE = ROOT / ".env.example"
SETTINGS_TYPES = (ApiSettings, DatabaseSettings)
ENV_NAMES = {
    f"{settings.model_config['env_prefix']}{field.upper()}"
    for settings in SETTINGS_TYPES
    for field in settings.model_fields
}


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_defaults_and_example():
    defaults = get_settings()
    assert defaults.database.host == "localhost"
    assert defaults.database.port == 5433
    assert str(defaults.api.base_url) == "https://fakestoreapi.com/"
    assert defaults.api.max_retries == 4
    assert ApiSettings(_env_file=ENV_EXAMPLE) == defaults.api
    assert DatabaseSettings(_env_file=ENV_EXAMPLE) == defaults.database
    assert not ENV_NAMES.difference(dotenv_values(ENV_EXAMPLE))


def test_environment_overrides_dotenv(monkeypatch):
    Path(".env").write_text("CALANGO_DB_PORT=5544\nUNRELATED_PORT=1000\n", encoding="utf-8")
    assert get_settings().database.port == 5544
    monkeypatch.setenv("CALANGO_DB_PORT", "5432")
    assert get_settings().database.port == 5544
    get_settings.cache_clear()
    assert get_settings().database.port == 5432


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("CALANGO_DB_PORT", "65536"),
        ("CALANGO_API_TIMEOUT_SECONDS", "-1"),
        ("CALANGO_API_BASE_URL", "invalid"),
        ("CALANGO_API_MAX_RETRIES", "-1"),
    ],
)
def test_invalid_settings_identify_variable(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError, match=name):
        get_settings()


def test_conninfo_escapes_password_without_exposing_it_in_repr(monkeypatch, caplog):
    password = "test secret with ' and \\"
    monkeypatch.setenv("CALANGO_DB_PASSWORD", password)
    settings = get_settings()
    assert password not in repr(settings)
    assert password not in str(settings)
    logging.getLogger(__name__).warning("Settings: %r", settings)
    assert password not in caplog.text
    assert conninfo_to_dict(settings.database.conninfo) == {
        "host": "localhost",
        "port": "5433",
        "dbname": "marketplace",
        "user": "postgres",
        "password": password,
    }


def test_environment_access_is_centralized():
    for directory in ("src", "dags"):
        for path in (ROOT / directory).rglob("*.py"):
            if path == ROOT / "src/calango/config.py":
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"))
            os_names = {"os"}
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    os_names.update(
                        item.asname or item.name for item in node.names if item.name == "os"
                    )
                if isinstance(node, ast.ImportFrom) and node.module == "os":
                    assert not {item.name for item in node.names} & {"environ", "getenv"}, path
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
                    assert not (node.value.id in os_names and node.attr in {"environ", "getenv"}), (
                        path
                    )
