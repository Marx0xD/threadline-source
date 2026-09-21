from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_FILE = Path(__file__).with_name(".env")


class Config(BaseSettings):
    project_key: str | None = None
    backend_url: str = "http://localhost:8000/api/v1"
    watch_quiet_period_seconds: float = 0.3
    max_upload_batch_size: int = 10
    upload_retry_seconds: float = 5.0
    exact_source_websocket_url: str | None = None
    max_exact_source_read_lines: int = Field(default=200, ge=1)

    model_config = SettingsConfigDict(
        env_file=ENV_FILE,
        env_file_encoding="utf-8",
        env_prefix="THREADLINE_",
        extra="ignore",
    )


@lru_cache
def get_config() -> Config:
    return Config()
