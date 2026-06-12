from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_env: str = "development"
    database_path: str = "pipelineguard.db"

    clickhouse_host: str = ""
    clickhouse_port: int = 8443
    clickhouse_user: str = "default"
    clickhouse_password: str = ""
    clickhouse_database: str = "default"
    clickhouse_secure: bool = True

    openai_api_key: str = ""
    openai_model: str = "gpt-4.1-mini"
    openai_base_url: str = "https://api.openai.com/v1"

    anthropic_api_key: str = ""
    anthropic_model: str = "claude-sonnet-4-6"
    anthropic_base_url: str = "https://api.anthropic.com/v1"

    langfuse_public_key: str = ""
    langfuse_secret_key: str = ""
    langfuse_base_url: str = "https://cloud.langfuse.com"

    composio_api_key: str = ""
    composio_user_id: str = "pipelineguard-demo"
    github_owner: str = ""
    github_repo: str = ""

    airbyte_api_token: str = ""
    airbyte_connection_id: str = ""
    airbyte_api_url: str = "https://api.airbyte.com/v1"

    @property
    def clickhouse_enabled(self) -> bool:
        return bool(self.clickhouse_host)

    @property
    def ai_enabled(self) -> bool:
        return bool(self.anthropic_api_key or self.openai_api_key)

    @property
    def ai_provider(self) -> str:
        if self.anthropic_api_key:
            return "Anthropic"
        if self.openai_api_key:
            return "OpenAI"
        return "Deterministic"

    @property
    def ai_model(self) -> str:
        if self.anthropic_api_key:
            return self.anthropic_model
        return self.openai_model

    @property
    def langfuse_enabled(self) -> bool:
        return bool(self.langfuse_public_key and self.langfuse_secret_key)

    @property
    def composio_enabled(self) -> bool:
        return bool(
            self.composio_api_key and self.github_owner and self.github_repo
        )

    @property
    def airbyte_enabled(self) -> bool:
        return bool(self.airbyte_api_token and self.airbyte_connection_id)


@lru_cache
def get_settings() -> Settings:
    return Settings()
