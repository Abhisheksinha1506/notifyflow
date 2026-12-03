from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration, populated from environment variables / .env."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap: str = "localhost:9092"
    redis_url: str = "redis://localhost:6379/0"
    mongo_uri: str = "mongodb://localhost:27017"
    mongo_db: str = "notifications"
    postgres_dsn: str = "postgresql://notif:notif@localhost:5432/notif"

    service_name: str = "local"
    service_token: str = "dev-token"
    webhook_secret: str = "dev-secret"

    # mock = simulated providers; http = real vendor HTTP APIs.
    provider_mode: str = "mock"
    provider_timeout_s: float = 10.0
    provider_rate_per_min: int = 600
    failover_enabled: bool = True
    mock_fail_rate: float = 0.0

    resend_api_key: str = ""
    resend_base_url: str = "https://api.resend.com"
    twilio_account_sid: str = ""
    twilio_auth_token: str = ""
    twilio_base_url: str = "https://api.twilio.com"
    fcm_server_key: str = ""
    fcm_base_url: str = "https://fcm.googleapis.com"

    idempotency_ttl_s: int = 86400
    prefs_cache_ttl_s: int = 3600
    template_cache_ttl_s: int = 21600
    ws_conn_ttl_s: int = 300
    max_retries: int = 3

    ingestion_url: str = "http://localhost:8000"
    gateway_id: str = "gw-local"


@lru_cache
def get_settings() -> Settings:
    return Settings()
