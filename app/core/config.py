from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

DEV_JWT_SECRET = "dev-only-change-me-in-production-min-32-chars"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Tomato Live"
    app_env: str = "development"
    database_url: str = "postgresql+asyncpg://tomato:tomato_dev_password@localhost:5433/tomato"
    redis_url: str = "redis://localhost:6379/0"
    jwt_secret: str = DEV_JWT_SECRET
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440
    enable_eval_hooks: bool = False
    payment_webhook_secret: str = ""
    payment_webhook_tolerance_seconds: int = 300
    rider_offline_seconds: int = 60
    dispatch_search_radius_km: float = 5.0
    offer_timeout_seconds: int = 30
    dispatch_poll_interval_seconds: float = 0.25
    dispatch_retry_delay_seconds: float = 2.0
    dispatch_concurrency: int = 4
    # Stop auto-dispatching an order nobody took after this long; ops can requeue it.
    dispatch_max_age_minutes: int = 10
    # Batching: same restaurant, not picked up yet, dropoffs at most this far apart.
    batch_max_dropoff_gap_km: float = 2.0
    # Surge: this many orders waiting at one restaurant widens its search radius.
    surge_waiting_orders: int = 3
    surge_radius_multiplier: float = 2.0
    enable_dispatch_worker: bool = True
    # ETA: speed on a clear road, road length vs straight line, minutes lost at each stop
    # before yours. Rush hours come from TRAFFIC_BY_HOUR in app/services/tracking.py.
    avg_rider_speed_kmh: float = Field(default=25.0, gt=0)
    road_distance_factor: float = 1.25
    stop_handover_seconds: int = 120
    traffic_enabled: bool = True
    city_utc_offset_hours: float = 5.5
    sse_heartbeat_seconds: float = 15.0
    # Any provider with an OpenAI-style chat API works; the default is OpenRouter. Extra
    # comma-separated models are tried in order when one is busy (an OpenRouter feature).
    llm_api_key: str = Field(
        default="", validation_alias=AliasChoices("LLM_API_KEY", "OPENROUTER_API_KEY")
    )
    llm_base_url: str = "https://openrouter.ai/api/v1"
    llm_model: str = (
        "nvidia/nemotron-3.5-super-vl:free,google/gemma-4-31b-it:free,"
        "google/gemma-4-26b-a4b-it:free"
    )
    support_accept_delay_minutes: int = 5
    support_prep_delay_minutes: int = 15
    support_total_delay_minutes: int = 45
    rate_limit_enabled: bool = True
    rate_limit_auth_per_minute: int = 30
    rate_limit_orders_per_minute: int = 600
    rate_limit_location_per_minute: int = 600
    rate_limit_support_per_minute: int = 60

    def validate_for_env(self) -> None:
        if self.app_env.lower() == "production":
            if not self.jwt_secret or self.jwt_secret == DEV_JWT_SECRET:
                raise RuntimeError("JWT_SECRET must be set to a strong unique value in production")
            if len(self.jwt_secret) < 32:
                raise RuntimeError("JWT_SECRET must be at least 32 characters in production")


settings = Settings()
