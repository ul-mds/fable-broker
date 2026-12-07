from functools import cached_property

from pydantic import AnyUrl, AnyHttpUrl, AmqpDsn, RedisDsn, field_validator, BaseModel, ConfigDict, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


# https://neo4j.com/docs/upgrade-migration-guide/current/migration/drivers/new-uri-schemes/
class Neo4jDsn(AnyUrl):
    allowed_schemes = {"neo4j", "neo4j+s", "neo4j+ssc", "bolt", "bolt+s", "bolt+ssc"}


class FrozenBaseModel(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )


class RedisConfig(FrozenBaseModel):
    url: str = "redis://localhost:6379/0"
    key_prefix: str = "fable-broker"
    max_connections_per_worker: int = Field(default=50, ge=1)
    cleanup_interval: int = Field(default=10, ge=2)  # Treated as seconds.

    @field_validator("url")
    @classmethod
    def validate_url(cls, v):
        RedisDsn(v)
        return v

    @cached_property
    def lock_timeout(self):
        """The timeout of the Redis lock is set just below the cleanup interval."""
        return int(0.95 * self.cleanup_interval)

    def session_key(self, session_hash: str) -> str:
        return f"{self.key_prefix}:{session_hash}"


class Settings(BaseSettings):
    pprl_service_base_url: str = "http://localhost:8080"
    neo4j_url: str = "bolt://localhost:7687"
    amqp_url: str = "amqp://guest:guest@localhost:5672//"
    redis: RedisConfig = Field(default_factory=RedisConfig)

    # Treated as seconds.
    max_session_timeout: int = 3_600
    refresh_session_interval: int = 3_600

    expose_docs: bool = True

    model_config = SettingsConfigDict(
        env_file=".env",
        env_nested_delimiter="__",
        frozen=True,
        extra="ignore",
    )

    @field_validator("pprl_service_base_url")
    @classmethod
    def validate_pprl_service_base_url(cls, v):
        AnyHttpUrl(v)
        return v

    @field_validator("neo4j_url")
    @classmethod
    def validate_neo4j_url(cls, v):
        Neo4jDsn(v)
        return v

    @field_validator("amqp_url")
    @classmethod
    def validate_amqp_url(cls, v):
        AmqpDsn(v)
        return v
