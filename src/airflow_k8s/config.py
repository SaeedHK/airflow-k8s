"""Configuration for AOI thermal processing."""

from pydantic_settings import BaseSettings


class Config(BaseSettings):
    """Configuration loaded from environment variables."""

    s3_host: str = ""
    s3_access_key: str = ""
    s3_secret_key: str = ""
    s3_bucket: str = ""

    @property
    def is_aws_s3(self) -> bool:
        return bool(self.s3_host) and "amazonaws.com" in self.s3_host


config = Config()
