"""Shared Kafka security (TLS/SASL) and S3/R2 client factory helpers."""

from __future__ import annotations

import os
from typing import Any

import boto3
from botocore.config import Config as BotoConfig


def build_kafka_security_config() -> dict[str, Any]:
    """Build optional Kafka SSL/SASL configuration from environment variables.

    Defaults to local PLAINTEXT when KAFKA_SECURITY_PROTOCOL is unset or PLAINTEXT.
    Supports Aiven Free Kafka (SSL or SASL_SSL) and AWS MSK (SASL_SSL).
    """
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").strip().upper()
    if not protocol or protocol == "PLAINTEXT":
        return {}

    conf: dict[str, Any] = {"security.protocol": protocol}

    ca_loc = os.getenv("KAFKA_SSL_CA_LOCATION", "").strip()
    cert_loc = os.getenv("KAFKA_SSL_CERT_LOCATION", "").strip()
    key_loc = os.getenv("KAFKA_SSL_KEY_LOCATION", "").strip()
    if ca_loc:
        conf["ssl.ca.location"] = ca_loc
    if cert_loc:
        conf["ssl.certificate.location"] = cert_loc
    if key_loc:
        conf["ssl.key.location"] = key_loc

    if "SASL" in protocol:
        mechanism = os.getenv("KAFKA_SASL_MECHANISM", "PLAIN").strip()
        username = os.getenv("KAFKA_SASL_USERNAME", "").strip()
        password = os.getenv("KAFKA_SASL_PASSWORD", "").strip()
        if mechanism:
            conf["sasl.mechanism"] = mechanism
        if username:
            conf["sasl.username"] = username
        if password:
            conf["sasl.password"] = password

    return conf


def create_s3_client(
    region_name: str | None = None,
    endpoint_url: str | None = None,
    access_key: str | None = None,
    secret_key: str | None = None,
) -> Any:
    """Create a reusable boto3 S3 client supporting AWS S3 and Cloudflare R2."""
    resolved_region = region_name or os.getenv("AWS_REGION", "us-east-1")
    resolved_endpoint = (endpoint_url if endpoint_url is not None else os.getenv("S3_ENDPOINT_URL", "")).strip() or None
    resolved_key = (access_key if access_key is not None else os.getenv("AWS_ACCESS_KEY_ID", "")).strip() or None
    resolved_secret = (secret_key if secret_key is not None else os.getenv("AWS_SECRET_ACCESS_KEY", "")).strip() or None

    boto_config = BotoConfig(
        retries={"total_max_attempts": 3, "mode": "adaptive"},
        connect_timeout=5,
        read_timeout=15,
        max_pool_connections=20,
    )
    kwargs: dict[str, Any] = {
        "region_name": resolved_region,
        "config": boto_config,
    }
    if resolved_endpoint:
        kwargs["endpoint_url"] = resolved_endpoint
    if resolved_key and resolved_secret:
        kwargs["aws_access_key_id"] = resolved_key
        kwargs["aws_secret_access_key"] = resolved_secret

    return boto3.client("s3", **kwargs)
