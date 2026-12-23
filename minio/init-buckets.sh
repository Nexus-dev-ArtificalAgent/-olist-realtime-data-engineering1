#!/usr/bin/env bash

# ============================================================
# OLIST REALTIME PROJECT
# Module  : MinIO Bucket Initialization
# File    : minio/init-buckets.sh
# Version : 1.0.0
# Phase   : 03C.2 - Infrastructure Initialization
#
# Design principles:
#   - Idempotent
#   - Fail-fast
#   - Non-destructive
#   - Private bucket
#   - Configuration integrity
#   - Read/write verification
# ============================================================

set -Eeuo pipefail

# ============================================================
# 1. PROJECT PATHS
# ============================================================

readonly SCRIPT_DIR="$(
    cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd
)"

readonly PROJECT_ROOT="$(
    cd -- "${SCRIPT_DIR}/.." && pwd
)"

readonly ENV_FILE="${PROJECT_ROOT}/.env"

readonly PYTHON_BIN="${PYTHON_BIN:-python}"

# ============================================================
# 2. LOGGING
# ============================================================

timestamp() {
    date -u +"%Y-%m-%dT%H:%M:%SZ"
}

log_info() {
    printf '[%s] [INFO] %s\n' "$(timestamp)" "$*"
}

log_success() {
    printf '[%s] [SUCCESS] %s\n' "$(timestamp)" "$*"
}

log_error() {
    printf '[%s] [ERROR] %s\n' "$(timestamp)" "$*" >&2
}

fail() {
    log_error "$*"
    exit 1
}

# ============================================================
# 3. ENVIRONMENT VALIDATION
# ============================================================

validate_environment() {

    log_info "Validating MinIO initialization environment..."

    [[ -f "${ENV_FILE}" ]] || \
        fail "Environment file not found: ${ENV_FILE}"

    command -v "${PYTHON_BIN}" >/dev/null 2>&1 || \
        fail "Python executable not found: ${PYTHON_BIN}"

    if ! "${PYTHON_BIN}" -c \
        "import minio; import dotenv; import urllib3" \
        >/dev/null 2>&1; then

        fail "Missing dependencies. Install minio and python-dotenv."

    fi

    log_success "Environment validation passed."
}

# ============================================================
# 4. MINIO INITIALIZATION
# ============================================================

initialize_minio() {

    "${PYTHON_BIN}" - "${ENV_FILE}" <<'PYTHON'

import io
import json
import os
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

import urllib3

from dotenv import load_dotenv
from minio import Minio
from minio.error import S3Error


# ============================================================
# 4.1. CONFIGURATION
# ============================================================

ENV_FILE = Path(sys.argv[1])

load_dotenv(
    dotenv_path=ENV_FILE,
    override=False,
    encoding="utf-8-sig",
)

MAX_RETRIES = 15
RETRY_INTERVAL = 2

ENDPOINT = os.getenv(
    "MINIO_ENDPOINT",
    "localhost:9000",
)

SECURE_VALUE = os.getenv(
    "MINIO_SECURE",
    "false",
).strip().lower()

ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
BUCKET_NAME = os.getenv("MINIO_BUCKET")


# ============================================================
# 4.2. LOGGING
# ============================================================

def timestamp():
    return datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def log(level, message):
    stream = (
        sys.stderr
        if level in {"ERROR", "WARNING"}
        else sys.stdout
    )

    print(
        f"[{timestamp()}] [{level}] {message}",
        file=stream,
        flush=True,
    )


# ============================================================
# 4.3. CONFIGURATION VALIDATION
# ============================================================

def validate_configuration():

    required = {
        "MINIO_ROOT_USER": ACCESS_KEY,
        "MINIO_ROOT_PASSWORD": SECRET_KEY,
        "MINIO_BUCKET": BUCKET_NAME,
    }

    missing = [
        name
        for name, value in required.items()
        if not value or not value.strip()
    ]

    if missing:
        raise ValueError(
            "Missing required environment variables: "
            + ", ".join(missing)
        )

    if SECURE_VALUE not in {"true", "false"}:
        raise ValueError(
            "MINIO_SECURE must be true or false."
        )

    if not ENDPOINT or "://" in ENDPOINT:
        raise ValueError(
            "MINIO_ENDPOINT must use host:port format."
        )

    log("SUCCESS", "MinIO configuration validated.")
    log("INFO", f"Endpoint: {ENDPOINT}")
    log("INFO", f"Bucket: {BUCKET_NAME}")


# ============================================================
# 4.4. CLIENT INITIALIZATION
# ============================================================

def create_client():

    http_client = urllib3.PoolManager(
        timeout=urllib3.Timeout(
            connect=3.0,
            read=5.0,
        ),
        retries=False,
    )

    return Minio(
        endpoint=ENDPOINT,
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        secure=SECURE_VALUE == "true",
        http_client=http_client,
    )


# ============================================================
# 4.5. MINIO READINESS
# ============================================================

def wait_for_minio(client):

    log("INFO", "Waiting for MinIO server...")

    for attempt in range(1, MAX_RETRIES + 1):

        try:

            client.list_buckets()

            log("SUCCESS", "MinIO server is ready.")
            return

        except S3Error as exc:

            if exc.code in {
                "AccessDenied",
                "InvalidAccessKeyId",
                "SignatureDoesNotMatch",
            }:
                raise RuntimeError(
                    f"MinIO authentication failed: {exc.code}"
                ) from exc

            log(
                "WARNING",
                f"Readiness attempt "
                f"{attempt}/{MAX_RETRIES}: {exc.code}",
            )

        except Exception as exc:

            log(
                "WARNING",
                f"Readiness attempt "
                f"{attempt}/{MAX_RETRIES}: "
                f"{type(exc).__name__}",
            )

        if attempt < MAX_RETRIES:
            time.sleep(RETRY_INTERVAL)

    raise RuntimeError(
        "MinIO did not become ready within retry limit."
    )


# ============================================================
# 4.6. IDEMPOTENT BUCKET CREATION
# ============================================================

def initialize_bucket(client):

    log("INFO", f"Checking bucket: {BUCKET_NAME}")

    if client.bucket_exists(BUCKET_NAME):

        log(
            "INFO",
            f"Bucket already exists: {BUCKET_NAME}",
        )

        log(
            "INFO",
            "Skipping creation to preserve existing data.",
        )

        return "EXISTING"

    log("INFO", f"Creating bucket: {BUCKET_NAME}")

    try:

        client.make_bucket(BUCKET_NAME)

        log(
            "SUCCESS",
            f"Bucket created: {BUCKET_NAME}",
        )

        return "CREATED"

    except S3Error as exc:

        if exc.code == "BucketAlreadyOwnedByYou":

            if client.bucket_exists(BUCKET_NAME):

                log(
                    "INFO",
                    "Bucket created by another process.",
                )

                return "EXISTING"

        raise


# ============================================================
# 4.7. BUCKET EXISTENCE VERIFICATION
# ============================================================

def verify_bucket(client):

    if not client.bucket_exists(BUCKET_NAME):

        raise RuntimeError(
            f"Bucket verification failed: {BUCKET_NAME}"
        )

    log(
        "SUCCESS",
        f"Bucket existence verified: {BUCKET_NAME}",
    )


# ============================================================
# 4.8. PRIVATE BUCKET POLICY VALIDATION
# ============================================================

def verify_bucket_policy(client):

    log("INFO", "Validating bucket access policy...")

    try:

        client.get_bucket_policy(BUCKET_NAME)

    except S3Error as exc:

        if exc.code == "NoSuchBucketPolicy":

            log(
                "SUCCESS",
                "No bucket policy configured. "
                "Default private access verified.",
            )

            return

        raise

    raise RuntimeError(
        "An explicit bucket policy exists. "
        "Manual policy review is required. "
        "No policy changes were made."
    )


# ============================================================
# 4.9. OBJECT READ/WRITE VERIFICATION
# ============================================================

def verify_object_operations(client):

    test_id = uuid.uuid4().hex

    object_name = (
        f"_healthcheck/{test_id}.json"
    )

    payload = json.dumps(
        {
            "test_id": test_id,
            "source": "minio-init-buckets",
            "timestamp": timestamp(),
        },
        sort_keys=True,
    ).encode("utf-8")

    uploaded = False
    version_id = None

    log("INFO", "Testing S3 object operations...")

    try:

        result = client.put_object(
            bucket_name=BUCKET_NAME,
            object_name=object_name,
            data=io.BytesIO(payload),
            length=len(payload),
            content_type="application/json",
        )

        uploaded = True
        version_id = result.version_id

        log("SUCCESS", "Object upload passed.")

        metadata = client.stat_object(
            BUCKET_NAME,
            object_name,
            version_id=version_id,
        )

        if metadata.size != len(payload):

            raise RuntimeError(
                "Object size verification failed."
            )

        log("SUCCESS", "Object metadata verified.")

        response = client.get_object(
            BUCKET_NAME,
            object_name,
            version_id=version_id,
        )

        try:

            downloaded = response.read()

        finally:

            response.close()
            response.release_conn()

        if downloaded != payload:

            raise RuntimeError(
                "Downloaded object differs from source."
            )

        log("SUCCESS", "Object download passed.")
        log("SUCCESS", "Object integrity verified.")

    finally:

        if uploaded:

            client.remove_object(
                BUCKET_NAME,
                object_name,
                version_id=version_id,
            )

            log(
                "SUCCESS",
                "Temporary test object removed.",
            )


# ============================================================
# 4.10. INITIALIZATION SUMMARY
# ============================================================

def print_summary(bucket_status):

    print()

    print("=" * 60)
    print("MINIO BUCKET INITIALIZATION SUMMARY")
    print("=" * 60)

    print(f"Endpoint         : {ENDPOINT}")
    print(f"Bucket           : {BUCKET_NAME}")
    print(f"Bucket status    : {bucket_status}")
    print("Access policy    : DEFAULT PRIVATE")
    print("Bucket existence : VERIFIED")
    print("Object upload    : PASS")
    print("Object metadata  : PASS")
    print("Object download  : PASS")
    print("Data integrity   : PASS")
    print("Test cleanup     : PASS")
    print("Final status     : SUCCESS")

    print("=" * 60)


# ============================================================
# 4.11. MAIN ENTRY POINT
# ============================================================

def main():

    validate_configuration()

    client = create_client()

    wait_for_minio(client)

    bucket_status = initialize_bucket(client)

    verify_bucket(client)

    verify_bucket_policy(client)

    verify_object_operations(client)

    print_summary(bucket_status)

    log(
        "SUCCESS",
        "MinIO bucket initialization completed successfully.",
    )


if __name__ == "__main__":

    try:

        main()

    except Exception as exc:

        log(
            "ERROR",
            f"Initialization failed: "
            f"{type(exc).__name__}: {exc}",
        )

        sys.exit(1)

PYTHON

}

# ============================================================
# 5. MAIN ENTRY POINT
# ============================================================

main() {

    log_info "Starting MinIO bucket initialization..."

    validate_environment

    initialize_minio

    log_success "MinIO initialization finished."
}

main "$@"