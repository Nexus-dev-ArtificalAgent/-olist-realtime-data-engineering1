#!/usr/bin/env bash

# ============================================================
# OLIST REALTIME PROJECT
# Module  : Kafka Topic Initialization
# File    : kafka/init-topics.sh
# Version : 1.0.0
# Phase   : 03C.1 - Infrastructure Initialization
#
# Purpose:
#   Initialize and validate Kafka business topics.
#
# Design principles:
#   - Idempotent
#   - Fail-fast
#   - Non-destructive
#   - Configuration integrity
#   - Bounded readiness retries
# ============================================================

set -Eeuo pipefail

# ============================================================
# 1. CONFIGURATION
# ============================================================

readonly KAFKA_BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVER:-kafka:29092}"
readonly KAFKA_BIN_DIR="${KAFKA_BIN_DIR:-/opt/kafka/bin}"

readonly KAFKA_TOPICS_CMD="${KAFKA_BIN_DIR}/kafka-topics.sh"
readonly KAFKA_CONFIGS_CMD="${KAFKA_BIN_DIR}/kafka-configs.sh"

readonly TOPIC_PARTITIONS=3
readonly TOPIC_REPLICATION_FACTOR=1

# Seven days, expressed in milliseconds.
readonly TOPIC_RETENTION_MS=604800000
readonly TOPIC_CLEANUP_POLICY="delete"

readonly MAX_RETRIES=30
readonly RETRY_INTERVAL=2

readonly -a TOPICS=(
    "order-events"
    "payment-events"
    "delivery-events"
)

# ============================================================
# 2. LOGGING FUNCTIONS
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

log_warning() {
    printf '[%s] [WARNING] %s\n' "$(timestamp)" "$*" >&2
}

log_error() {
    printf '[%s] [ERROR] %s\n' "$(timestamp)" "$*" >&2
}

fail() {
    log_error "$*"
    exit 1
}

trap 'log_error "Unexpected failure at line ${LINENO}."' ERR

# ============================================================
# 3. ENVIRONMENT VALIDATION
# ============================================================

validate_environment() {

    log_info "Validating Kafka initialization environment..."

    [[ -x "${KAFKA_TOPICS_CMD}" ]] || \
        fail "Kafka topics CLI not found: ${KAFKA_TOPICS_CMD}"

    [[ -x "${KAFKA_CONFIGS_CMD}" ]] || \
        fail "Kafka configs CLI not found: ${KAFKA_CONFIGS_CMD}"

    command -v timeout >/dev/null 2>&1 || \
        fail "Required command not found: timeout"

    log_success "Environment validation passed."
}

# ============================================================
# 4. KAFKA READINESS CHECK
# ============================================================

wait_for_kafka() {

    local attempt

    log_info "Waiting for Kafka broker..."
    log_info "Bootstrap server: ${KAFKA_BOOTSTRAP_SERVER}"

    for ((attempt = 1; attempt <= MAX_RETRIES; attempt++)); do

        if timeout 10s "${KAFKA_TOPICS_CMD}" \
            --bootstrap-server "${KAFKA_BOOTSTRAP_SERVER}" \
            --list >/dev/null 2>&1; then

            log_success "Kafka broker is ready."
            return 0
        fi

        log_warning \
            "Kafka not ready. Attempt ${attempt}/${MAX_RETRIES}."

        if (( attempt < MAX_RETRIES )); then
            sleep "${RETRY_INTERVAL}"
        fi

    done

    fail "Kafka broker did not become ready."
}

# ============================================================
# 5. TOPIC EXISTENCE CHECK
# ============================================================

topic_exists() {

    local topic_name="$1"
    local topic_list

    if ! topic_list=$(
        "${KAFKA_TOPICS_CMD}" \
            --bootstrap-server "${KAFKA_BOOTSTRAP_SERVER}" \
            --list
    ); then

        log_error "Unable to retrieve Kafka topic list."
        return 2

    fi

    if grep -Fxq -- "${topic_name}" <<< "${topic_list}"; then
        return 0
    fi

    return 1
}

# ============================================================
# 6. TOPIC CREATION
# ============================================================

create_topic() {

    local topic_name="$1"
    local exists_status

    log_info "Checking topic: ${topic_name}"

    if topic_exists "${topic_name}"; then

        log_info "Topic already exists: ${topic_name}"
        log_info "Skipping creation to preserve existing data."

        return 0

    else

        exists_status=$?

        if [[ "${exists_status}" -ne 1 ]]; then
            fail "Unable to determine topic state: ${topic_name}"
        fi

    fi

    log_info "Creating topic: ${topic_name}"

    if ! "${KAFKA_TOPICS_CMD}" \
        --bootstrap-server "${KAFKA_BOOTSTRAP_SERVER}" \
        --create \
        --if-not-exists \
        --topic "${topic_name}" \
        --partitions "${TOPIC_PARTITIONS}" \
        --replication-factor "${TOPIC_REPLICATION_FACTOR}" \
        --config "retention.ms=${TOPIC_RETENTION_MS}" \
        --config "cleanup.policy=${TOPIC_CLEANUP_POLICY}"; then

        fail "Failed to create topic: ${topic_name}"

    fi

    log_success "Topic creation completed: ${topic_name}"
}

# ============================================================
# 7. TOPIC METADATA VALIDATION
# ============================================================

validate_topic_metadata() {

    local topic_name="$1"
    local description
    local actual_partitions
    local actual_replication

    log_info "Validating topic metadata: ${topic_name}"

    if ! description=$(
        "${KAFKA_TOPICS_CMD}" \
            --bootstrap-server "${KAFKA_BOOTSTRAP_SERVER}" \
            --describe \
            --topic "${topic_name}"
    ); then

        fail "Unable to describe topic: ${topic_name}"

    fi

    actual_partitions=$(
        awk '{
            for (i = 1; i <= NF; i++) {
                if ($i == "PartitionCount:") {
                    print $(i + 1)
                    exit
                }
            }
        }' <<< "${description}"
    )

    actual_replication=$(
        awk '{
            for (i = 1; i <= NF; i++) {
                if ($i == "ReplicationFactor:") {
                    print $(i + 1)
                    exit
                }
            }
        }' <<< "${description}"
    )

    [[ -n "${actual_partitions}" ]] || \
        fail "Unable to determine partition count: ${topic_name}"

    [[ -n "${actual_replication}" ]] || \
        fail "Unable to determine replication factor: ${topic_name}"

    [[ "${actual_partitions}" == "${TOPIC_PARTITIONS}" ]] || \
        fail "Partition mismatch for ${topic_name}: expected=${TOPIC_PARTITIONS}, actual=${actual_partitions}"

    [[ "${actual_replication}" == "${TOPIC_REPLICATION_FACTOR}" ]] || \
        fail "Replication mismatch for ${topic_name}: expected=${TOPIC_REPLICATION_FACTOR}, actual=${actual_replication}"

    log_success "Topic metadata validated: ${topic_name}"
}

# ============================================================
# 8. TOPIC CONFIGURATION VALIDATION
# ============================================================

validate_topic_config() {

    local topic_name="$1"
    local configuration
    local actual_retention
    local actual_cleanup

    log_info "Validating topic configuration: ${topic_name}"

    if ! configuration=$(
        "${KAFKA_CONFIGS_CMD}" \
            --bootstrap-server "${KAFKA_BOOTSTRAP_SERVER}" \
            --entity-type topics \
            --entity-name "${topic_name}" \
            --describe \
            --all
    ); then

        fail "Unable to retrieve topic configuration: ${topic_name}"

    fi

    actual_retention=$(
        awk '$1 ~ /^retention\.ms=/ {
            sub(/^retention\.ms=/, "", $1)
            print $1
            exit
        }' <<< "${configuration}"
    )

    actual_cleanup=$(
        awk '$1 ~ /^cleanup\.policy=/ {
            sub(/^cleanup\.policy=/, "", $1)
            print $1
            exit
        }' <<< "${configuration}"
    )

    [[ "${actual_retention}" == "${TOPIC_RETENTION_MS}" ]] || \
        fail "Retention mismatch for ${topic_name}: expected=${TOPIC_RETENTION_MS}, actual=${actual_retention:-unknown}"

    [[ "${actual_cleanup}" == "${TOPIC_CLEANUP_POLICY}" ]] || \
        fail "Cleanup policy mismatch for ${topic_name}: expected=${TOPIC_CLEANUP_POLICY}, actual=${actual_cleanup:-unknown}"

    log_success "Topic configuration validated: ${topic_name}"
}

# ============================================================
# 9. TOPIC INITIALIZATION
# ============================================================

initialize_topic() {

    local topic_name="$1"

    printf '\n'

    log_info "Initializing topic: ${topic_name}"

    create_topic "${topic_name}"

    validate_topic_metadata "${topic_name}"

    validate_topic_config "${topic_name}"

    log_success "Topic ready: ${topic_name}"
}

# ============================================================
# 10. INITIALIZATION SUMMARY
# ============================================================

print_summary() {

    printf '\n'
    printf '%s\n' \
        "============================================================"
    printf '%s\n' \
        "KAFKA TOPIC INITIALIZATION SUMMARY"
    printf '%s\n' \
        "============================================================"

    printf '%-22s %-12s %-12s %-10s\n' \
        "TOPIC" "PARTITIONS" "REPLICATION" "STATUS"

    local topic_name

    for topic_name in "${TOPICS[@]}"; do

        printf '%-22s %-12s %-12s %-10s\n' \
            "${topic_name}" \
            "${TOPIC_PARTITIONS}" \
            "${TOPIC_REPLICATION_FACTOR}" \
            "READY"

    done

    printf '%s\n' \
        "------------------------------------------------------------"

    printf 'Total topics     : %s\n' "${#TOPICS[@]}"
    printf 'Total partitions : %s\n' \
        "$(( ${#TOPICS[@]} * TOPIC_PARTITIONS ))"

    printf 'Retention        : %s ms\n' "${TOPIC_RETENTION_MS}"
    printf 'Cleanup policy   : %s\n' "${TOPIC_CLEANUP_POLICY}"
    printf 'Bootstrap server : %s\n' "${KAFKA_BOOTSTRAP_SERVER}"
    printf 'Final status     : SUCCESS\n'

    printf '%s\n' \
        "============================================================"
}

# ============================================================
# 11. MAIN ENTRY POINT
# ============================================================

main() {

    log_info "Starting Kafka topic initialization..."

    validate_environment

    wait_for_kafka

    local topic_name

    for topic_name in "${TOPICS[@]}"; do

        initialize_topic "${topic_name}"

    done

    print_summary

    log_success "Kafka topic initialization completed successfully."
}

main "$@"