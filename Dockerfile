# iFarm datashare consumer: reads iFarm farm events from Kafka and sends each completed
# activity, signed, to Crop Sown's Partner API.
# Build from the repo root:
#   docker build -t ifarm-datashare:<tag> .
ARG PYTHON_IMAGE=python:3.11-slim
FROM ${PYTHON_IMAGE}

# Same openg2p-data commit as cropsown-regsitry's docker/db-seed, so kebele codes match the registry's locations.
ARG OPENG2P_DATA_REF=7c216d41fb4dae2e38d6a64c3d52fee8a9d9ddd5
# The pack before the Gen1 geography (openg2p-data #97), whose woreda, zone and region codes iFarm may
# still send: the kebele table translates those places to Gen1 (ifarm_datashare/locations.py).
ARG OPENG2P_LEGACY_DATA_REF=6fd66b59b792980e32121587c33252b9d43275d0

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    IFARM_DATASHARE_CONFIG=/etc/ifarm-datashare/config.yaml

# Only the package: never config.yaml, .env, cert/ or data/ (secrets and runtime state are mounted).
COPY pyproject.toml /app/pyproject.toml
COPY src/ /app/src/
RUN pip install "/app[kafka]" \
    && rm -rf /app \
    && { for pause in 10 30 stop; do \
        python -m ifarm_datashare.locations --ref "${OPENG2P_DATA_REF}" --legacy-ref "${OPENG2P_LEGACY_DATA_REF}" /usr/share/ifarm-datashare/kebele_codes.csv && break; status=$?; \
        [ "$pause" = stop ] && exit "$status"; \
        echo "place lists: attempt failed, next try in $pause seconds"; sleep "$pause"; \
    done; } \
    && python -c "import confluent_kafka, ifarm_datashare; print('confluent-kafka', confluent_kafka.version()[0])" \
    && useradd --uid 1000 --create-home --shell /usr/sbin/nologin ifarm \
    && mkdir -p /data /etc/ifarm-datashare \
    && chown ifarm:ifarm /data

# Stored events, held events, failed messages, sent-activity records and the audit log: mount a persistent volume here.
VOLUME ["/data"]
WORKDIR /data
USER 1000

# SIGTERM (the default stop signal) only asks the consumer to stop: it finishes the message in
# hand, commits it, then closes its Kafka session. Allow it a few minutes: terminationGracePeriodSeconds
# in Kubernetes, `docker stop -t 300` locally.
ENTRYPOINT ["ifarm-datashare"]
CMD ["consume"]
