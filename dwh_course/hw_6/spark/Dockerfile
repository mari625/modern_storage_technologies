FROM bitnamilegacy/spark:3.5

USER root

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir \
    pandas==2.1.4 \
    pyyaml==6.0.1 \
    scikit-learn \
    pytest

RUN if ! id -u spark > /dev/null 2>&1; then \
        useradd -u 1001 -g root -m -s /bin/bash spark; \
    fi

RUN mkdir -p /opt/data && chown -R spark:root /opt/data && chmod -R 777 /opt/data

USER spark

WORKDIR /app