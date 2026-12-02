FROM postgres:16.15-bookworm

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        python3 \
        python3-pip \
        python3-dev \
        python3-psycopg2 \
        libpq-dev \
        curl \
        gcc \
    && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir --break-system-packages \
        "patroni[etcd3]==3.3.2" \
        psycopg2-binary

USER postgres

EXPOSE 5432 8008

ENTRYPOINT ["patroni"]
CMD ["/etc/patroni.yml"]