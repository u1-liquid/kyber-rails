FROM postgres:18-trixie
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl build-essential postgresql-server-dev-18 \
    && rm -rf /var/lib/apt/lists/*
# Kyber v0.1.1, matching the parent gem's integration suite.
RUN curl -fsSL https://codeload.github.com/reylosql/kyber/tar.gz/9d96e6d2ef909a47b82af513620fa5b323dd2905 -o /tmp/kyber.tar.gz \
    && mkdir /tmp/kyber && tar -xzf /tmp/kyber.tar.gz --strip-components=1 -C /tmp/kyber \
    && make -C /tmp/kyber/extension PG_CONFIG=/usr/lib/postgresql/18/bin/pg_config with_llvm=no install \
    && rm -rf /tmp/kyber /tmp/kyber.tar.gz
COPY setup.sql /docker-entrypoint-initdb.d/01-chat.sql
