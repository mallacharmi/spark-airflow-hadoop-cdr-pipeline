FROM bitnami/spark:3.5

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-pip \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir \
    pyspark==3.5.0 \
    pandas \
    numpy \
    faker

WORKDIR /app

COPY jobs/ /app/jobs/
COPY data/ /app/data/

USER 1001
