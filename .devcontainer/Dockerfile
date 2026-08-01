FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake gdb git htop \
    net-tools iproute2 netcat-openbsd procps ca-certificates \
    && rm -rf /var/lib/apt/lists/*
