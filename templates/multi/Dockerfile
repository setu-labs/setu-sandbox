FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 python3-pip python3-venv \
    nodejs npm \
    golang-go \
    gcc g++ \
    bash \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -r sandbox && useradd -r -g sandbox -d /home/sandbox -m sandbox

RUN mkdir -p /run/setu && chown sandbox:sandbox /run/setu
RUN mkdir -p /workspace && chown sandbox:sandbox /workspace

COPY --chown=sandbox:sandbox setu-agent /usr/local/bin/setu-agent
RUN chmod +x /usr/local/bin/setu-agent

USER sandbox
WORKDIR /workspace

ENTRYPOINT ["/usr/local/bin/setu-agent", "--socket", "/run/setu/agent.sock"]
