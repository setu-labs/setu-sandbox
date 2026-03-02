FROM python:3.12-slim

RUN groupadd -r sandbox && useradd -r -g sandbox -d /home/sandbox -m sandbox

RUN pip install --no-cache-dir numpy pandas matplotlib scipy sympy requests

RUN mkdir -p /run/setu && chown sandbox:sandbox /run/setu
RUN mkdir -p /workspace && chown sandbox:sandbox /workspace

COPY --chown=sandbox:sandbox setu-agent /usr/local/bin/setu-agent
RUN chmod +x /usr/local/bin/setu-agent

USER sandbox
WORKDIR /workspace

ENTRYPOINT ["/usr/local/bin/setu-agent", "--socket", "/run/setu/agent.sock"]
