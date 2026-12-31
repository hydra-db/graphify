FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml README.md LICENSE LICENSE-MIT NOTICE ./
COPY graphify/ graphify/
RUN pip install --no-cache-dir ".[mcp]" && mkdir /work && chown 10001:10001 /work
USER 10001:10001
WORKDIR /work
ENV HOME=/work
EXPOSE 8080
ENTRYPOINT ["graphify", "hydradb"]
CMD ["serve", "--host", "0.0.0.0"]
