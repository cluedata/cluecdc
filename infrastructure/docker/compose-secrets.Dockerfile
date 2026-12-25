FROM python:3.12-slim
COPY scripts/compose_secrets.py /usr/local/bin/compose-secrets.py
ENTRYPOINT ["python", "/usr/local/bin/compose-secrets.py"]
