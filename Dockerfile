FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --uid 10001 --create-home service \
    && mkdir -p /var/log/iot && chown service:service /var/log/iot
COPY iot/ iot/
COPY tests/ tests/
USER service
CMD ["python", "-m", "iot.controller"]
