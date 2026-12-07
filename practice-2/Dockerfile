# Базовый образ и PyPI-индекс можно переопределить (например, на корпоративное зеркало) через .env
ARG PYTHON_IMAGE=python:3.12-slim
FROM ${PYTHON_IMAGE}

ARG PIP_INDEX_URL=https://pypi.org/simple
ENV PYTHONUNBUFFERED=1

WORKDIR /opt/app
COPY requirements.txt .
RUN pip install --no-cache-dir --index-url "${PIP_INDEX_URL}" -r requirements.txt

COPY app ./app

CMD ["python", "-m", "app.main"]
