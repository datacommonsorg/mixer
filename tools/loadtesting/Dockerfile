# Stage 1: Install Locust and compile any dependencies without Alpine wheels.
FROM python:3.13-alpine AS builder

RUN apk add --no-cache build-base

COPY requirements.txt .
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/venv/bin/pip install --no-cache-dir -r requirements.txt

# Stage 2: Copy only the installed virtualenv and locustfiles into a clean image.
FROM python:3.13-alpine

RUN apk upgrade --no-cache

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY locustfiles .

CMD ["locust", "-f", "v2_observation.py"]
