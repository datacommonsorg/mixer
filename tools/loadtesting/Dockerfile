FROM python:3.13-slim

COPY requirements.txt .

RUN pip install --no-cache-dir --upgrade pip && pip install --no-cache-dir -r requirements.txt

COPY locustfiles .

CMD ["locust", "-f", "v2_observation.py"]
