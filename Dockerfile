FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ .
COPY schemas/ schemas/
COPY db/ db/
ENV PYTHONUNBUFFERED=1
