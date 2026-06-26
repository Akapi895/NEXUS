FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-21-jre \
    && rm -rf /var/lib/apt/lists/*

COPY serving/streamlit/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8501

ENV PYTHONPATH=/app
ENV NEXUS_RUNTIME_MODE=vm

CMD ["streamlit", "run", "serving/streamlit/app.py", "--server.port=8501", "--server.address=0.0.0.0"]
