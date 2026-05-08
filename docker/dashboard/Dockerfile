FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir streamlit==1.36.0 pandas==2.2.2 psycopg2-binary==2.9.9

COPY dashboard /app
