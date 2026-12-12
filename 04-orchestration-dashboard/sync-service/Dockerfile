FROM 03-spark-ml-spark-ml

USER root

RUN pip install --no-cache-dir fastapi uvicorn psycopg2-binary

WORKDIR /app

COPY app.py /app/app.py

EXPOSE 8000
