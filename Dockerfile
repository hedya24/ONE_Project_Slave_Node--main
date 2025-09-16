FROM python:3.9-slim
WORKDIR /app
COPY . /app
RUN pip install -r requirements.txt
RUN apt-get update
RUN apt-get install -y redis-tools
RUN apt-get clean
EXPOSE 5000
CMD ["sh", "-c", "flask run --host=0.0.0.0 & celery -A app.celery worker --loglevel=info --concurrency=1"]
