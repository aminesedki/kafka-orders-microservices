FROM python:3.8-alpine
ENV PYTHONUNBUFFERED=1

WORKDIR /app
COPY . /app
RUN pip install -r requirements.txt
COPY . /app

CMD ["python", "notification_svc.py"]
