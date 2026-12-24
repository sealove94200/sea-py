FROM python:3.13-slim
WORKDIR /app
COPY main.py .
ENV PORT=3000 PYTHONUNBUFFERED=1
EXPOSE 3000
CMD ["python", "main.py"]
