FROM python:3.12-slim
WORKDIR /app
COPY . .
RUN useradd -m app && chown -R app /app
USER app
CMD ["python3","demo.py"]
