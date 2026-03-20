FROM python:3.9-slim

WORKDIR /app
COPY relay_server.py .

ENV PORT=7860
EXPOSE 7860

CMD ["python", "relay_server.py"]
