FROM public.ecr.aws/docker/library/python:3.11-slim

WORKDIR /app
COPY services/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY services /app/nashalpha/services
ENV PYTHONPATH=/app

CMD ["python", "-m", "nashalpha.services.ingestion.sec_edgar_scraper.scraper"]
