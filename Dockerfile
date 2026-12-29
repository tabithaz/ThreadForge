FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY threadforge ./threadforge
RUN useradd --create-home --uid 10001 threadforge \
    && mkdir -p /data && chown threadforge:threadforge /data
USER threadforge
EXPOSE 8765
CMD ["python", "-m", "threadforge.controller", "--host", "0.0.0.0", "--db", "/data/jobs.db"]
