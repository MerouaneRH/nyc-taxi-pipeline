# Tag: python:3.12.11-slim
FROM python@sha256:df4a11766eb1fc814c2c6ee97f40f2b1344721187b8ba625cd4339577823c1c3
WORKDIR /opt/project
RUN pip install --no-cache-dir "streamlit==1.66.1" "boto3==1.43.118" "pandas==2.3.3"
COPY app/ app/
RUN useradd --system --uid 10001 --no-create-home appuser
USER 10001
ENV PYTHONPATH=/opt/project \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false
EXPOSE 8501
HEALTHCHECK CMD python -c "import urllib.request as u; u.urlopen('http://localhost:8501/_stcore/health')"
CMD ["streamlit", "run", "app/main.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
