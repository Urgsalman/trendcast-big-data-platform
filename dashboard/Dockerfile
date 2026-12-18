FROM python:3.13-slim
WORKDIR /app
COPY dashboard/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY dashboard /app/dashboard
COPY analytics/ml/RESULTATS.md analytics/ml/RESULTATS_CANDIDAT_J1.md analytics/ml/features.py /app/analytics/ml/
WORKDIR /app/dashboard
EXPOSE 8501
CMD ["streamlit","run","app.py","--server.address=0.0.0.0","--server.port=8501"]
