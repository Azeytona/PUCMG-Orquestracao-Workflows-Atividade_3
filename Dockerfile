# Resumo: imagem dos workers e dos flows. Contém o código e a carteira,
# nunca credenciais.
FROM prefecthq/prefect:3.7.6-python3.12

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/calango \
    CARTEIRA_PATH=/opt/calango/data/carteira.csv

WORKDIR /opt/calango

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ app/
COPY deploy.py .
COPY data/carteira.csv data/carteira.csv
COPY criar_secrets.py /opt/calango/criar_secrets.py