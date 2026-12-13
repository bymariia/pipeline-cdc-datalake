import io
import os
from datetime import date
from decimal import Decimal

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config

BUCKET = "datalake"
PREFIXO = "bronze/cdc/clientes_lake/"

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id=os.environ["ALARIK_ACCESS_KEY"],
    aws_secret_access_key=os.environ["ALARIK_SECRET_KEY"],
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}),
)

# 1) listar todos os objetos da bronze (com paginação) e ler em um único DataFrame
dfs = []
for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIXO):
    for obj in pagina.get("Contents", []):
        if obj["Key"].endswith(".parquet"):
            corpo = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()
            dfs.append(pq.read_table(io.BytesIO(corpo)).to_pandas())

if not dfs:
    raise SystemExit("Nenhum arquivo encontrado na bronze.")

bronze = pd.concat(dfs, ignore_index=True)
print(f"Bronze: {len(dfs)} arquivo(s), {len(bronze)} evento(s)")
print(bronze["op"].value_counts().to_string())

# 2) último evento de cada id (ordenado por lsn; ts_ms desempata) e descarta os deletados
bronze = bronze.sort_values(["lsn", "ts_ms"])
ultimo = bronze.drop_duplicates(subset="id", keep="last")
estado = ultimo[ultimo["op"] != "d"]

# 3) somente as 6 colunas da tabela
colunas = ["id", "nome_completo", "dt_cadastro", "dt_ultima_compra", "total_gasto", "qtd_compra"]
estado = estado[colunas].sort_values("id").reset_index(drop=True)
estado["id"] = estado["id"].astype("int32")
estado["qtd_compra"] = estado["qtd_compra"].astype("int32")

schema = pa.schema([
    ("id", pa.int32()),
    ("nome_completo", pa.string()),
    ("dt_cadastro", pa.date32()),
    ("dt_ultima_compra", pa.timestamp("us")),
    ("total_gasto", pa.decimal128(15, 2)),
    ("qtd_compra", pa.int32()),
])
tabela = pa.Table.from_pandas(estado, schema=schema, preserve_index=False)

buf = io.BytesIO()
pq.write_table(tabela, buf, compression="snappy")
chave = f"silver/clientes_lake/dt={date.today():%Y-%m-%d}/clientes.parquet"
s3.put_object(Bucket=BUCKET, Key=chave, Body=buf.getvalue())

# 4) resumo para validação contra o PostgreSQL
soma = sum((Decimal(str(v)) for v in estado["total_gasto"].dropna()), Decimal("0"))
print(f"Silver gravada em s3://{BUCKET}/{chave}")
print(f"COUNT(*) = {len(estado)}")
print(f"SUM(total_gasto) = {soma}")