import io
import json
import os
import time
from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPICO = "cdc.public.clientes_lake"
BUCKET = "datalake"
TZ = ZoneInfo("America/Sao_Paulo")
EPOCH = datetime(1970, 1, 1)

SCHEMA = pa.schema([
    ("op", pa.string()),
    ("lsn", pa.int64()),
    ("ts_ms", pa.int64()),
    ("id", pa.int32()),
    ("nome_completo", pa.string()),
    ("dt_cadastro", pa.date32()),
    ("dt_ultima_compra", pa.timestamp("us")),
    ("total_gasto", pa.decimal128(15, 2)),
    ("qtd_compra", pa.int32()),
])


def parse_evento(raw):
    """Converte o JSON do Debezium em um dict (uma linha da bronze)."""
    try:
        msg = json.loads(raw)
    except Exception:
        return None
    if not msg:
        return None

    p = msg.get("payload", msg)
    op = p.get("op")
    if op not in ("c", "u", "d", "r"):
        return None

    ts_ms = p["ts_ms"]
    lsn = (p.get("source") or {}).get("lsn")
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=TZ).strftime("%Y-%m-%d")

    linha = {
        "op": op, "lsn": lsn, "ts_ms": ts_ms, "dt": dt,
        "id": None, "nome_completo": None, "dt_cadastro": None,
        "dt_ultima_compra": None, "total_gasto": None, "qtd_compra": None,
    }

    if op == "d":
        linha["id"] = p["before"]["id"]
        return linha

    a = p["after"]
    linha["id"] = a["id"]
    linha["nome_completo"] = a.get("nome_completo")
    if a.get("dt_cadastro") is not None:
        linha["dt_cadastro"] = date(1970, 1, 1) + timedelta(days=a["dt_cadastro"])
    if a.get("dt_ultima_compra") is not None:
        linha["dt_ultima_compra"] = EPOCH + timedelta(microseconds=a["dt_ultima_compra"])
    if a.get("total_gasto") is not None:
        linha["total_gasto"] = Decimal(a["total_gasto"])
    linha["qtd_compra"] = a.get("qtd_compra")
    return linha


class GravaParquetS3(ProcessWindowFunction):
    def open(self, runtime_context):
        self.s3 = boto3.client(
            "s3",
            endpoint_url="http://alarik:8080",
            aws_access_key_id=os.environ["ALARIK_ACCESS_KEY"],
            aws_secret_access_key=os.environ["ALARIK_SECRET_KEY"],
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )

    def process(self, key, context, elements):
        linhas = list(elements)
        tabela = pa.Table.from_pylist(linhas, schema=SCHEMA)  # a chave "dt" fica de fora
        buf = io.BytesIO()
        pq.write_table(tabela, buf, compression="snappy")
        chave = f"bronze/cdc/clientes_lake/dt={key}/eventos-{int(time.time() * 1000)}.parquet"
        self.s3.put_object(Bucket=BUCKET, Key=chave, Body=buf.getvalue())
        yield chave

    def clear(self, context):
        pass


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(TOPICO)
        .set_group_id("g1-pipeline")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka-cdc")
        .map(parse_evento, output_type=Types.PICKLED_BYTE_ARRAY())
        .filter(lambda e: e is not None)
        .key_by(lambda e: e["dt"], key_type=Types.STRING())
        .window(TumblingProcessingTimeWindows.of(Time.seconds(30)))
        .process(GravaParquetS3(), Types.STRING())
        .print()
    )

    env.execute("g1_pipeline_cdc_bronze")


if __name__ == "__main__":
    main()