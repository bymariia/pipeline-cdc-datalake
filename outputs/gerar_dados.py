import os
import random
from datetime import datetime, timedelta, time
from decimal import Decimal

import psycopg2
from psycopg2.extras import execute_values
from faker import Faker

fake = Faker("pt_BR")
N = 1000


def gerar_linha():
    dt_cad = fake.date_between(start_date="-3y", end_date="-30d")
    qtd = random.choice([0, 0, 1, 2, 3, 5, 8, 12, 20])  # alguns clientes sem compra
    if qtd == 0:
        # sem compras: sem data de última compra e total_gasto = 0
        return (fake.name(), dt_cad, None, Decimal("0.00"), 0)

    inicio = datetime.combine(dt_cad, time.min)
    segundos = int((datetime.now() - inicio).total_seconds())
    dt_ult = inicio + timedelta(seconds=random.randint(0, segundos))  # nunca antes do cadastro
    total = Decimal(random.randint(1000, 500000)) / 100
    return (fake.name(), dt_cad, dt_ult, total, qtd)


conn = psycopg2.connect(
    host="127.0.0.1",
    port=5434,
    user="admin",
    password="admin",
    dbname=os.getenv("PGDATABASE", "bigdata"),
)
with conn, conn.cursor() as cur:
    execute_values(
        cur,
        "INSERT INTO public.clientes_lake "
        "(nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra) VALUES %s",
        [gerar_linha() for _ in range(N)],
    )
conn.close()
print(f"{N} linhas inseridas")