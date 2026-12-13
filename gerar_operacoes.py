import random
from decimal import Decimal

from faker import Faker

fake = Faker("pt_BR")
random.seed(42)

ids = list(range(1, 1001))
random.shuffle(ids)

del_ids = ids[:30]        # 30 DELETEs
upd_ids = ids[30:130]     # 100 UPDATEs em ids distintos
multi_id = ids[130]       # id atualizado várias vezes
upd_del_id = del_ids[0]   # id atualizado e depois excluído


def update(i):
    """Registra uma compra: incrementa qtd, soma no total e atualiza a data."""
    valor = Decimal(random.randint(1000, 80000)) / 100
    return (
        "UPDATE public.clientes_lake SET qtd_compra = qtd_compra + 1, "
        f"total_gasto = total_gasto + {valor}, dt_ultima_compra = NOW() WHERE id = {i};"
    )


linhas = ["-- Etapa 5: operações de teste do pipeline CDC", "", "-- 60 INSERTs"]
for _ in range(60):
    nome = fake.name().replace("'", "''")
    dt_cad = fake.date_between(start_date="-1y", end_date="-1d")
    valor = Decimal(random.randint(1000, 90000)) / 100
    linhas.append(
        "INSERT INTO public.clientes_lake "
        "(nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra) "
        f"VALUES ('{nome}', '{dt_cad}', NOW(), {valor}, {random.randint(1, 5)});"
    )

linhas += ["", "-- 100 UPDATEs em ids distintos"]
linhas += [update(i) for i in upd_ids]

linhas += ["", f"-- id {multi_id} atualizado 5 vezes"]
linhas += [update(multi_id) for _ in range(5)]

linhas += ["", f"-- id {upd_del_id} atualizado 2 vezes e depois excluído (DELETE abaixo)"]
linhas += [update(upd_del_id) for _ in range(2)]

linhas += ["", "-- 30 DELETEs"]
linhas += [f"DELETE FROM public.clientes_lake WHERE id = {i};" for i in del_ids]

with open("sql/03_operacoes.sql", "w", encoding="utf-8") as f:
    f.write("\n".join(linhas) + "\n")

print("sql/03_operacoes.sql gerado")
print(f"id atualizado várias vezes: {multi_id} | id atualizado e depois excluído: {upd_del_id}")