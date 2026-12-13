\# Pipeline CDC para Data Lake (Bronze e Silver)



\*\*Disciplina:\*\* Big Data — Prof. Me. Fahad Kalil

\*\*Integrante:\*\* Maria Luiza Pereto



\## Visão geral



PostgreSQL (tabela `public.clientes\_lake`) → Debezium (Kafka Connect) → Kafka

(tópico `cdc.public.clientes\_lake`) → job PyFlink (`g1\_pipeline.py`) →

Parquet snappy na camada \*\*bronze\*\* do Alarik (S3) → `silver\_clientes.py`

reconstrói o estado atual na camada \*\*silver\*\*.



\## Pré-requisitos



\- Docker Desktop, Git e Python 3.9+

\- Repositórios do professor: `bigdata\_docker` e `bigdata\_datalake\_docker`

\- Bucket `datalake` criado no Alarik e uma Access Key / Secret Key



\## Como executar



1\. Subir o repositório principal e depois o do Alarik (`docker compose up -d` em cada um).

2\. Criar o bucket `datalake` no Alarik Web Console (http://localhost:3000) e gerar as chaves.

3\. Criar o arquivo `.env` na pasta do `docker-compose.yml` do repositório principal

&#x20;  com `ALARIK\_ACCESS\_KEY` e `ALARIK\_SECRET\_KEY` (não versionado) e acrescentar essas duas

&#x20;  variáveis em `environment` de `flink-jobmanager` e `flink-taskmanager`.

4\. Recriar os containers do Flink e instalar `boto3` e `tzdata` nos dois:

&#x20;  `docker exec -it flink-jobmanager pip install boto3 tzdata` (idem `flink-taskmanager`).

5\. `sql/01\_tabela.sql` → cria a tabela.

6\. `python gerar\_dados.py` → insere 1000 clientes (Faker).

7\. `sql/02\_replicacao.sql` → usuário de replicação e publication.

8\. Criar o conector Debezium no KafBat com `debezium/connector.json`.

9\. Copiar `g1\_pipeline.py` para `bigdata\_docker/desafio/` e submeter:

&#x20;  `docker exec -it flink-jobmanager flink run -d -py /opt/desafio/g1\_pipeline.py`

10\. `python silver\_clientes.py` (com as variáveis `ALARIK\_ACCESS\_KEY` e `ALARIK\_SECRET\_KEY` definidas) → grava a silver.

11\. `python gerar\_operacoes.py` gera `sql/03\_operacoes.sql`; executar no Postgres, esperar \~1 min e rodar

&#x20;   `silver\_clientes.py` de novo.

12\. Validar: `SELECT COUNT(\*), SUM(total\_gasto) FROM public.clientes\_lake;`



Acesso ao Postgres a partir do computador: host `127.0.0.1`, porta `5434`, banco `bigdata`.

As chaves do Alarik são lidas de variáveis de ambiente; nenhuma credencial do Alarik está no repositório.



\## Explicações sobre os dados



\- 1000 clientes gerados com Faker (`pt\_BR`).

\- Coerência: `dt\_ultima\_compra` nunca é anterior a `dt\_cadastro`. Clientes com `qtd\_compra = 0`

&#x20; têm `total\_gasto = 0` e `dt\_ultima\_compra` nula.

\- Debezium envia `DATE` como dias desde 1970-01-01 e `TIMESTAMP` como microssegundos desde a época;

&#x20; o job converte ambos. `NUMERIC` chega como texto (`decimal.handling.mode = string`) e vira `decimal(15,2)`.

\- Bronze: uma linha por evento (`op`, `lsn`, `ts\_ms`, colunas da tabela). Em `d`, só o `id` (de `before`) é preenchido.

&#x20; Micro-lotes por janela de 30 s, um arquivo por partição `dt=AAAA-MM-DD` (data do evento em America/Sao\_Paulo).

\- Silver: por `id`, mantém o último evento (ordenado por `lsn`) e descarta ids cujo último evento é `d`.



\## Resultados da validação



| Momento | COUNT(\*) | SUM(total\_gasto) |

|---|---|---|

| Antes das operações | 1000 | 1836928.17 |

| Depois (60 INSERT, 107 UPDATE, 30 DELETE) | 1030 | 1852169.06 |


Silver e PostgreSQL batem nos dois momentos. Evidências em `outputs/`.

