# Pipeline CDC para Data Lake — Bronze e Silver

Pipeline de engenharia de dados desenvolvido como trabalho acadêmico da disciplina de **Big Data**, com o objetivo de implementar um fluxo de captura de alterações (CDC — Change Data Capture) em dados relacionais e sua organização em um Data Lake nas camadas Bronze e Silver.

**Disciplina:** Big Data  
**Professor:** Prof. Me. Fahad Kalil  
**Integrante:** Maria Luiza Pereto

---

## Sobre o projeto

O projeto implementa um pipeline de dados que captura operações realizadas em uma tabela PostgreSQL e as processa em tempo real utilizando Debezium, Apache Kafka e Apache Flink.

Os eventos capturados são armazenados inicialmente na camada **Bronze**, em formato Parquet com compressão Snappy, no storage S3 disponibilizado pelo Alarik. Em seguida, um processo de transformação reconstrói o estado mais recente dos registros, disponibilizando os dados consolidados na camada **Silver**.

A implementação permite acompanhar operações de inserção, atualização e exclusão de registros, mantendo a consistência entre a origem e os dados processados.

## Arquitetura do pipeline

O fluxo de processamento segue esta sequência:

```text
PostgreSQL
    |
    v
Debezium (Kafka Connect)
    |
    v
Apache Kafka
    |
    v
Apache Flink
    |
    v
Data Lake — Bronze (Parquet + Snappy)
    |
    v
Processamento Silver (Python)
    |
    v
Data Lake — Silver
```

**Componentes utilizados:**

| Componente | Responsabilidade |
|---|---|
| PostgreSQL | Banco de dados de origem |
| Debezium | Captura das alterações na tabela |
| Apache Kafka | Transporte dos eventos CDC |
| Apache Flink | Processamento dos eventos |
| Alarik (S3) | Armazenamento das camadas do Data Lake |
| PyFlink | Implementação do processamento da camada Bronze |
| Python | Reconstrução do estado atual na camada Silver |
| Parquet | Formato de armazenamento dos dados |

## Tecnologias

- PostgreSQL
- Debezium
- Apache Kafka
- Apache Flink / PyFlink
- Python 3.9+
- Docker e Docker Compose
- Apache Parquet
- Snappy
- S3 / Alarik
- boto3
- Faker

## Estrutura do projeto

```text
.
├── debezium/
│   └── connector.json
├── sql/
│   ├── 01_tabela.sql
│   ├── 02_replicacao.sql
│   └── 03_operacoes.sql
├── outputs/
│   └── evidencias de execução
├── g1_pipeline.py
├── silver_clientes.py
├── gerar_dados.py
├── gerar_operacoes.py
└── README.md
```

## Configuração e execução

### Pré-requisitos

- Docker Desktop
- Git
- Python 3.9 ou superior
- Repositórios disponibilizados pelo professor:
  - `bigdata_docker`
  - `bigdata_datalake_docker`
- Bucket `datalake` criado no Alarik.
- Access Key e Secret Key para acesso ao storage S3.

### 1. Inicialização do ambiente

Suba os containers do repositório principal e do repositório do Alarik:

```bash
docker compose up -d
```

Execute o comando nos dois repositórios.

### 2. Configuração do armazenamento

Acesse o console web do Alarik:

http://localhost:3000

Crie o bucket `datalake` e gere as credenciais de acesso.

Na pasta que contém o `docker-compose.yml` do repositório principal, crie um arquivo `.env`:

```env
ALARIK_ACCESS_KEY=sua_access_key
ALARIK_SECRET_KEY=sua_secret_key
```

Adicione essas duas variáveis à seção `environment` dos serviços `flink-jobmanager` e `flink-taskmanager`.

**Importante:** o arquivo `.env` contém credenciais e não deve ser versionado.

### 3. Preparação do Flink

Recrie os containers do Flink para aplicar as variáveis de ambiente e instale as dependências necessárias:

```bash
docker exec -it flink-jobmanager pip install boto3 tzdata
docker exec -it flink-taskmanager pip install boto3 tzdata
```

### 4. Criação e carga da tabela

Execute o script SQL responsável pela criação da tabela:

```bash
sql/01_tabela.sql
```

Em seguida, gere a carga inicial de clientes:

```bash
python gerar_dados.py
```

O script utiliza Faker para gerar 1.000 registros fictícios.

### 5. Configuração do CDC

Execute o script responsável pela configuração da replicação lógica no PostgreSQL:

```bash
sql/02_replicacao.sql
```

Depois, acesse o KafBat e crie o conector Debezium utilizando a configuração:

```text
debezium/connector.json
```

### 6. Execução do pipeline Bronze

Copie `g1_pipeline.py` para a pasta `bigdata_docker/desafio/` e submeta o job ao Flink:

```bash
docker exec -it flink-jobmanager flink run -d -py /opt/desafio/g1_pipeline.py
```

O job consome os eventos CDC do Kafka e grava os dados na camada Bronze do Data Lake.

### 7. Processamento da camada Silver

Execute:

```bash
python silver_clientes.py
```

Certifique-se de que as variáveis `ALARIK_ACCESS_KEY` e `ALARIK_SECRET_KEY` estejam disponíveis no ambiente de execução do Python.

O script lê os arquivos da camada Bronze, identifica o último evento de cada cliente e reconstrói o estado atual dos dados na camada Silver.

### 8. Simulação de operações CDC

Gere as operações de teste:

```bash
python gerar_operacoes.py
```

O script gera o arquivo `sql/03_operacoes.sql`.

Execute o SQL gerado no PostgreSQL, aguarde aproximadamente um minuto para o processamento dos eventos e execute novamente:

```bash
python silver_clientes.py
```

### 9. Validação dos resultados

Para validar os dados na origem, execute:

```sql
SELECT
    COUNT(*),
    SUM(total_gasto)
FROM public.clientes_lake;
```

Compare os resultados com os dados consolidados na camada Silver.

**Conexão PostgreSQL local:**

| Parâmetro | Valor |
|---|---|
| Host | `127.0.0.1` |
| Porta | `5434` |
| Banco | `bigdata` |

---

## Regras de processamento e tratamento dos dados

### Geração dos dados

- Foram gerados 1.000 clientes fictícios utilizando Faker, com localização `pt_BR`.
- A data da última compra nunca é anterior à data de cadastro.
- Clientes sem compras (`qtd_compra = 0`) possuem `total_gasto = 0` e `dt_ultima_compra` nula.

### Tratamento dos eventos CDC

O Debezium realiza algumas conversões de tipos durante a publicação dos eventos:

- `DATE`: enviado como quantidade de dias desde 01/01/1970.
- `TIMESTAMP`: enviado como microssegundos desde a época Unix.
- `NUMERIC`: recebido como texto devido à configuração `decimal.handling.mode = string`, sendo convertido para `decimal(15,2)` no processamento.

### Camada Bronze

A Bronze mantém o histórico dos eventos capturados, com uma linha por evento.

São armazenadas informações como:

- Operação realizada (`op`);
- LSN do evento;
- Timestamp de captura (`ts_ms`);
- Colunas da tabela de origem.

Nos eventos de exclusão (`d`), somente o identificador (`id`), obtido do campo `before`, é preenchido.

Os dados são gravados em micro-lotes de 30 segundos, utilizando arquivos Parquet com compressão Snappy e particionamento por data:

```text
dt=AAAA-MM-DD
```

A data da partição considera o evento no fuso horário `America/Sao_Paulo`.

### Camada Silver

A Silver representa o estado atual dos clientes, reconstruído a partir do histórico de eventos armazenado na Bronze.

O processamento:

1. Agrupa os eventos pelo identificador do cliente (`id`).
2. Identifica o evento mais recente utilizando o LSN como critério de ordenação.
3. Mantém o último estado de cada registro.
4. Descarta os clientes cujo último evento representa uma exclusão (`d`).

Dessa forma, a Silver apresenta uma visão consolidada e atualizada dos dados.

---

## Resultados e validação

Foram realizados dois momentos de validação: após a carga inicial e depois da simulação de operações CDC.

| Momento | Registros (`COUNT(*)`) | Total gasto (`SUM`) |
|---|---:|---:|
| Antes das operações | 1.000 | 1.836.928,17 |
| Depois das operações | 1.030 | 1.852.169,06 |

**Operações simuladas:**

- 60 INSERTs
- 107 UPDATEs
- 30 DELETEs

Após o processamento, os resultados da camada Silver foram comparados com os dados do PostgreSQL. **Os valores de quantidade de registros e total gasto coincidiram nos dois momentos de validação.**

As evidências da execução estão disponíveis na pasta `outputs/`.

---

## Considerações finais

O desenvolvimento deste projeto permitiu aplicar conceitos de Engenharia de Dados e Big Data em um cenário prático de integração entre banco de dados relacional, mensageria, processamento distribuído e armazenamento em Data Lake.

A implementação demonstra o funcionamento de um fluxo CDC, desde a captura das alterações na origem até a disponibilização dos dados consolidados nas camadas Bronze e Silver, incluindo a validação dos resultados obtidos.

---

**Projeto acadêmico desenvolvido para a disciplina de Big Data.**
