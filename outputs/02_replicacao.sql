-- usuário usado pelo Debezium para ler as alterações
CREATE ROLE debezium_user WITH REPLICATION LOGIN PASSWORD 'debezium';
GRANT USAGE ON SCHEMA public TO debezium_user;
GRANT SELECT ON public.clientes_lake TO debezium_user;

-- publication apenas com a tabela do trabalho
CREATE PUBLICATION dbz_publication FOR TABLE public.clientes_lake;