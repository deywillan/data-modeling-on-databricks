-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Consultas de verificação do artigo 04 (ODS)
-- MAGIC
-- MAGIC Rode depois do pipeline `04_ods`. Este notebook **não** faz parte do pipeline: ele só consulta as tabelas que o
-- MAGIC pipeline criou e a Bronze (e, na seção 3, a 3FN do artigo 03, se você a construiu). Os nomes usam o target `dev`
-- MAGIC (`bronze_dev`, `silver_dev`); no target `prod`, troque o sufixo por `_prd`.
-- MAGIC
-- MAGIC As contagens mudam a cada `avancar_tempo` e, durante o job `tempo_real`, a cada execução da Bronze e do ODS.
-- MAGIC
-- MAGIC Seções:
-- MAGIC 1. Uma linha por registro: ODS × Bronze
-- MAGIC 2. Como está na fonte: a linha do ODS é a última versão da Bronze
-- MAGIC 3. Volátil, como a fonte: o pagamento substitui a emissão, o cancelamento fica marcado
-- MAGIC 4. O consumo operacional: a posição da tesouraria
-- MAGIC 5. Micro-batches: o que chegou e o que cada execução mudou

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Uma linha por registro
-- MAGIC
-- MAGIC A Bronze tem uma linha por versão; o ODS, uma por chave. Como a fonte, o ODS não apaga: a exclusão lógica é mais
-- MAGIC uma versão, com `excluido = true`, e a chave continua no ODS. As chaves da Bronze têm de bater com as linhas do
-- MAGIC ODS, e as exclusões da Bronze, com as linhas marcadas no ODS.

-- COMMAND ----------

WITH ultimas AS (
  SELECT 'colaboradores' AS tabela, count(*) AS linhas_bronze, count(DISTINCT matricula) AS chaves,
         count_if(excluido) AS exclusoes
  FROM bronze_dev.nucleo.colaboradores
  UNION ALL
  SELECT 'fornecedores', count(*), count(DISTINCT codigo_fornecedor), count_if(excluido)
  FROM bronze_dev.nucleo.fornecedores
  UNION ALL
  SELECT 'titulos_pagar', count(*), count(DISTINCT id_titulo), count_if(excluido)
  FROM bronze_dev.nucleo.titulos_pagar
  UNION ALL
  SELECT 'notas_fiscais', count(*), count(DISTINCT numero_nota), count_if(excluido)
  FROM bronze_dev.nucleo.notas_fiscais
  UNION ALL
  SELECT 'ativos', count(*), count(DISTINCT id_ativo), count_if(excluido)
  FROM bronze_dev.nucleo.ativos
),
ods AS (
  SELECT 'colaboradores' AS tabela, count(*) AS linhas_ods, count_if(excluido) AS excluidos_no_ods
  FROM silver_dev.ods_nucleo.colaboradores
  UNION ALL SELECT 'fornecedores', count(*), count_if(excluido) FROM silver_dev.ods_nucleo.fornecedores
  UNION ALL SELECT 'titulos_pagar', count(*), count_if(excluido) FROM silver_dev.ods_nucleo.titulos_pagar
  UNION ALL SELECT 'notas_fiscais', count(*), count_if(excluido) FROM silver_dev.ods_nucleo.notas_fiscais
  UNION ALL SELECT 'ativos', count(*), count_if(excluido) FROM silver_dev.ods_nucleo.ativos
)
-- A exclusão é sempre a última versão da chave, então cada exclusão da Bronze é uma linha marcada no ODS.
SELECT u.tabela, u.linhas_bronze, u.chaves, u.exclusoes, o.linhas_ods, o.excluidos_no_ods,
       o.linhas_ods = u.chaves AND o.excluidos_no_ods = u.exclusoes AS confere
FROM ultimas u JOIN ods o USING (tabela)
ORDER BY u.tabela;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Como está na fonte
-- MAGIC
-- MAGIC O ODS não corrige nem transforma: cada linha dele é, coluna por coluna, a última versão que o *Núcleo* entregou.
-- MAGIC A consulta compara as duas nos dois sentidos; as duas colunas de diferença têm de dar zero.
-- MAGIC
-- MAGIC Não há filtro de exclusão: o registro excluído está no ODS como está no ERP, com `excluido = true`. Parte das
-- MAGIC versões de fornecedores chega da fonte com `excluido` nulo, e o ODS guarda o nulo, sem corrigir.

-- COMMAND ----------

WITH bronze_titulos AS (
  SELECT * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type, ordem)
  FROM (
    SELECT *, row_number() OVER (PARTITION BY id_titulo ORDER BY updated_at DESC) AS ordem
    FROM bronze_dev.nucleo.titulos_pagar
  )
  WHERE ordem = 1
),
bronze_fornecedores AS (
  SELECT * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type, ordem)
  FROM (
    SELECT *, row_number() OVER (PARTITION BY codigo_fornecedor ORDER BY updated_at DESC) AS ordem
    FROM bronze_dev.nucleo.fornecedores
  )
  WHERE ordem = 1
),
bronze_colaboradores AS (
  SELECT * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type, ordem)
  FROM (
    SELECT *, row_number() OVER (PARTITION BY matricula ORDER BY updated_at DESC) AS ordem
    FROM bronze_dev.nucleo.colaboradores
  )
  WHERE ordem = 1
),
bronze_ativos AS (
  SELECT * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type, ordem)
  FROM (
    SELECT *, row_number() OVER (PARTITION BY id_ativo ORDER BY updated_at DESC) AS ordem
    FROM bronze_dev.nucleo.ativos
  )
  WHERE ordem = 1
)
SELECT 'titulos_pagar' AS tabela,
       (SELECT count(*) FROM (SELECT * FROM bronze_titulos EXCEPT ALL SELECT * FROM silver_dev.ods_nucleo.titulos_pagar)) AS so_na_bronze,
       (SELECT count(*) FROM (SELECT * FROM silver_dev.ods_nucleo.titulos_pagar EXCEPT ALL SELECT * FROM bronze_titulos)) AS so_no_ods
UNION ALL
SELECT 'fornecedores',
       (SELECT count(*) FROM (SELECT * FROM bronze_fornecedores EXCEPT ALL SELECT * FROM silver_dev.ods_nucleo.fornecedores)),
       (SELECT count(*) FROM (SELECT * FROM silver_dev.ods_nucleo.fornecedores EXCEPT ALL SELECT * FROM bronze_fornecedores))
UNION ALL
SELECT 'colaboradores',
       (SELECT count(*) FROM (SELECT * FROM bronze_colaboradores EXCEPT ALL SELECT * FROM silver_dev.ods_nucleo.colaboradores)),
       (SELECT count(*) FROM (SELECT * FROM silver_dev.ods_nucleo.colaboradores EXCEPT ALL SELECT * FROM bronze_colaboradores))
UNION ALL
SELECT 'ativos',
       (SELECT count(*) FROM (SELECT * FROM bronze_ativos EXCEPT ALL SELECT * FROM silver_dev.ods_nucleo.ativos)),
       (SELECT count(*) FROM (SELECT * FROM silver_dev.ods_nucleo.ativos EXCEPT ALL SELECT * FROM bronze_ativos));

-- COMMAND ----------

-- Os tipos chegam do Parquet e passam pela Bronze sem mudar: o ODS não precisou de nenhum CAST
DESCRIBE TABLE silver_dev.ods_nucleo.titulos_pagar;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Volátil, como a fonte: o pagamento substitui a emissão, o cancelamento fica marcado
-- MAGIC
-- MAGIC Um título pago tem duas versões na Bronze (`aberto` e `pago`) e uma linha no ODS, a do pagamento. O título
-- MAGIC cancelado chega com `excluido = true` e continua no ODS, com a flag, porque o *Núcleo* não apaga: só marca. A
-- MAGIC 3FN do artigo 03 também o mantém, mas interpretado, com o nome do negócio (`cancelado = true`); o ODS guarda a
-- MAGIC coluna como a fonte a chama.

-- COMMAND ----------

-- Um título pago: as versões na Bronze e a linha no ODS
WITH exemplo AS (
  SELECT min(id_titulo) AS id_titulo FROM silver_dev.ods_nucleo.titulos_pagar WHERE status = 'pago'
)
SELECT 'bronze' AS camada, t.id_titulo, t.status, t.data_pagamento, t.excluido, t.updated_at, t._file_name
FROM bronze_dev.nucleo.titulos_pagar t JOIN exemplo USING (id_titulo)
UNION ALL
SELECT 'ods', o.id_titulo, o.status, o.data_pagamento, o.excluido, o.updated_at, NULL
FROM silver_dev.ods_nucleo.titulos_pagar o JOIN exemplo USING (id_titulo)
ORDER BY camada, updated_at;

-- COMMAND ----------

-- Os títulos cancelados: na Bronze, no ODS com excluido = true (e, se você rodou o 03_3fn, na 3FN com
-- cancelado = true)
SELECT
  (SELECT count_if(excluido) FROM bronze_dev.nucleo.titulos_pagar)       AS cancelados_na_bronze,
  (SELECT count_if(excluido) FROM silver_dev.ods_nucleo.titulos_pagar)  AS cancelados_no_ods;

-- COMMAND ----------

-- Rode o pipeline 03_3fn antes para ver esta linha.
SELECT count_if(cancelado) AS cancelados_na_3fn FROM silver_dev.3fn.titulo_pagar;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. O consumo operacional: a posição da tesouraria
-- MAGIC
-- MAGIC A pergunta de quem opera o contas a pagar é sobre agora: o que está em aberto, o que vence e o que já venceu. O
-- MAGIC "agora" da série é simulado: aqui ele é o instante da mudança mais recente que o ODS já recebeu.
-- MAGIC
-- MAGIC As consultas filtram `NOT excluido`, como fariam no banco do ERP: o título cancelado está no ODS, mas não está
-- MAGIC em aberto.

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW agora AS
SELECT max(updated_at) AS instante, max(updated_at)::DATE AS dia
FROM silver_dev.ods_nucleo.titulos_pagar;

SELECT * FROM agora;

-- COMMAND ----------

-- Títulos em aberto por situação do vencimento, por empresa do grupo
SELECT
  t.empresa,
  CASE
    WHEN t.data_vencimento < a.dia                      THEN '1. vencido'
    WHEN t.data_vencimento = a.dia                      THEN '2. vence hoje'
    WHEN t.data_vencimento <= date_add(a.dia, 7)        THEN '3. vence em até 7 dias'
    ELSE                                                     '4. vence depois'
  END                 AS situacao,
  count(*)            AS titulos,
  sum(t.valor)        AS valor
FROM silver_dev.ods_nucleo.titulos_pagar t CROSS JOIN agora a
WHERE t.status = 'aberto' AND NOT t.excluido
GROUP BY ALL
ORDER BY t.empresa, situacao;

-- COMMAND ----------

-- Os títulos que vencem hoje, com o contato do fornecedor: a junção é feita na consulta, dentro do mesmo sistema
SELECT t.id_titulo, t.empresa, t.categoria, t.valor, t.data_vencimento,
       f.razao_social, f.email, f.telefone
FROM silver_dev.ods_nucleo.titulos_pagar t
CROSS JOIN agora a
LEFT JOIN silver_dev.ods_nucleo.fornecedores f USING (codigo_fornecedor)
WHERE t.status = 'aberto' AND NOT t.excluido AND t.data_vencimento = a.dia
ORDER BY t.valor DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Micro-batches
-- MAGIC
-- MAGIC Rode estas consultas enquanto o job `tempo_real` entrega o dia, entre uma execução do `01_bronze` + `04_ods` e a
-- MAGIC seguinte. No `tempo_real`, cada arquivo do *Núcleo* tem a hora da janela no nome
-- MAGIC (`titulos_pagar_<AAAAMMDD>_<HHMM>.parquet`); fora dele, um arquivo por dia (`_0001`).

-- COMMAND ----------

-- O que a Bronze já recebeu do dia mais recente: arquivos de um minuto e o último deles
SELECT to_date(updated_at) AS dia, count(DISTINCT _file_name) AS arquivos, count(*) AS versoes,
       max(_file_name) AS ultimo_arquivo, max(updated_at) AS ultima_mudanca, max(_ingestion_at) AS ultima_ingestao
FROM bronze_dev.nucleo.titulos_pagar
WHERE to_date(updated_at) = (SELECT max(to_date(updated_at)) FROM bronze_dev.nucleo.titulos_pagar)
GROUP BY ALL;

-- COMMAND ----------

-- O ODS está em dia com a Bronze? A mudança mais recente nas duas camadas (iguais depois de cada 04_ods)
SELECT
  (SELECT max(updated_at) FROM bronze_dev.nucleo.titulos_pagar)    AS ultima_mudanca_na_bronze,
  (SELECT max(updated_at) FROM silver_dev.ods_nucleo.titulos_pagar) AS ultima_mudanca_no_ods;

-- COMMAND ----------

-- O feed de uma streaming table não pode ser lido atravessando um full refresh (o table_changes falha com
-- "Invalid Streaming Table CDF"). A leitura começa na criação da tabela ou no último full refresh, o que for mais
-- recente; o table_changes exige uma constante, então a versão vai numa variável de sessão.
DECLARE OR REPLACE VARIABLE versao_inicial BIGINT;

SET VAR versao_inicial = (
  SELECT max(version) FROM (DESCRIBE HISTORY silver_dev.ods_nucleo.titulos_pagar)
  WHERE operation IN ('CREATE TABLE', 'DLT REFRESH')
);

-- COMMAND ----------

-- O que as últimas execuções mudaram no ODS, lido do Change Data Feed: emissões entram (insert), pagamentos
-- substituem a linha (update_preimage e update_postimage), e cancelamentos também, marcando excluido = true. Depois
-- de um full refresh, a primeira versão mostra a tabela inteira saindo (delete) e entrando de novo (insert).
SELECT _commit_version AS versao, _commit_timestamp AS gravado_em, _change_type AS mudanca, count(*) AS linhas
FROM table_changes('silver_dev.ods_nucleo.titulos_pagar', versao_inicial)
GROUP BY ALL
ORDER BY versao DESC, mudanca
LIMIT 20;
