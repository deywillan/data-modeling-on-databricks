-- Databricks notebook source
-- MAGIC %md
-- MAGIC # ODS: *RotaCerta* (TMS da ModelBricks Cargas)
-- MAGIC
-- MAGIC CDC no mesmo formato do *Embarque*, com o mesmo tratamento: uma tabela por entidade, com as colunas da fonte e a
-- MAGIC última versão de cada registro, aplicada pelo `AUTO CDC` (SCD1). O *RotaCerta* não exclui nada (só `I` e `U`), mas o
-- MAGIC `APPLY AS DELETE` fica declarado: se um dia a fonte mandar um `D`, o ODS acompanha.
-- MAGIC
-- MAGIC **O evento atrasado.** Cerca de 2% das mudanças de status de um frete chegam de 1 a 3 dias depois, com `seq` maior
-- MAGIC que a de mudanças que aconteceram depois delas. A `seq` é a ordem de **entrega**, e o `ts_operacao` é a ordem do
-- MAGIC **negócio**, o instante em que a mudança aconteceu no sistema.
-- MAGIC
-- MAGIC - Com `SEQUENCE BY seq`, a mudança atrasada seria tratada como a mais nova e sobrescreveria o status. Um frete já
-- MAGIC   entregue voltaria a aparecer `em_transito`.
-- MAGIC - Com `SEQUENCE BY STRUCT(ts_operacao, seq)`, o `AUTO CDC` reconhece que a mudança é mais antiga que o estado
-- MAGIC   atual e não a aplica. A `seq` só desempata duas operações no mesmo instante.
-- MAGIC
-- MAGIC A consulta que mede o efeito (quantos fretes ficariam com o status errado) está em `04-ods/consultas/verificacao.sql`.

-- COMMAND ----------

CREATE TEMPORARY VIEW rotacerta_clientes_cdc
AS SELECT
  payload:op::STRING                  AS op,
  payload:seq::BIGINT                 AS seq,
  payload:ts_operacao::TIMESTAMP      AS ts_operacao,
  payload:id_cliente::BIGINT          AS id_cliente,
  payload:cnpj::STRING                AS cnpj,
  payload:razao_social::STRING        AS razao_social,
  payload:email::STRING               AS email,
  payload:telefone::STRING            AS telefone,
  payload:cod_municipio::INT          AS cod_municipio,
  payload:data_cadastro::DATE         AS data_cadastro
FROM STREAM(${catalogo_bronze}.rotacerta.clientes);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE rotacerta_clientes
COMMENT 'ODS do RotaCerta (TMS da ModelBricks Cargas): estado atual das empresas clientes, uma linha por id_cliente, com
as colunas da fonte. Aplicado pelo AUTO CDC (SCD1) sobre a Bronze de CDC (rotacerta.clientes), na ordem de ts_operacao
e seq. Artigo 04 (ODS).';

CREATE FLOW rotacerta_clientes_fluxo
AS AUTO CDC INTO rotacerta_clientes
FROM STREAM(rotacerta_clientes_cdc)
KEYS (id_cliente)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY STRUCT(ts_operacao, seq)
COLUMNS * EXCEPT (op)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE TEMPORARY VIEW rotacerta_caminhoes_cdc
AS SELECT
  payload:op::STRING                  AS op,
  payload:seq::BIGINT                 AS seq,
  payload:ts_operacao::TIMESTAMP      AS ts_operacao,
  payload:id_caminhao::BIGINT         AS id_caminhao,
  payload:placa::STRING               AS placa,
  payload:marca::STRING               AS marca,
  payload:modelo::STRING              AS modelo,
  payload:ano_fabricacao::INT         AS ano_fabricacao,
  payload:data_aquisicao::DATE        AS data_aquisicao
FROM STREAM(${catalogo_bronze}.rotacerta.caminhoes);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE rotacerta_caminhoes
COMMENT 'ODS do RotaCerta (TMS da ModelBricks Cargas): estado atual dos caminhões da frota própria, uma linha por
id_caminhao, com as colunas da fonte. Aplicado pelo AUTO CDC (SCD1) sobre a Bronze de CDC (rotacerta.caminhoes), na
ordem de ts_operacao e seq. Artigo 04 (ODS).';

CREATE FLOW rotacerta_caminhoes_fluxo
AS AUTO CDC INTO rotacerta_caminhoes
FROM STREAM(rotacerta_caminhoes_cdc)
KEYS (id_caminhao)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY STRUCT(ts_operacao, seq)
COLUMNS * EXCEPT (op)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE TEMPORARY VIEW rotacerta_fretes_cdc
AS SELECT
  payload:op::STRING                       AS op,
  payload:seq::BIGINT                      AS seq,
  payload:ts_operacao::TIMESTAMP           AS ts_operacao,
  payload:id_frete::BIGINT                 AS id_frete,
  payload:id_cliente::BIGINT               AS id_cliente,
  payload:id_caminhao::BIGINT              AS id_caminhao,
  payload:cod_municipio_origem::INT        AS cod_municipio_origem,
  payload:cod_municipio_destino::INT       AS cod_municipio_destino,
  payload:peso_kg::INT                     AS peso_kg,
  payload:valor_frete::DECIMAL(12,2)       AS valor_frete,
  payload:data_hora_abertura::TIMESTAMP    AS data_hora_abertura,
  payload:data_prevista_entrega::DATE      AS data_prevista_entrega,
  payload:status::STRING                   AS status
FROM STREAM(${catalogo_bronze}.rotacerta.fretes);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE rotacerta_fretes
COMMENT 'ODS do RotaCerta (TMS da ModelBricks Cargas): estado atual das ordens de frete, uma linha por id_frete, com o
status atual (aberto, coleta_agendada, coletado, em_transito, em_transbordo, em_rota_de_entrega, entrega_frustrada ou
entregue). Aplicado pelo AUTO CDC (SCD1) sobre a Bronze de CDC (rotacerta.fretes), na ordem de ts_operacao (quando a
mudança aconteceu) e não de seq (quando foi entregue): as mudanças que chegam atrasadas não sobrescrevem um status mais
novo. Artigo 04 (ODS).';

CREATE FLOW rotacerta_fretes_fluxo
AS AUTO CDC INTO rotacerta_fretes
FROM STREAM(rotacerta_fretes_cdc)
KEYS (id_frete)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY STRUCT(ts_operacao, seq)
COLUMNS * EXCEPT (op)
STORED AS SCD TYPE 1;
