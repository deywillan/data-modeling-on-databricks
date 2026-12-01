-- Databricks notebook source
-- MAGIC %md
-- MAGIC # ODS: *Embarque* (bilhetagem da ModelBricks Viação)
-- MAGIC
-- MAGIC O ODS guarda **o estado atual** de cada registro do sistema, como o sistema o vê agora. A Bronze tem uma linha por
-- MAGIC operação de CDC; aqui cada cliente, tarifa e passagem tem uma linha só, com a última versão.
-- MAGIC
-- MAGIC - **Por origem.** As tabelas seguem o sistema: mesmas entidades e mesmos nomes de coluna da fonte, com o sistema
-- MAGIC   no nome da tabela (`embarque_passagens`). Nada é integrado com outro sistema, e nenhum valor é corrigido: se a
-- MAGIC   fonte mandou errado, o ODS mostra errado, porque é isso que o sistema de origem mostraria.
-- MAGIC - **Tipagem.** A Bronze guarda o JSON inteiro em `payload` (VARIANT). A view de cada entidade extrai os campos com
-- MAGIC   o caminho e o tipo do dicionário de dados do sistema. Tipar não muda o valor: é a única transformação.
-- MAGIC - **Volátil.** `AUTO CDC ... STORED AS SCD TYPE 1`: o `U` substitui a linha, e o `D` a remove
-- MAGIC   (`APPLY AS DELETE WHEN op = 'D'`). No *Embarque*, o `D` é o estorno, até 1 hora depois da venda: a passagem
-- MAGIC   deixa de existir no sistema e no ODS. O cancelamento não é exclusão, é um `U` com `status = 'cancelada'`.
-- MAGIC - **Ordem.** `SEQUENCE BY STRUCT(ts_operacao, seq)`: primeiro o instante em que a operação aconteceu, e a `seq`
-- MAGIC   desempata duas operações no mesmo instante. A reentrega (cerca de 1% das operações chega de novo, com a mesma
-- MAGIC   `seq`) é absorvida: a operação já aplicada não muda nada.
-- MAGIC - **Colunas.** Saem só o `op` e os metadados da Bronze. `seq` e `ts_operacao` ficam: dizem qual operação deixou
-- MAGIC   a linha como está e quando.

-- COMMAND ----------

CREATE TEMPORARY VIEW embarque_clientes_cdc
AS SELECT
  payload:op::STRING                  AS op,
  payload:seq::BIGINT                 AS seq,
  payload:ts_operacao::TIMESTAMP      AS ts_operacao,
  payload:id_cliente::BIGINT          AS id_cliente,
  payload:nome::STRING                AS nome,
  payload:cpf::STRING                 AS cpf,
  payload:data_nascimento::DATE       AS data_nascimento,
  payload:email::STRING               AS email,
  payload:telefone::STRING            AS telefone,
  payload:cod_municipio::INT          AS cod_municipio,
  payload:data_cadastro::DATE         AS data_cadastro
FROM STREAM(${catalogo_bronze}.embarque.clientes);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE embarque_clientes
COMMENT 'ODS do Embarque (bilhetagem da ModelBricks Viação): estado atual dos clientes, uma linha por id_cliente, com as
colunas da fonte. Aplicado pelo AUTO CDC (SCD1) sobre a Bronze de CDC (embarque.clientes), na ordem de ts_operacao e
seq. seq e ts_operacao são os da operação que deixou a linha como está. Sem integração com outros sistemas e sem
correção de valores: mostra o que o sistema mostra. Artigo 04 (ODS).';

CREATE FLOW embarque_clientes_fluxo
AS AUTO CDC INTO embarque_clientes
FROM STREAM(embarque_clientes_cdc)
KEYS (id_cliente)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY STRUCT(ts_operacao, seq)
COLUMNS * EXCEPT (op)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE TEMPORARY VIEW embarque_tarifas_cdc
AS SELECT
  payload:op::STRING                  AS op,
  payload:seq::BIGINT                 AS seq,
  payload:ts_operacao::TIMESTAMP      AS ts_operacao,
  payload:id_tarifa::BIGINT           AS id_tarifa,
  payload:cod_linha::BIGINT           AS cod_linha,
  payload:cod_municipio_origem::INT   AS cod_municipio_origem,
  payload:cod_municipio_destino::INT  AS cod_municipio_destino,
  payload:valor::DECIMAL(10,2)        AS valor,
  payload:vigente_desde::DATE         AS vigente_desde
FROM STREAM(${catalogo_bronze}.embarque.tarifas);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE embarque_tarifas
COMMENT 'ODS do Embarque (bilhetagem da ModelBricks Viação): estado atual das tarifas, uma linha por id_tarifa (uma por
linha de ônibus, cod_linha), com o valor vigente. Depois do reajuste de 12/01/2026, só o valor novo. Aplicado pelo AUTO
CDC (SCD1) sobre a Bronze de CDC (embarque.tarifas), na ordem de ts_operacao e seq. Artigo 04 (ODS).';

CREATE FLOW embarque_tarifas_fluxo
AS AUTO CDC INTO embarque_tarifas
FROM STREAM(embarque_tarifas_cdc)
KEYS (id_tarifa)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY STRUCT(ts_operacao, seq)
COLUMNS * EXCEPT (op)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE TEMPORARY VIEW embarque_passagens_cdc
AS SELECT
  payload:op::STRING                  AS op,
  payload:seq::BIGINT                 AS seq,
  payload:ts_operacao::TIMESTAMP      AS ts_operacao,
  payload:id_passagem::BIGINT         AS id_passagem,
  payload:id_cliente::BIGINT          AS id_cliente,
  payload:cod_linha::BIGINT           AS cod_linha,
  payload:data_hora_venda::TIMESTAMP  AS data_hora_venda,
  payload:data_viagem::DATE           AS data_viagem,
  payload:poltrona::INT               AS poltrona,
  payload:canal::STRING               AS canal,
  payload:valor::DECIMAL(10,2)        AS valor,
  payload:status::STRING              AS status
FROM STREAM(${catalogo_bronze}.embarque.passagens);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE embarque_passagens
COMMENT 'ODS do Embarque (bilhetagem da ModelBricks Viação): estado atual das passagens vendidas no guichê e no site,
uma linha por id_passagem. status é o atual (emitida, remarcada, cancelada ou utilizada) e data_viagem é a vigente,
já com a remarcação. A passagem estornada (op D na Bronze) não aparece: o estorno a remove. Aplicado pelo AUTO CDC
(SCD1) sobre a Bronze de CDC (embarque.passagens), na ordem de ts_operacao e seq; a reentrega duplicada não muda nada.
Artigo 04 (ODS).';

CREATE FLOW embarque_passagens_fluxo
AS AUTO CDC INTO embarque_passagens
FROM STREAM(embarque_passagens_cdc)
KEYS (id_passagem)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY STRUCT(ts_operacao, seq)
COLUMNS * EXCEPT (op)
STORED AS SCD TYPE 1;
