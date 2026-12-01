-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Consultas de verificação do artigo 04 (ODS)
-- MAGIC
-- MAGIC Rode depois do pipeline `04_ods`. Este notebook **não** faz parte do pipeline: ele só consulta as tabelas que o
-- MAGIC pipeline criou, a Bronze, o gabarito e o relógio da série. Os nomes usam o target `dev` (`bronze_dev`,
-- MAGIC `silver_dev`); no target `prod`, troque o sufixo por `_prd`.
-- MAGIC
-- MAGIC As contagens mudam a cada `avancar_tempo`.
-- MAGIC
-- MAGIC Seções:
-- MAGIC 1. Uma linha por registro: ODS × Bronze
-- MAGIC 2. Volátil: o estorno some, o cancelamento fica
-- MAGIC 3. Uma passagem remarcada na Bronze, no ODS e na 3FN
-- MAGIC 4. O *PassagemHub*: o evento mais recente de cada pedido
-- MAGIC 5. O ODS mostra o que a fonte mostra (defeitos preservados)
-- MAGIC 6. O evento atrasado do *RotaCerta*: `seq` × `ts_operacao`
-- MAGIC 7. A consulta do atendimento

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Uma linha por registro
-- MAGIC
-- MAGIC A Bronze tem uma linha por operação (ou por evento); o ODS, uma por chave. As chaves distintas da Bronze menos as
-- MAGIC excluídas (`op = 'D'`) têm de bater com as linhas do ODS.

-- COMMAND ----------

WITH bronze AS (
  SELECT 'embarque_clientes' AS tabela, count(*) AS linhas_bronze,
         count(DISTINCT payload:id_cliente::BIGINT) AS chaves,
         count(DISTINCT CASE WHEN payload:op::STRING = 'D' THEN payload:id_cliente::BIGINT END) AS excluidas
  FROM bronze_dev.embarque.clientes
  UNION ALL
  SELECT 'embarque_tarifas', count(*), count(DISTINCT payload:id_tarifa::BIGINT),
         count(DISTINCT CASE WHEN payload:op::STRING = 'D' THEN payload:id_tarifa::BIGINT END)
  FROM bronze_dev.embarque.tarifas
  UNION ALL
  SELECT 'embarque_passagens', count(*), count(DISTINCT payload:id_passagem::BIGINT),
         count(DISTINCT CASE WHEN payload:op::STRING = 'D' THEN payload:id_passagem::BIGINT END)
  FROM bronze_dev.embarque.passagens
  UNION ALL
  SELECT 'passagemhub_pedidos', count(*), count(DISTINCT e.value:pedido.codigo::STRING), 0
  FROM bronze_dev.passagemhub.eventos_venda, LATERAL variant_explode(payload:eventos) AS e
  UNION ALL
  SELECT 'rotacerta_clientes', count(*), count(DISTINCT payload:id_cliente::BIGINT), 0
  FROM bronze_dev.rotacerta.clientes
  UNION ALL
  SELECT 'rotacerta_caminhoes', count(*), count(DISTINCT payload:id_caminhao::BIGINT), 0
  FROM bronze_dev.rotacerta.caminhoes
  UNION ALL
  SELECT 'rotacerta_fretes', count(*), count(DISTINCT payload:id_frete::BIGINT), 0
  FROM bronze_dev.rotacerta.fretes
),
ods AS (
  SELECT 'embarque_clientes' AS tabela, count(*) AS linhas_ods FROM silver_dev.ods.embarque_clientes
  UNION ALL SELECT 'embarque_tarifas', count(*) FROM silver_dev.ods.embarque_tarifas
  UNION ALL SELECT 'embarque_passagens', count(*) FROM silver_dev.ods.embarque_passagens
  UNION ALL SELECT 'passagemhub_pedidos', count(*) FROM silver_dev.ods.passagemhub_pedidos
  UNION ALL SELECT 'rotacerta_clientes', count(*) FROM silver_dev.ods.rotacerta_clientes
  UNION ALL SELECT 'rotacerta_caminhoes', count(*) FROM silver_dev.ods.rotacerta_caminhoes
  UNION ALL SELECT 'rotacerta_fretes', count(*) FROM silver_dev.ods.rotacerta_fretes
)
SELECT b.tabela, b.linhas_bronze, b.chaves, b.excluidas, o.linhas_ods,
       o.linhas_ods = b.chaves - b.excluidas AS confere
FROM bronze b JOIN ods o USING (tabela)
ORDER BY b.tabela;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Volátil: o estorno some, o cancelamento fica
-- MAGIC
-- MAGIC O estorno do *Embarque* (`op = 'D'`) exclui a passagem: ela está na Bronze e não está no ODS. O cancelamento é um
-- MAGIC `U` com `status = 'cancelada'`: a passagem continua no ODS, com o status novo.

-- COMMAND ----------

-- Passagens do Embarque por status atual
SELECT status, count(*) AS passagens
FROM silver_dev.ods.embarque_passagens
GROUP BY status
ORDER BY passagens DESC;

-- COMMAND ----------

-- Estornos: na Bronze e fora do ODS
WITH estornadas AS (
  SELECT DISTINCT payload:id_passagem::BIGINT AS id_passagem
  FROM bronze_dev.embarque.passagens
  WHERE payload:op::STRING = 'D'
)
SELECT
  count(*)                    AS estornadas_na_bronze,
  count(o.id_passagem)        AS estornadas_no_ods
FROM estornadas e
LEFT JOIN silver_dev.ods.embarque_passagens o USING (id_passagem);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Uma passagem remarcada na Bronze, no ODS e na 3FN
-- MAGIC
-- MAGIC A mesma passagem nos três lugares: na Bronze, uma linha por operação; no ODS, uma linha com o estado atual, como o
-- MAGIC *Embarque* a mostra (`id_cliente` do sistema); na 3FN (artigo 03), uma linha ligada à `pessoa` integrada. A 3FN
-- MAGIC também guarda o estado atual da passagem (o histórico dela é do cadastro, em `pessoa_historico`), mas não apaga o
-- MAGIC estorno: marca `estornada = true`. Troque o `id_passagem` para ver outra.

-- COMMAND ----------

-- Uma passagem remarcada e depois utilizada (a primeira, pela ordem da chave)
CREATE OR REPLACE TEMPORARY VIEW exemplo AS
SELECT min(id_passagem) AS id_passagem
FROM silver_dev.ods.embarque_passagens
WHERE status = 'utilizada'
  AND id_passagem IN (
    SELECT payload:id_passagem::BIGINT FROM bronze_dev.embarque.passagens WHERE payload:status::STRING = 'remarcada'
  );

-- COMMAND ----------

-- Na Bronze: uma linha por operação, com a reentrega duplicada, se houver
SELECT payload:op::STRING AS op, payload:seq::BIGINT AS seq, payload:ts_operacao::TIMESTAMP AS ts_operacao,
       payload:data_viagem::DATE AS data_viagem, payload:status::STRING AS status, _file_name
FROM bronze_dev.embarque.passagens
WHERE payload:id_passagem::BIGINT = (SELECT id_passagem FROM exemplo)
ORDER BY ts_operacao, seq;

-- COMMAND ----------

-- No ODS: uma linha, o estado atual
SELECT * FROM silver_dev.ods.embarque_passagens WHERE id_passagem = (SELECT id_passagem FROM exemplo);

-- COMMAND ----------

-- Na 3FN (artigo 03): a mesma passagem, ligada à pessoa integrada (pessoa_id) em vez do id_cliente do Embarque.
-- Rode o pipeline 03_3fn antes para ver esta linha.
SELECT passagem_id, pessoa_id, linha_id, data_viagem, status, estornada
FROM silver_dev.3fn.passagem
WHERE passagem_id = (SELECT id_passagem FROM exemplo);

-- COMMAND ----------

-- Estorno: a 3FN mantém e marca; o ODS apaga
SELECT
  (SELECT count_if(estornada) FROM silver_dev.3fn.passagem)  AS estornadas_na_3fn,
  (SELECT count(*) FROM silver_dev.ods.embarque_passagens o
   WHERE o.id_passagem IN (SELECT passagem_id FROM silver_dev.3fn.passagem WHERE estornada)) AS estornadas_no_ods;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. O *PassagemHub*: o evento mais recente de cada pedido
-- MAGIC
-- MAGIC O pedido cancelado fica no ODS com `tipo = 'cancelamento'`; o remarcado, com `tipo = 'remarcacao'` e a data nova
-- MAGIC em `viagem.data`. O objeto `pagamento` só existe nos eventos a partir de 05/01/2026.

-- COMMAND ----------

SELECT tipo, count(*) AS pedidos, count(pagamento) AS com_pagamento
FROM silver_dev.ods.passagemhub_pedidos
GROUP BY tipo
ORDER BY pedidos DESC;

-- COMMAND ----------

-- Um pedido remarcado: os eventos na Bronze e a linha no ODS
CREATE OR REPLACE TEMPORARY VIEW exemplo_pedido AS
SELECT min(codigo_pedido) AS codigo_pedido
FROM silver_dev.ods.passagemhub_pedidos
WHERE tipo = 'remarcacao';

-- COMMAND ----------

SELECT e.value:tipo::STRING AS tipo, e.value:ocorrido_em::TIMESTAMP AS ocorrido_em,
       e.value:viagem.data::DATE AS data_viagem, _file_name
FROM bronze_dev.passagemhub.eventos_venda, LATERAL variant_explode(payload:eventos) AS e
WHERE e.value:pedido.codigo::STRING = (SELECT codigo_pedido FROM exemplo_pedido)
ORDER BY ocorrido_em;

-- COMMAND ----------

SELECT codigo_pedido, tipo, ocorrido_em, viagem.data AS data_viagem, comprador.cpf, pagamento
FROM silver_dev.ods.passagemhub_pedidos
WHERE codigo_pedido = (SELECT codigo_pedido FROM exemplo_pedido);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. O ODS mostra o que a fonte mostra
-- MAGIC
-- MAGIC O ODS não corrige nada. Os pedidos com CPF sem máscara, com os zeros à esquerda perdidos e com contato nulo
-- MAGIC chegam como a API os mandou. O gabarito diz quantos pedidos a fonte sujou.

-- COMMAND ----------

-- Formatos de CPF no ODS do PassagemHub
SELECT
  CASE
    WHEN comprador.cpf RLIKE '^[0-9]{3}\\.[0-9]{3}\\.[0-9]{3}-[0-9]{2}$' THEN 'com máscara (padrão da fonte)'
    WHEN comprador.cpf RLIKE '^[0-9]{11}$' THEN 'sem máscara, 11 dígitos'
    ELSE 'sem máscara, zeros à esquerda perdidos'
  END AS formato,
  count(*) AS pedidos
FROM silver_dev.ods.passagemhub_pedidos
GROUP BY ALL
ORDER BY pedidos DESC;

-- COMMAND ----------

-- Contato nulo no ODS × pedidos com o defeito no gabarito
SELECT
  (SELECT count(*) FROM silver_dev.ods.passagemhub_pedidos
   WHERE comprador.contato.email IS NULL OR comprador.contato.telefone IS NULL)   AS pedidos_com_contato_nulo_no_ods,
  (SELECT count(DISTINCT chave_sistema) FROM silver_dev.gabarito.defeitos
   WHERE sistema = 'passagemhub' AND tipo = 'contato_nulo')                       AS pedidos_com_o_defeito_no_gabarito,
  (SELECT count(*) FROM silver_dev.ods.passagemhub_pedidos
   WHERE NOT comprador.cpf RLIKE '^[0-9]{3}\\.[0-9]{3}\\.[0-9]{3}-[0-9]{2}$')     AS pedidos_com_cpf_fora_do_padrao_no_ods,
  (SELECT count(DISTINCT chave_sistema) FROM silver_dev.gabarito.defeitos
   WHERE sistema = 'passagemhub' AND tipo = 'cpf_fora_do_padrao')                 AS pedidos_com_cpf_fora_do_padrao_no_gabarito;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. O evento atrasado do *RotaCerta*: `seq` × `ts_operacao`
-- MAGIC
-- MAGIC Para cada frete, o status pela última operação **entregue** (maior `seq`) e pela última que **aconteceu** (maior
-- MAGIC `ts_operacao`). Onde os dois divergem, um `SEQUENCE BY seq` deixaria o frete com um status antigo. O ODS usa
-- MAGIC `ts_operacao` e tem de bater com a segunda coluna em todos os fretes.

-- COMMAND ----------

WITH operacoes AS (
  SELECT payload:id_frete::BIGINT AS id_frete, payload:seq::BIGINT AS seq,
         payload:ts_operacao::TIMESTAMP AS ts_operacao, payload:status::STRING AS status
  FROM bronze_dev.rotacerta.fretes
),
por_frete AS (
  SELECT id_frete,
         max_by(status, seq)                         AS status_pela_seq,
         max_by(status, struct(ts_operacao, seq))    AS status_pelo_ts
  FROM operacoes
  GROUP BY id_frete
)
SELECT
  count(*)                                         AS fretes,
  count_if(p.status_pela_seq <> p.status_pelo_ts)  AS fretes_com_status_errado_pela_seq,
  count_if(o.status = p.status_pelo_ts)            AS ods_igual_ao_ts,
  count_if(o.status <> p.status_pelo_ts)           AS ods_diferente_do_ts
FROM por_frete p
JOIN silver_dev.ods.rotacerta_fretes o USING (id_frete);

-- COMMAND ----------

-- O que o status errado diria ao cliente: o status pela seq × o status real
WITH operacoes AS (
  SELECT payload:id_frete::BIGINT AS id_frete, payload:seq::BIGINT AS seq,
         payload:ts_operacao::TIMESTAMP AS ts_operacao, payload:status::STRING AS status
  FROM bronze_dev.rotacerta.fretes
),
por_frete AS (
  SELECT id_frete, max_by(status, seq) AS status_pela_seq, max_by(status, struct(ts_operacao, seq)) AS status_pelo_ts
  FROM operacoes
  GROUP BY id_frete
)
SELECT status_pelo_ts AS status_real, status_pela_seq AS status_com_sequence_by_seq, count(*) AS fretes
FROM por_frete
WHERE status_pela_seq <> status_pelo_ts
GROUP BY ALL
ORDER BY fretes DESC;

-- COMMAND ----------

-- As operações atrasadas no gabarito (uma linha por operação, com o instante real e o da entrega)
SELECT count(*) AS operacoes_atrasadas, count(DISTINCT chave_sistema) AS fretes_afetados
FROM silver_dev.gabarito.defeitos
WHERE sistema = 'rotacerta' AND tipo = 'evento_atrasado';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. A consulta do atendimento
-- MAGIC
-- MAGIC O cliente liga: "comprei passagens, como elas estão?". O atendente procura pelo CPF nas duas origens da Viação. O
-- MAGIC ODS é por origem, então a consulta faz o que o ODS não faz: junta as duas, põe os status numa só lista e decide o
-- MAGIC que é "utilizada" no *PassagemHub*, que não informa a utilização (viagem antes da data do relógio da série).
-- MAGIC
-- MAGIC O preço de não integrar aparece aqui. O *Embarque* guarda o CPF com 11 dígitos; o *PassagemHub*, com máscara, e às
-- MAGIC vezes sem ela ou sem os zeros à esquerda. A consulta compara só os dígitos, mas o pedido em que a fonte perdeu os
-- MAGIC zeros não aparece.

-- COMMAND ----------

-- A data de hoje na série: o relógio simulado mais recente
CREATE OR REPLACE TEMPORARY VIEW hoje AS
SELECT max(data_simulada::DATE) AS data
FROM read_files('/Volumes/bronze_dev/_controle/relogio/', format => 'json', multiLine => true);

-- COMMAND ----------

-- Um CPF que compra nos dois canais, com pedido no PassagemHub cujo CPF perdeu os zeros à esquerda
CREATE OR REPLACE TEMPORARY VIEW cliente_exemplo AS
SELECT min(c.cpf) AS cpf
FROM silver_dev.ods.embarque_clientes c
JOIN silver_dev.ods.passagemhub_pedidos p
  ON TRIM(LEADING '0' FROM c.cpf) = regexp_replace(p.comprador.cpf, '[^0-9]', '')
WHERE length(regexp_replace(p.comprador.cpf, '[^0-9]', '')) < 11;

-- COMMAND ----------

WITH busca AS (SELECT cpf FROM cliente_exemplo),
embarque AS (
  SELECT 'embarque' AS sistema, CAST(p.id_passagem AS STRING) AS passagem, p.canal, p.data_viagem,
         p.status AS status_na_origem,
         CASE p.status WHEN 'emitida' THEN 'ativa' ELSE p.status END AS status
  FROM silver_dev.ods.embarque_passagens p
  JOIN silver_dev.ods.embarque_clientes c USING (id_cliente)
  WHERE c.cpf = (SELECT cpf FROM busca)
),
passagemhub AS (
  SELECT 'passagemhub' AS sistema, codigo_pedido AS passagem, pedido.canal, viagem.data AS data_viagem,
         tipo AS status_na_origem,
         CASE
           WHEN tipo = 'cancelamento' THEN 'cancelada'
           WHEN viagem.data < (SELECT data FROM hoje) THEN 'utilizada'
           WHEN tipo = 'remarcacao' THEN 'remarcada'
           ELSE 'ativa'
         END AS status
  FROM silver_dev.ods.passagemhub_pedidos
  -- compara só os dígitos; o CPF que perdeu os zeros à esquerda não casa
  WHERE regexp_replace(comprador.cpf, '[^0-9]', '') = (SELECT cpf FROM busca)
)
SELECT * FROM embarque
UNION ALL
SELECT * FROM passagemhub
ORDER BY data_viagem DESC;

-- COMMAND ----------

-- Os pedidos do mesmo cliente que a busca não encontrou (CPF sem os zeros à esquerda)
SELECT codigo_pedido, comprador.cpf, tipo, viagem.data AS data_viagem
FROM silver_dev.ods.passagemhub_pedidos
WHERE regexp_replace(comprador.cpf, '[^0-9]', '') = TRIM(LEADING '0' FROM (SELECT cpf FROM cliente_exemplo))
  AND length(regexp_replace(comprador.cpf, '[^0-9]', '')) < 11;

-- COMMAND ----------

-- Quantos pedidos do PassagemHub a busca por dígitos não encontra, no ODS inteiro
SELECT
  count(*)                                                                AS pedidos,
  count_if(length(regexp_replace(comprador.cpf, '[^0-9]', '')) < 11)     AS cpf_sem_zeros_a_esquerda
FROM silver_dev.ods.passagemhub_pedidos;
