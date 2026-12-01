-- Databricks notebook source
-- MAGIC %md
-- MAGIC # ODS: *PassagemHub* (marketplace parceiro da Viação)
-- MAGIC
-- MAGIC O *PassagemHub* não entrega CDC: entrega páginas de **eventos** imutáveis (`venda`, `cancelamento`,
-- MAGIC `remarcacao`), e cada evento traz a imagem completa do pedido naquele momento. O estado atual de um pedido é o
-- MAGIC seu evento mais recente. O ODS guarda esse evento, um por pedido: a tabela se chama `passagemhub_pedidos`, porque
-- MAGIC a linha é o pedido, e não o evento.
-- MAGIC
-- MAGIC - **Expandir a página.** A Bronze tem uma linha por página da API, com até 100 eventos em `payload:eventos`. A view
-- MAGIC   abre a lista com `variant_explode`, um evento por linha. Os campos da página (`pagina`, `total_paginas`...)
-- MAGIC   descrevem a entrega, não o pedido, e ficam na Bronze.
-- MAGIC - **Como chegou.** O evento mantém a forma da API: os objetos `pedido`, `comprador` (com `contato`), `viagem`,
-- MAGIC   `valores` e `pagamento` viram colunas `STRUCT`, tipadas pelo dicionário de dados do sistema. O CPF fica com a
-- MAGIC   máscara, ou sem ela nos pedidos em que a fonte mandou assim; o nome abreviado e o contato nulo também ficam.
-- MAGIC - **Chave.** O `AUTO CDC` precisa de uma coluna de chave no primeiro nível: `codigo_pedido` é o `pedido.codigo`,
-- MAGIC   copiado para fora do `STRUCT`. É a única coluna que a fonte não tem com esse nome.
-- MAGIC - **Ordem.** `SEQUENCE BY ocorrido_em`: o cancelamento e a remarcação acontecem depois da venda, e o mais recente
-- MAGIC   vence. O marketplace não estorna nem exclui pedidos, então não há `APPLY AS DELETE`: o pedido cancelado fica, com
-- MAGIC   `tipo = 'cancelamento'`.
-- MAGIC - **Coluna nova na fonte.** O objeto `pagamento` passa a vir em 05/01/2026. Ele está declarado na view desde o
-- MAGIC   início; nos pedidos anteriores, chega nulo.

-- COMMAND ----------

CREATE TEMPORARY VIEW passagemhub_eventos
AS SELECT
  e.value:pedido.codigo::STRING            AS codigo_pedido,
  e.value:id_evento::STRING                AS id_evento,
  e.value:tipo::STRING                     AS tipo,
  e.value:ocorrido_em::TIMESTAMP           AS ocorrido_em,
  e.value:pedido::STRUCT<
    codigo: STRING, canal: STRING, criado_em: TIMESTAMP
  >                                        AS pedido,
  e.value:comprador::STRUCT<
    id_cliente: STRING, nome: STRING, cpf: STRING,
    contato: STRUCT<email: STRING, telefone: STRING>
  >                                        AS comprador,
  e.value:viagem::STRUCT<
    cod_trecho: BIGINT,
    origem: STRUCT<cod_municipio: INT>,
    destino: STRUCT<cod_municipio: INT>,
    data: DATE, poltrona: INT
  >                                        AS viagem,
  e.value:valores::STRUCT<
    tarifa: DECIMAL(10,2), taxa_servico: DECIMAL(10,2), total: DECIMAL(10,2)
  >                                        AS valores,
  e.value:pagamento::STRUCT<
    forma: STRING, parcelas: INT
  >                                        AS pagamento
FROM STREAM(${catalogo_bronze}.passagemhub.eventos_venda),
  LATERAL variant_explode(payload:eventos) AS e;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE passagemhub_pedidos
COMMENT 'ODS do PassagemHub (marketplace parceiro da ModelBricks Viação): estado atual dos pedidos de passagem, uma
linha por pedido (codigo_pedido = pedido.codigo), com o evento mais recente do pedido na forma da API: id_evento, tipo
(venda, cancelamento ou remarcacao), ocorrido_em e os objetos pedido, comprador (com contato), viagem (data vigente,
já com a remarcação), valores e pagamento (a partir de 05/01/2026; nulo antes). Aplicado pelo AUTO CDC (SCD1) sobre os
eventos da Bronze (passagemhub.eventos_venda), na ordem de ocorrido_em. CPF, nome e contato como vieram, sem correção.
O marketplace não informa a utilização da passagem. Artigo 04 (ODS).';

CREATE FLOW passagemhub_pedidos_fluxo
AS AUTO CDC INTO passagemhub_pedidos
FROM STREAM(passagemhub_eventos)
KEYS (codigo_pedido)
SEQUENCE BY ocorrido_em
STORED AS SCD TYPE 1;
