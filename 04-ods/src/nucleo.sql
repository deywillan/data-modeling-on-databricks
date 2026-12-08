-- Databricks notebook source
-- MAGIC %md
-- MAGIC # ODS: *Núcleo* (ERP corporativo da holding)
-- MAGIC
-- MAGIC O ODS é a camada da Silver mais próxima da origem: guarda **o estado atual** de cada registro do ERP, como o
-- MAGIC próprio *Núcleo* o mostra agora. A Bronze tem uma linha por versão (o *Núcleo* manda a linha inteira sempre que
-- MAGIC ela muda); aqui cada colaborador, fornecedor, título, nota fiscal e ativo tem uma linha só, com a última versão.
-- MAGIC
-- MAGIC - **Por origem, como está.** Um schema por sistema (`ods_nucleo`), com as tabelas, as colunas e os tipos da
-- MAGIC   fonte (`ods_nucleo.titulos_pagar`). Nada é integrado com outro sistema, e nenhum valor é corrigido: o ODS
-- MAGIC   mostra o que o ERP mostraria. Uma consulta escrita para o banco do *Núcleo* roda aqui trocando só o nome do
-- MAGIC   schema.
-- MAGIC - **Sem tipagem.** A Bronze do *Núcleo* vem de Parquet e já tem os tipos do arquivo (`DECIMAL`, `DATE`,
-- MAGIC   `TIMESTAMP`), então o fluxo lê a Bronze direto, sem view de extração.
-- MAGIC - **Sem portões de qualidade.** Não há expectation, descarte nem quarentena: o que a fonte tem chega ao ODS. As
-- MAGIC   regras de qualidade ficam com a 3FN e o Data Vault, que não estão no caminho do consumo operacional.
-- MAGIC - **Volátil, como a fonte.** `AUTO CDC ... STORED AS SCD TYPE 1`: a versão nova substitui a linha. O *Núcleo* não
-- MAGIC   apaga registros; marca a exclusão lógica com `excluido = true`, sempre a última versão do registro. O ODS faz o
-- MAGIC   mesmo: o fornecedor excluído e o título cancelado continuam na tabela, com `excluido = true`, porque é assim
-- MAGIC   que estão no ERP. Se a fonte apagasse de verdade, o ODS apagaria (`APPLY AS DELETE WHEN`).
-- MAGIC - **Ordem.** `SEQUENCE BY updated_at`, o instante da mudança na fonte. O *Núcleo* garante que uma chave nunca tem
-- MAGIC   duas versões com o mesmo `updated_at`, então não há empate a desfazer.
-- MAGIC - **Colunas.** Saem só a `_rescued_data` do Auto Loader e os metadados da Bronze (`_ingestion_at`, `_file_name`,
-- MAGIC   `_system_origin`, `_load_type`), que não existem na fonte. O `updated_at` e o `excluido` ficam: são colunas
-- MAGIC   do ERP.
-- MAGIC - **Micro-batches.** No job `tempo_real`, o *Núcleo* chega em arquivos de um minuto. Cada execução da Bronze e
-- MAGIC   deste pipeline aplica só o que chegou desde a anterior: as streaming tables guardam até onde leram.
-- MAGIC - **CDF.** As tabelas são criadas com `delta.enableChangeDataFeed = false`, e o pipeline usa o Change Data Feed
-- MAGIC   automático, com feed desde a primeira versão. É com ele que a verificação mostra o que cada execução mudou.

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE colaboradores
COMMENT 'ODS do Núcleo (ERP corporativo do Grupo ModelBricks): estado atual dos colaboradores, uma linha por
matricula, com as colunas e os tipos da fonte (nome, cpf, empresa, cargo atual, data_admissao, excluido) e o
updated_at da última mudança. Aplicado pelo AUTO CDC (SCD1) sobre a Bronze incremental (nucleo.colaboradores), na
ordem de updated_at; a exclusão lógica fica como na fonte (excluido = true). Sem integração com outros sistemas e sem
correção de valores: mostra o que o sistema mostra. Artigo 04 (ODS).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false');

CREATE FLOW colaboradores_fluxo
AS AUTO CDC INTO colaboradores
FROM STREAM(${catalogo_bronze}.nucleo.colaboradores)
KEYS (matricula)
SEQUENCE BY updated_at
COLUMNS * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE fornecedores
COMMENT 'ODS do Núcleo (ERP corporativo do Grupo ModelBricks): estado atual dos fornecedores, uma linha por
codigo_fornecedor, com as colunas e os tipos da fonte (cnpj, razao_social, email, telefone, cod_municipio, excluido) e
o updated_at da última mudança. Aplicado pelo AUTO CDC (SCD1) sobre a Bronze incremental (nucleo.fornecedores), na
ordem de updated_at; o fornecedor excluído na fonte continua na tabela, com excluido = true, como no ERP. Sem
integração com outros sistemas e sem correção de valores. Artigo 04 (ODS).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false');

CREATE FLOW fornecedores_fluxo
AS AUTO CDC INTO fornecedores
FROM STREAM(${catalogo_bronze}.nucleo.fornecedores)
KEYS (codigo_fornecedor)
SEQUENCE BY updated_at
COLUMNS * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE titulos_pagar
COMMENT 'ODS do Núcleo (ERP corporativo do Grupo ModelBricks): estado atual das contas a pagar, uma linha por
id_titulo, com as colunas e os tipos da fonte (codigo_fornecedor, empresa, categoria, valor, data_emissao,
data_vencimento, status aberto ou pago, data_pagamento, excluido) e o updated_at da última mudança. Aplicado pelo
AUTO CDC (SCD1) sobre a Bronze incremental (nucleo.titulos_pagar), na ordem de updated_at: o pagamento substitui a
emissão, e o título cancelado na fonte continua na tabela, com excluido = true, como no ERP. Sem integração com
outros sistemas e sem correção de valores. Artigo 04 (ODS).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false');

CREATE FLOW titulos_pagar_fluxo
AS AUTO CDC INTO titulos_pagar
FROM STREAM(${catalogo_bronze}.nucleo.titulos_pagar)
KEYS (id_titulo)
SEQUENCE BY updated_at
COLUMNS * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE notas_fiscais
COMMENT 'ODS do Núcleo (ERP corporativo do Grupo ModelBricks): notas fiscais de venda de veículos da ModelBricks
Veículos, uma linha por numero_nota, com as colunas e os tipos da fonte (empresa_emitente, data_emissao, tipo_cliente,
documento_cliente, nome_cliente, descricao, placa, valor_total) e o updated_at. A nota tem uma versão só, a emissão.
Aplicado pelo AUTO CDC (SCD1) sobre a Bronze incremental (nucleo.notas_fiscais), na ordem de updated_at. Sem
integração com outros sistemas e sem correção de valores. Artigo 04 (ODS).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false');

CREATE FLOW notas_fiscais_fluxo
AS AUTO CDC INTO notas_fiscais
FROM STREAM(${catalogo_bronze}.nucleo.notas_fiscais)
KEYS (numero_nota)
SEQUENCE BY updated_at
COLUMNS * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE ativos
COMMENT 'ODS do Núcleo (ERP corporativo do Grupo ModelBricks): estado atual dos veículos da frota própria como ativo
imobilizado, uma linha por id_ativo, com as colunas e os tipos da fonte (empresa, descricao, placa, ano_fabricacao,
data_aquisicao, valor_aquisicao, valor_contabil) e o updated_at da última mudança. O valor_contabil é o da última
depreciação mensal. Aplicado pelo AUTO CDC (SCD1) sobre a Bronze incremental (nucleo.ativos), na ordem de updated_at.
Sem integração com outros sistemas e sem correção de valores. Artigo 04 (ODS).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false');

CREATE FLOW ativos_fluxo
AS AUTO CDC INTO ativos
FROM STREAM(${catalogo_bronze}.nucleo.ativos)
KEYS (id_ativo)
SEQUENCE BY updated_at
COLUMNS * EXCEPT (_rescued_data, _ingestion_at, _file_name, _system_origin, _load_type)
STORED AS SCD TYPE 1;
