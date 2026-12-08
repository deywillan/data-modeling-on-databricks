# 04 — ODS

> **Este artigo segue uma ordem incremental de construção.** A série constrói um único lakehouse com a arquitetura medalhão, e cada artigo acrescenta uma parte a ele: o 00 prepara o projeto e a landing zone, o 01 monta a Bronze, os artigos 02 a 06 constroem a Silver a partir da Bronze, e os artigos 07 a 10 constroem a Gold a partir da Silver. Antes deste artigo, construa a landing zone com o `00_setup` (artigo 00) e rode o pipeline do artigo 01: este artigo lê a Bronze que ele construiu e não funciona sozinho. Os artigos 02 e 03 não são pré-requisito: o ODS é alimentado pela Bronze, em paralelo à 3FN, e não lê as tabelas dela.

## Onde este artigo se encaixa

| Camada | Lê de | Grava em |
|---|---|---|
| Silver | a Bronze (`bronze_dev`), construída no artigo 01 | `silver_dev.ods_nucleo` |

O sufixo `_dev` vem do target `dev` do bundle, o padrão. Com `-t prod`, os catálogos são `bronze_prd`, `silver_prd` e `gold_prd`.

## Como preparar o ambiente

Pré-requisitos: [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) autenticada num perfil do seu workspace (funciona no Databricks Free Edition) e [`uv`](https://docs.astral.sh/uv/) instalado, que o deploy usa para construir o gerador de dados.

Na raiz do repositório:

```bash
databricks bundle deploy -p <seu-perfil>
```

A landing zone já deve estar pronta: ela é construída no artigo 00, com o `00_setup`, que roda uma vez para a série inteira ([Como gerar os dados](../00-gerador/README.md#como-gerar-os-dados)). Se você ainda não a construiu, comece por ali e siga a ordem dos artigos até aqui.

## A fonte que este artigo usa

O artigo trabalha com um sistema, já ingerido na Bronze pelo artigo 01:

| Schema | Sistema | Como entrega |
|---|---|---|
| `nucleo` | *Núcleo*, ERP corporativo do Grupo ModelBricks | incremental por `updated_at` em Parquet: a linha inteira a cada mudança, com exclusão lógica (`excluido = true`) |

O *Núcleo* é a única origem da série em Parquet: os tipos (`DECIMAL`, `DATE`, `TIMESTAMP`) chegam no arquivo e passam pela Bronze sem mudar, então o ODS não precisa de nenhuma transformação além de manter a última versão. O dicionário de dados está em [`00-gerador/docs/nucleo.md`](../00-gerador/docs/nucleo.md).

## Como construir o ODS

Depois do deploy, e com a Bronze já construída pelo pipeline `01_bronze`, rode o pipeline do artigo:

```bash
databricks bundle run 04_ods -p <seu-perfil>
```

**`04_ods`** (Lakeflow Spark Declarative Pipelines, em compute serverless) lê a Bronze do *Núcleo* em `bronze_dev.nucleo` e grava em `silver_dev.ods_nucleo` o **estado atual** de cada registro: uma linha por chave, aplicada pelo `AUTO CDC` em SCD1. Ele não lê o gabarito nem as tabelas dos artigos 02 e 03.

### As tabelas

O ODS é **por origem** e é a camada da Silver mais próxima da fonte: um schema por sistema (`ods_nucleo`), com as tabelas, as colunas e os tipos do *Núcleo*. Uma consulta escrita para o banco do ERP roda aqui trocando só o nome do schema. Um notebook SQL, [`src/nucleo.sql`](src/nucleo.sql):

| Tabela | Chave | O que muda no lugar |
|---|---|---|
| `titulos_pagar` | `id_titulo` | O pagamento substitui a emissão (`status`, `data_pagamento`). O título cancelado fica, com `excluido = true` |
| `fornecedores` | `codigo_fornecedor` | O telefone. O fornecedor excluído fica, com `excluido = true` |
| `colaboradores` | `matricula` | O cargo |
| `ativos` | `id_ativo` | O `valor_contabil`, a cada depreciação mensal |
| `notas_fiscais` | `numero_nota` | Nada: a nota tem uma versão só, a emissão |

As escolhas do código, explicadas no artigo:

- **Por origem, como está.** O ODS não junta o *Núcleo* com outros sistemas nem corrige valores. Cada linha é, coluna por coluna, a última versão que o *Núcleo* entregou.
- **Sem portões de qualidade.** Não há expectation, descarte nem quarentena: o que a fonte tem chega ao ODS. As regras de qualidade ficam com a 3FN e o Data Vault, fora do caminho do consumo operacional.
- **Volátil, como a fonte.** `AUTO CDC ... STORED AS SCD TYPE 1`: a versão nova substitui a linha. O *Núcleo* não apaga registros: marca a exclusão com `excluido = true`. O ODS faz o mesmo, e o título cancelado e o fornecedor excluído continuam na tabela, com a flag, como no ERP. Se a fonte apagasse de verdade, o ODS apagaria (`APPLY AS DELETE WHEN`).
- **A ordem do negócio.** `SEQUENCE BY updated_at`, o instante da mudança na fonte. Uma chave nunca tem duas versões com o mesmo `updated_at`.
- **Colunas.** Saem só a `_rescued_data` do Auto Loader e os metadados da Bronze (`_ingestion_at`, `_file_name`...), que não existem na fonte. O `updated_at` e o `excluido` ficam: são colunas do ERP.
- **Change Data Feed.** As tabelas são criadas com `delta.enableChangeDataFeed = false`, e o pipeline usa o CDF automático, com feed desde a primeira versão. A verificação o usa para mostrar o que cada execução mudou.

## Como conferir o resultado

As consultas do artigo estão no notebook [`consultas/verificacao.sql`](consultas/verificacao.sql), que o deploy envia para a pasta do bundle no workspace. Ele não faz parte do pipeline. Cobre: uma linha por chave (ODS contra a última versão de cada chave na Bronze), a igualdade coluna por coluna entre o ODS e a última versão da Bronze, o título pago e o cancelado (que fica no ODS com o `excluido = true` da fonte e na 3FN com `cancelado = true`), a posição da tesouraria (títulos em aberto por situação do vencimento e os que vencem hoje, com o contato do fornecedor) e o acompanhamento dos micro-batches.

## Em micro-batches (`tempo_real`)

O ODS é a camada de consumo operacional, e quem opera quer ver a mudança logo depois que ela acontece. O job `tempo_real` simula isso: ele avança o relógio da série em um dia, como o `avancar_tempo`, mas entrega o *Núcleo* ao longo do tempo real, em arquivos de um minuto simulado (`titulos_pagar_<AAAAMMDD>_<HHMM>.parquet`), em vez de um arquivo por dia. Os outros sistemas chegam de uma vez, no início.

Dispare o job sem esperar o fim e, enquanto ele roda, rode a Bronze e o ODS, um depois do outro, quantas vezes quiser:

```bash
databricks bundle run tempo_real -p <seu-perfil> --no-wait --params velocidade=10,hora_inicio=8,hora_fim=10

databricks bundle run 01_bronze -p <seu-perfil>
databricks bundle run 04_ods -p <seu-perfil>
```

- Com `velocidade=10`, passam 10 minutos simulados a cada minuto real; a faixa das 8h às 10h dura 12 minutos. O que o *Núcleo* entrega depois das 10h chega de uma vez, no fim. Os parâmetros estão no [README do gerador](../00-gerador/README.md#6-entregar-um-dia-em-tempo-real-artigo-04).
- Cada execução da Bronze ingere só os arquivos novos, e cada execução do ODS aplica só as versões novas: as streaming tables guardam até onde leram. A seção 5 da verificação mostra o último arquivo que chegou e o que cada execução mudou.
- A latência do ODS é a soma das duas execuções, com a partida do compute serverless. É ela, e não a velocidade do gerador, que define o intervalo entre os micro-batches: minutos, e não segundos.
- O relógio da série só avança quando o dia termina. Se o job cair, rode-o de novo: ele continua de onde parou.

Os pipelines continuam acionados (*triggered*). O modo contínuo manteria o compute ligado o tempo todo, gastaria a cota do Free Edition e exigiria mudar a definição da Bronze.

## Como avançar o tempo (`avancar_tempo`)

Depois do `00_setup`, o relógio simulado está em 31/12/2025. Para ver novos lotes chegarem à landing de uma vez, um arquivo por dia, avance o relógio da série:

```bash
databricks bundle run avancar_tempo -p <seu-perfil> --params dias=1
```

O job gera os lotes dos dias seguintes de todos os sistemas e grava apenas arquivos novos: nenhum arquivo já entregue muda. Avançar 3 dias de uma vez produz o mesmo conteúdo que avançar 1 dia três vezes. Um dia começado pelo `tempo_real` não pode ser terminado pelo `avancar_tempo`, nem o contrário: as linhas do *Núcleo* chegariam em dobro na Bronze, e o job para com um erro que diz qual dos dois rodar de novo.

Depois de avançar o tempo, rode de novo o pipeline do artigo 01 e então o deste artigo: cada camada só enxerga o que a anterior já processou.

```bash
databricks bundle run 01_bronze -p <seu-perfil>
databricks bundle run 04_ods -p <seu-perfil>
```

## Recursos do Free Edition

O workspace do Free Edition tem uma cota diária de compute (estourá-la desliga o compute pelo resto do dia) e aceita poucas execuções simultâneas de jobs e pipelines. Rode os pipelines um de cada vez, na ordem da série. O `tempo_real` ocupa compute enquanto espera os minutos passarem: prefira uma faixa curta.

Para recomeçar a série do zero, rode o `00_setup` com `reset=true`. Ele apaga os três catálogos, inclusive as tabelas que os pipelines dos artigos criaram, e grava a carga inicial de novo; depois, refaça os artigos a partir do 01.

```bash
databricks bundle run 00_setup -p <seu-perfil> --params reset=true
```
