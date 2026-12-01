# 04 — ODS

> **Este artigo segue uma ordem incremental de construção.** A série constrói um único lakehouse com a arquitetura medalhão, e cada artigo acrescenta uma parte a ele: o 00 prepara o projeto e a landing zone, o 01 monta a Bronze, os artigos 02 a 06 constroem a Silver a partir da Bronze, e os artigos 07 a 10 constroem a Gold a partir da Silver. Antes deste artigo, construa a landing zone com o `00_setup` (artigo 00) e rode o pipeline do artigo 01: este artigo lê a Bronze que ele construiu e não funciona sozinho. Os artigos 02 e 03 não são pré-requisito: o ODS é alimentado pela Bronze, em paralelo à 3FN, e não lê as tabelas dela.

## Onde este artigo se encaixa

| Camada | Lê de | Grava em |
|---|---|---|
| Silver | a Bronze (`bronze_dev`), construída no artigo 01 | `silver_dev.ods` |

O sufixo `_dev` vem do target `dev` do bundle, o padrão. Com `-t prod`, os catálogos são `bronze_prd`, `silver_prd` e `gold_prd`.

## Como preparar o ambiente

Pré-requisitos: [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) autenticada num perfil do seu workspace (funciona no Databricks Free Edition) e [`uv`](https://docs.astral.sh/uv/) instalado, que o deploy usa para construir o gerador de dados.

Na raiz do repositório:

```bash
databricks bundle deploy -p <seu-perfil>
```

A landing zone já deve estar pronta: ela é construída no artigo 00, com o `00_setup`, que roda uma vez para a série inteira ([Como gerar os dados](../00-gerador/README.md#como-gerar-os-dados)). Se você ainda não a construiu, comece por ali e siga a ordem dos artigos até aqui.

## As fontes que este artigo usa

O artigo trabalha com estes sistemas, já ingeridos na Bronze pelo artigo 01:

| Schema | Sistema | Como entrega |
|---|---|---|
| `embarque` | *Embarque*, bilhetagem da ModelBricks Viação | CDC em JSON: uma linha por operação `I`/`U`/`D` |
| `passagemhub` | *PassagemHub*, marketplace parceiro da Viação | páginas de uma API em JSON aninhado, com eventos de venda, cancelamento e remarcação |
| `rotacerta` | *RotaCerta*, TMS da ModelBricks Cargas | CDC de fretes em JSON, como o *Embarque* |

## Como construir o ODS

Depois do deploy, e com a Bronze já construída pelo pipeline `01_bronze`, rode o pipeline do artigo:

```bash
databricks bundle run 04_ods -p <seu-perfil>
```

**`04_ods`** (Lakeflow Spark Declarative Pipelines, em compute serverless) lê a Bronze em `bronze_dev` e grava em `silver_dev.ods` o **estado atual** de cada registro dos três sistemas: uma linha por chave, aplicada pelo `AUTO CDC` em SCD1. Ele não lê o gabarito nem as tabelas dos artigos 02 e 03.

### As tabelas

O ODS é **por origem**: uma tabela por entidade de cada sistema, com o sistema no nome e as colunas da fonte. Um notebook SQL por sistema, em [`src/`](src/):

| Notebook | Tabelas | Chave | O que muda no lugar |
|---|---|---|---|
| [`embarque.sql`](src/embarque.sql) | `embarque_clientes`, `embarque_tarifas`, `embarque_passagens` | `id_cliente`, `id_tarifa`, `id_passagem` | O status e a data da viagem da passagem; o valor da tarifa no reajuste. O estorno (`D`) remove a passagem |
| [`passagemhub.sql`](src/passagemhub.sql) | `passagemhub_pedidos` | `codigo_pedido` (`pedido.codigo`) | O evento mais recente do pedido: venda, cancelamento ou remarcação, com a data da viagem vigente |
| [`rotacerta.sql`](src/rotacerta.sql) | `rotacerta_clientes`, `rotacerta_caminhoes`, `rotacerta_fretes` | `id_cliente`, `id_caminhao`, `id_frete` | O status do frete, da abertura à entrega |

As escolhas do código, explicadas no artigo:

- **Por origem, sem integração.** O ODS não junta o *Embarque* e o *PassagemHub*, nem procura o mesmo cliente nos dois. Cada tabela mostra o que o sistema de origem mostraria.
- **Sem correção.** O ODS só dá tipo aos campos. O CPF do *PassagemHub* fica com a máscara, ou sem ela e sem os zeros à esquerda nos pedidos em que a fonte mandou assim; o nome abreviado e o contato nulo também ficam.
- **Volátil.** `AUTO CDC ... STORED AS SCD TYPE 1`: a mudança substitui a linha. No *Embarque*, `APPLY AS DELETE WHEN op = 'D'` remove a passagem estornada. O cancelamento é um status, e a passagem cancelada continua no ODS.
- **A ordem do negócio, e não a da entrega.** `SEQUENCE BY STRUCT(ts_operacao, seq)` nos sistemas de CDC: o instante em que a operação aconteceu decide, e a `seq` só desempata. No *RotaCerta*, cerca de 2% das mudanças de status chegam atrasadas, com `seq` maior que a de mudanças posteriores; com `SEQUENCE BY seq`, parte dos fretes ficaria com um status antigo. No *PassagemHub*, `SEQUENCE BY ocorrido_em`.
- **A reentrega não muda nada.** A operação duplicada do *Embarque* chega com a mesma `seq` e o mesmo `ts_operacao`, e o `AUTO CDC` a reconhece como já aplicada.
- **O *PassagemHub* na forma da API.** A view expande a página com `variant_explode` (um evento por linha), e os objetos `pedido`, `comprador`, `viagem`, `valores` e `pagamento` viram colunas `STRUCT`. O `pedido.codigo` é copiado para `codigo_pedido`, porque a chave do `AUTO CDC` precisa estar no primeiro nível. O `pagamento`, que a API passa a mandar em 05/01/2026, é nulo nos pedidos anteriores.
- **`seq` e `ts_operacao` ficam na tabela:** dizem qual operação deixou a linha como está e quando. Os metadados da Bronze (`_ingestion_at`, `_file_name`...) não vêm para o ODS.

## Como conferir o resultado

As consultas do artigo estão no notebook [`consultas/verificacao.sql`](consultas/verificacao.sql), que o deploy envia para a pasta do bundle no workspace. Ele não faz parte do pipeline. Cobre: uma linha por chave (ODS contra as chaves distintas da Bronze), o estorno que some e o cancelamento que fica, uma passagem remarcada na Bronze e no ODS, os pedidos do *PassagemHub* por tipo de evento, os defeitos preservados (formatos de CPF e contato nulo, conferidos com o `gabarito`), o evento atrasado do *RotaCerta* (quantos fretes ficariam com o status errado com `SEQUENCE BY seq`) e a consulta do atendimento.

A consulta do atendimento procura as passagens de um CPF nas duas origens da Viação. Como o ODS é por origem, é a consulta que junta as duas, harmoniza o status (`ativa`, `remarcada`, `cancelada`, `utilizada`) e considera utilizada a passagem do *PassagemHub* com viagem antes da data do relógio da série (`bronze_dev._controle.relogio`), porque o marketplace não informa a utilização. Ela compara só os dígitos do CPF e mostra o limite: os pedidos em que a fonte perdeu os zeros à esquerda não aparecem.

## Como avançar o tempo (`avancar_tempo`)

Depois do `00_setup`, o relógio simulado está em 31/12/2025. Para ver novos lotes chegarem à landing, avance o relógio da série:

```bash
databricks bundle run avancar_tempo -p <seu-perfil> --params dias=1
```

O job gera os lotes dos dias seguintes de todos os sistemas e grava apenas arquivos novos: nenhum arquivo já entregue muda. Avançar 3 dias de uma vez produz o mesmo conteúdo que avançar 1 dia três vezes. Alguns eventos do roteiro ficam de propósito depois de 31/12/2025, como a coluna nova no payload do *PassagemHub* (05/01/2026) e o reajuste de tarifas do *Embarque* (12/01/2026), para que você os veja acontecer. As datas estão na seção `eventos:` do [roteiro](../00-gerador/src/modelbricks_gerador/roteiro.yaml).

Depois de avançar o tempo, rode de novo o pipeline do artigo 01 e então o deste artigo: cada camada só enxerga o que a anterior já processou.

```bash
databricks bundle run 01_bronze -p <seu-perfil>
databricks bundle run 04_ods -p <seu-perfil>
```

O ODS continua com uma linha por passagem, por pedido e por frete. As passagens estornadas no dia somem, as canceladas e remarcadas mudam de status, e os fretes avançam de etapa. Para ver o que mudou numa execução, leia o Change Data Feed da tabela, que o pipeline liga nas tabelas de `AUTO CDC`:

```sql
SELECT _change_type, count(*)
FROM table_changes('silver_dev.ods.embarque_passagens', <versão anterior + 1>)
GROUP BY _change_type;
```

## Recursos do Free Edition

O workspace do Free Edition tem uma cota diária de compute (estourá-la desliga o compute pelo resto do dia) e aceita poucas execuções simultâneas de jobs e pipelines. Rode os pipelines um de cada vez, na ordem da série. O `04_ods` roda acionado (*triggered*), uma vez depois de cada avanço do relógio; o modo contínuo manteria o compute ligado e gastaria a cota.

Para recomeçar a série do zero, rode o `00_setup` com `reset=true`. Ele apaga os três catálogos, inclusive as tabelas que os pipelines dos artigos criaram, e grava a carga inicial de novo; depois, refaça os artigos a partir do 01.

```bash
databricks bundle run 00_setup -p <seu-perfil> --params reset=true
```
