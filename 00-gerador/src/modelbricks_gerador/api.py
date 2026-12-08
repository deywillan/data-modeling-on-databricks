"""API pública do gerador: o único seam que jobs e testes usam.

- `gerar_carga_inicial(destino, ...)`: carga inicial de todos os sistemas na Bronze da série.
- `avancar_tempo(destino, dias, ...)`: lotes dos dias seguintes ao relógio.
- `tempo_real(destino, ritmo, ...)`: o dia seguinte ao relógio, com os sistemas de tempo real
  (o *Núcleo*) entregues em arquivos de um minuto, liberados ao longo do tempo real.

As três devolvem um `Resultado` e imprimem uma mensagem curta em português.
"""

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import date, timedelta
from functools import reduce
from pathlib import Path
from typing import TYPE_CHECKING

from .chaves import COLUNAS_MAPA
from .defeitos import COLUNAS_DEFEITOS, ESQUEMA
from .destino import Destino
from .relogio import Relogio, conferir_relogio, gravar_relogio, ler_relogio
from .ritmo import Ritmo, liberar
from .roteiro import Roteiro, carregar_roteiro
from .sistemas import PROJECOES, Contexto, Entrega

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

TABELA_MAPA_CHAVES = "mapa_chaves"  # gabarito: chave verdadeira → chave em cada sistema
TABELA_DEFEITOS = "defeitos"  # gabarito: cada defeito injetado nos dados da landing
SISTEMAS_TEMPO_REAL = ("nucleo",)  # sistemas que o `tempo_real` entrega ao longo do dia


class EntregaDivergente(RuntimeError):
    """A landing já tem, no dia, arquivos que esta entrega não produz: o dia começou a ser
    entregue pelo outro job (`avancar_tempo` em lote diário ou `tempo_real` em arquivos de um
    minuto) e caiu antes do fim. Misturar os dois duplicaria as linhas na Bronze."""


@dataclass(frozen=True)
class Resultado:
    """Resumo de uma chamada da API."""

    data_relogio: date  # data simulada do relógio ao final da chamada
    gerou: bool  # False quando nada foi gravado (ex.: carga inicial já feita)
    arquivos: int  # arquivos novos gravados na landing (sem contar o relógio)
    mensagem: str


def gerar_carga_inicial(
    destino: Destino,
    escala: float = 1,
    ate: date | None = None,
    reset: bool = False,
    *,
    spark: "SparkSession | None" = None,
    roteiro: Roteiro | str | Path | None = None,
) -> Resultado:
    """Prepara o lakehouse da série e grava a carga inicial de todos os sistemas até `ate`.

    Cria os três catálogos da série (`bronze_<amb>`, `silver_<amb>`, `gold_<amb>`), no Bronze
    um schema por sistema da carga com o Volume `landing` e o schema `_controle` (relógio), e o
    schema `gabarito` no Silver; só as landings, o relógio e o gabarito recebem dados. O
    `destino` já sabe o ambiente. Se o relógio já existir, não altera nada e informa a data
    atual (mas levanta `RelogioIncompativel` se ele foi gravado com outra versão do roteiro ou
    outra escala); com `reset=True`, apaga os três catálogos e recomeça do zero.
    `ate` padrão: `datas.carga_inicial` do roteiro. `roteiro` aceita um caminho alternativo.

    Se a chamada cair no meio, basta repeti-la: arquivo já gravado com os mesmos bytes conta
    como entregue (bytes diferentes continuam sendo erro) e o relógio só é gravado no fim.
    """
    roteiro = _roteiro(roteiro)
    if escala <= 0:
        raise ValueError(f"escala deve ser positiva (recebido {escala}).")
    ate = ate or roteiro.datas.carga_inicial
    if ate < roteiro.datas.inicio:
        raise ValueError(f"ate ({ate}) é anterior ao início da história ({roteiro.datas.inicio}).")

    destino.preparar(roteiro.carga.sistemas, reset=reset)

    relogio = ler_relogio(destino)
    if relogio is not None:
        conferir_relogio(relogio, roteiro.versao, float(escala))
        return _concluir(
            Resultado(
                relogio.data_simulada, False, 0,
                f"Carga inicial já feita; relógio em {relogio.data_simulada:%d/%m/%Y}. "
                "Nada foi alterado (use reset=True para recomeçar do zero).",
            )
        )

    contexto = Contexto(_sessao(spark, roteiro), roteiro, roteiro.carga, float(escala), carga_inicial=True)
    entregas, arquivos, _ = _projetar(contexto, roteiro.datas.inicio, ate, destino)
    t0 = time.monotonic()
    for tabela in contexto.mundo:
        destino.gravar_gabarito(tabela, contexto.mundo.ordenado(tabela))
    _gravar_mapa_chaves(entregas, destino)
    _gravar_defeitos(contexto, entregas, destino, acrescentar=False)
    print(f"  gabarito: {time.monotonic() - t0:.0f} s")
    gravar_relogio(destino, Relogio(ate, float(escala), roteiro.versao))
    return _concluir(
        Resultado(
            ate, True, arquivos,
            f"Carga inicial gravada ({arquivos} arquivos na landing); relógio em {ate:%d/%m/%Y}.",
        )
    )


def avancar_tempo(
    destino: Destino,
    dias: int,
    *,
    spark: "SparkSession | None" = None,
    roteiro: Roteiro | str | Path | None = None,
) -> Resultado:
    """Gera os lotes de `relógio+1` até `relógio+dias` de todos os sistemas da carga, grava só
    arquivos novos e avança o relógio. Exige a carga inicial (`gerar_carga_inicial`) feita no
    mesmo destino, com a mesma versão do roteiro (senão levanta `RelogioIncompativel`).

    Se a chamada cair no meio, basta repeti-la: o relógio só avança no fim, os arquivos já
    gravados com os mesmos bytes contam como entregues e o gabarito do intervalo é regravado
    sem duplicar."""
    roteiro = _roteiro(roteiro)
    if dias < 1:
        raise ValueError(f"dias deve ser pelo menos 1 (recebido {dias}).")
    relogio = _relogio_para_avancar(destino, roteiro, "avancar_tempo")

    inicio = relogio.data_simulada + timedelta(days=1)
    fim = relogio.data_simulada + timedelta(days=dias)
    contexto = Contexto(_sessao(spark, roteiro), roteiro, roteiro.carga, relogio.escala, carga_inicial=False)
    entregas, arquivos, _ = _projetar(contexto, inicio, fim, destino, conferir=SISTEMAS_TEMPO_REAL)
    _fechar_avanco(contexto, entregas, destino, inicio, Relogio(fim, relogio.escala, roteiro.versao))
    return _concluir(
        Resultado(
            fim, True, arquivos,
            f"{dias} dia(s) gerado(s) ({arquivos} arquivos novos); relógio em {fim:%d/%m/%Y}.",
        )
    )


def tempo_real(
    destino: Destino,
    ritmo: Ritmo | None = None,
    *,
    sistemas: tuple[str, ...] = SISTEMAS_TEMPO_REAL,
    spark: "SparkSession | None" = None,
    roteiro: Roteiro | str | Path | None = None,
    dormir=time.sleep,
    cronometro=time.monotonic,
) -> Resultado:
    """Avança o relógio em um dia, como `avancar_tempo(destino, 1)`, mas entrega os `sistemas`
    de tempo real (o *Núcleo*) ao longo do tempo real.

    Os demais sistemas da carga são gerados e gravados de uma vez, no início, como no
    `avancar_tempo`. Os de tempo real são gerados em arquivos de um minuto (mesmas linhas do
    lote diário, outra divisão) e liberados no `ritmo` (padrão: 10 minutos simulados por minuto
    real, das 8h às 18h simuladas). O relógio e o gabarito só são gravados no fim.

    Se a chamada cair no meio, basta repeti-la: o que já estava na landing é regravado com os
    mesmos bytes e a entrega continua do primeiro arquivo que faltava. Levanta
    `EntregaDivergente` se o dia começou a ser entregue pelo `avancar_tempo`.
    `dormir` e `cronometro` existem para os testes.
    """
    roteiro = _roteiro(roteiro)
    ritmo = ritmo or Ritmo()
    relogio = _relogio_para_avancar(destino, roteiro, "tempo_real")

    dia = relogio.data_simulada + timedelta(days=1)
    contexto = Contexto(
        _sessao(spark, roteiro), roteiro, roteiro.carga, relogio.escala, carga_inicial=False, tempo_real=True,
    )
    entregas, arquivos, retidos = _projetar(contexto, dia, dia, destino, conferir=sistemas, reter=sistemas)
    ja_entregues = {c for lotes in retidos.values() for c in _existentes(destino, lotes)}
    liberar(
        destino, dia, [lote for lotes in retidos.values() for lote in lotes], ritmo, ja_entregues,
        dormir=dormir, cronometro=cronometro,
    )
    _fechar_avanco(contexto, entregas, destino, dia, Relogio(dia, relogio.escala, roteiro.versao))
    return _concluir(
        Resultado(
            dia, True, arquivos,
            f"1 dia gerado em tempo real ({arquivos} arquivos novos, {sum(map(len, retidos.values()))} "
            f"deles de {', '.join(sorted(retidos))} ao longo do dia); relógio em {dia:%d/%m/%Y}.",
        )
    )


def _relogio_para_avancar(destino: Destino, roteiro: Roteiro, job: str) -> Relogio:
    relogio = ler_relogio(destino)
    if relogio is None:
        raise RuntimeError(f"O destino não tem relógio. Rode gerar_carga_inicial antes de {job}.")
    conferir_relogio(relogio, roteiro.versao)
    return relogio


def _fechar_avanco(
    contexto: Contexto, entregas: list[Entrega], destino: Destino, inicio: date, relogio: Relogio
) -> None:
    """Gabarito do intervalo e, por último, o relógio (o avanço só conta quando tudo foi gravado)."""
    _gravar_mapa_chaves(entregas, destino)
    # Uma tentativa anterior pode ter acrescentado os defeitos deste intervalo e caído antes do
    # relógio: apaga as linhas do intervalo para a nova tentativa não duplicá-las.
    destino.apagar_do_gabarito(TABELA_DEFEITOS, "data_entrega", inicio)
    _gravar_defeitos(contexto, entregas, destino, acrescentar=True)
    gravar_relogio(destino, relogio)


def _projetar(
    contexto: Contexto,
    inicio: date,
    fim: date,
    destino: Destino,
    *,
    conferir: tuple[str, ...] = (),
    reter: tuple[str, ...] = (),
) -> tuple[list[Entrega], int, dict[str, list]]:
    """Projeta cada sistema da carga no intervalo e grava os lotes na landing.

    A gravação de um sistema roda numa thread enquanto o Spark gera o seguinte (a geração e o
    upload levam, cada um, metade do tempo do setup). No máximo uma gravação fica pendente,
    então a memória guarda os arquivos de no máximo dois sistemas. Devolve as entregas sem os
    bytes dos lotes (já gravados), o número de arquivos e os lotes dos sistemas em `reter`, que
    não são gravados aqui (o `tempo_real` os libera depois). Os sistemas em `conferir` passam
    antes por `_conferir_dia`.
    """
    entregas, arquivos, retidos = [], 0, {}
    with ThreadPoolExecutor(max_workers=1) as gravador:
        pendente = None
        for sistema in contexto.carga.sistemas:
            projetar = PROJECOES.get(sistema)
            if projetar is None:
                print(f"Aviso: o sistema '{sistema}' ainda não tem projeção no gerador; ignorado.")
                continue
            t0 = time.monotonic()
            entrega = projetar(contexto, inicio, fim)
            geracao = time.monotonic() - t0
            if sistema in conferir:
                _conferir_dia(destino, sistema, inicio, entrega.lotes)
            arquivos += len(entrega.lotes)
            entregas.append(replace(entrega, lotes=[]))
            if sistema in reter:
                retidos[sistema] = entrega.lotes
                print(f"  {sistema}: {len(entrega.lotes)} arquivos para o tempo real (geração {geracao:.0f} s)")
                continue
            if pendente is not None:
                pendente.result()  # propaga a primeira exceção (ex.: ArquivoJaExiste)
            pendente = gravador.submit(_gravar_lotes, destino, sistema, entrega.lotes, geracao)
        if pendente is not None:
            pendente.result()
    return entregas, arquivos, retidos


def _existentes(destino: Destino, lotes: list) -> set[str]:
    """Caminhos já gravados nas pastas (sistema, entidade, dia) dos `lotes`."""
    pastas = {lote.arquivo.caminho.rsplit("/", 1)[0] for lote in lotes}
    return {c for pasta in sorted(pastas) for c in destino.listar(pasta)}


def _conferir_dia(destino: Destino, sistema: str, dia: date, lotes: list) -> None:
    """Levanta `EntregaDivergente` se a landing já tem, no primeiro dia do intervalo, arquivos
    do sistema que esta entrega não produz (o outro job começou o dia e caiu). Só o primeiro dia
    pode estar pela metade: o relógio para no último dia completo."""
    do_dia = [lote for lote in lotes if lote.data_simulada == dia]
    planejados = {lote.arquivo.caminho for lote in do_dia}
    sobra = sorted(_existentes(destino, do_dia) - planejados)
    if sobra:
        raise EntregaDivergente(
            f"A landing já tem {len(sobra)} arquivo(s) de {sistema} em {dia:%d/%m/%Y} que esta entrega "
            f"não produz (por exemplo, {sobra[0]}). O dia começou a ser entregue pelo outro job "
            "(avancar_tempo ou tempo_real) e não terminou: rode de novo aquele job para concluí-lo."
        )


def _gravar_lotes(destino: Destino, sistema: str, lotes: list, geracao: float) -> None:
    t0 = time.monotonic()
    destino.gravar_arquivos(lote.arquivo for lote in lotes)
    megabytes = sum(len(lote.arquivo.conteudo) for lote in lotes) / 1e6
    print(
        f"  {sistema}: {len(lotes)} arquivos, {megabytes:.1f} MB "
        f"(geração {geracao:.0f} s, gravação na landing {time.monotonic() - t0:.0f} s)"
    )


def _gravar_mapa_chaves(entregas: list[Entrega], destino: Destino) -> None:
    """Regrava `gabarito.mapa_chaves`. O mapa de cada entrega é acumulado (todas as chaves
    que o sistema usou até o fim do intervalo), então substituir a tabela no `avancar_tempo`
    inclui as chaves que surgiram nos dias novos sem duplicar as antigas."""
    mapas = [e.mapa_chaves for e in entregas if e.mapa_chaves is not None]
    if mapas:
        mapa = reduce(lambda a, b: a.unionByName(b), mapas).distinct()
        destino.gravar_gabarito(TABELA_MAPA_CHAVES, mapa.orderBy(*COLUNAS_MAPA))


def _gravar_defeitos(contexto: Contexto, entregas: list[Entrega], destino: Destino, acrescentar: bool) -> None:
    """Grava os defeitos das entregas em `gabarito.defeitos`. Na carga inicial a tabela é
    criada mesmo sem defeitos; no `avancar_tempo`, só os dos dias novos são acrescentados."""
    partes = [df for e in entregas for df in e.defeitos]
    if not partes:
        if acrescentar:
            return
        partes = [contexto.spark.createDataFrame([], ESQUEMA)]
    defeitos = reduce(lambda a, b: a.unionByName(b), partes).select(*COLUNAS_DEFEITOS)
    ordem = ("sistema", "entidade", "data_entrega", "tipo", "chave_sistema", "seq", "coluna", "arquivo")
    destino.gravar_gabarito(TABELA_DEFEITOS, defeitos.orderBy(*ordem), acrescentar=acrescentar)


def _roteiro(roteiro: Roteiro | str | Path | None) -> Roteiro:
    return roteiro if isinstance(roteiro, Roteiro) else carregar_roteiro(roteiro)


def _sessao(spark: "SparkSession | None", roteiro: Roteiro) -> "SparkSession":
    """Sessão recebida ou a do ambiente (job ou Connect), com o fuso do roteiro fixado."""
    if spark is None:
        from databricks.connect import DatabricksSession

        spark = DatabricksSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", roteiro.fuso_horario)
    return spark


def _concluir(resultado: Resultado) -> Resultado:
    print(resultado.mensagem)
    return resultado


__all__ = ["SISTEMAS_TEMPO_REAL", "EntregaDivergente", "Resultado", "avancar_tempo", "gerar_carga_inicial", "tempo_real"]
