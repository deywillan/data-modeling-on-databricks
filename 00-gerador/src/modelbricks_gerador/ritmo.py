"""Entrega em tempo real: libera na landing, ao longo do tempo real, os arquivos de um dia
simulado, cada um no instante em que fica disponível (`Lote.instante`).

O dia simulado é comprimido pelo `Ritmo`: `velocidade` minutos simulados passam a cada minuto
real, e só a faixa de `hora_inicio` a `hora_fim` é tocada em ritmo real. O que fica disponível
antes da faixa (ou sem `instante`) sai logo no início; o que fica disponível depois dela sai
junto, no fim. Com velocidade 10 e a faixa padrão (8h às 18h, o expediente do *Núcleo*), o dia
leva uma hora real.

Retomada: se o job caiu no meio, a nova tentativa grava de uma vez o que já estava na landing
(os mesmos bytes, então nada muda) e continua do primeiro arquivo que faltava, sem esperar de
novo pelo trecho já entregue.

Interface: `Ritmo` e `liberar(destino, dia, lotes, ritmo, ja_entregues, dormir, cronometro)`, usados pela
função `api.tempo_real`.
`dormir` e `cronometro` existem para os testes trocarem o relógio real por um falso.
"""

import time as relogio_real
from collections import Counter
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from itertools import groupby

from .destino import Destino
from .sistemas.base import Lote


@dataclass(frozen=True)
class Ritmo:
    """Compressão do dia simulado: minutos simulados por minuto real e a faixa tocada em ritmo
    real (horas inteiras, `hora_fim` até 24)."""

    velocidade: float = 10
    hora_inicio: int = 8
    hora_fim: int = 18

    def __post_init__(self):
        if not self.velocidade > 0:
            raise ValueError(f"velocidade deve ser positiva (recebido {self.velocidade}).")
        if not 0 <= self.hora_inicio < self.hora_fim <= 24:
            raise ValueError(
                f"a faixa precisa de 0 <= hora_inicio < hora_fim <= 24 "
                f"(recebido {self.hora_inicio} e {self.hora_fim})."
            )

    def segundos_reais(self, dia: date, instante: datetime | None) -> float:
        """Segundos reais, contados do início da entrega, em que um arquivo é liberado."""
        if instante is None:
            return 0.0
        inicio = datetime.combine(dia, time()) + timedelta(hours=self.hora_inicio)
        minutos = (instante.replace(tzinfo=None) - inicio).total_seconds() / 60
        minutos = min(max(minutos, 0.0), (self.hora_fim - self.hora_inicio) * 60)
        return minutos / self.velocidade * 60

    def duracao_real(self) -> float:
        """Segundos reais da faixa inteira."""
        return (self.hora_fim - self.hora_inicio) * 60 / self.velocidade * 60


def liberar(
    destino: Destino,
    dia: date,
    lotes: Sequence[Lote],
    ritmo: Ritmo,
    ja_entregues: Collection[str] = (),
    *,
    dormir: Callable[[float], None] = relogio_real.sleep,
    cronometro: Callable[[], float] = relogio_real.monotonic,
) -> None:
    """Grava os `lotes` na landing no ritmo real, em ordem de `instante`. `ja_entregues` são os
    caminhos que já estão na landing (retomada de uma tentativa que caiu)."""
    ordenados = sorted(lotes, key=lambda lote: (ritmo.segundos_reais(dia, lote.instante), lote.arquivo.caminho))
    grupos = [
        (segundos, list(grupo))
        for segundos, grupo in groupby(ordenados, key=lambda lote: ritmo.segundos_reais(dia, lote.instante))
    ]
    pendentes = [s for s, grupo in grupos if any(lote.arquivo.caminho not in ja_entregues for lote in grupo)]
    retomar_em = pendentes[0] if pendentes else 0.0
    if retomar_em:
        print(f"  retomada: {len(ja_entregues)} arquivos já estavam na landing; continua de onde parou.")
    print(
        f"  {len(lotes)} arquivos de {dia:%d/%m/%Y} das {ritmo.hora_inicio}h às {ritmo.hora_fim}h simuladas, "
        f"{ritmo.velocidade:g} minutos simulados por minuto real (cerca de {ritmo.duracao_real() / 60:.0f} min)."
    )
    t0 = cronometro()
    for segundos, grupo in grupos:
        espera = (segundos - retomar_em) - (cronometro() - t0)
        if segundos > retomar_em and espera > 0:
            dormir(espera)
        destino.gravar_arquivos(lote.arquivo for lote in grupo)
        print(f"  {_rotulo(grupo)}: {_resumo(grupo)}")


def _rotulo(grupo: Sequence[Lote]) -> str:
    instante = grupo[0].instante
    return "início" if instante is None else f"{instante:%H:%M} simuladas"


def _resumo(grupo: Sequence[Lote]) -> str:
    contagem = Counter(f"{lote.sistema}.{lote.entidade}" for lote in grupo)
    linhas = sum(lote.registros for lote in grupo)
    return ", ".join(f"{nome} ({n})" for nome, n in sorted(contagem.items())) + f"; {linhas} linhas"


__all__ = ["Ritmo", "liberar"]
