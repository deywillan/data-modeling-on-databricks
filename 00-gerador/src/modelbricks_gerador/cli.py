"""Pontos de entrada dos jobs do bundle (`python_wheel_task`).

Os parâmetros do job chegam como texto, por exemplo:

    gerar_carga_inicial --ambiente dev --escala 1 --reset false
    avancar_tempo --ambiente dev --dias 1
    tempo_real --ambiente dev --velocidade 10 --hora-inicio 8 --hora-fim 18

Os catálogos da série saem do ambiente (`catalogos.nome_catalogo`). O ambiente é a variável
`ambiente` do bundle, que cada target define (`dev` → `dev`, `prod` → `prd`).
"""

import argparse

from . import api
from .catalogos import validar_ambiente
from .destino_uc import DestinoUC
from .ritmo import Ritmo
from .roteiro import carregar_roteiro


def _booleano(texto: str) -> bool:
    valor = texto.strip().lower()
    if valor not in ("true", "false"):
        raise argparse.ArgumentTypeError(f"use true ou false (recebido '{texto}')")
    return valor == "true"


def _ambiente(texto: str) -> str:
    try:
        return validar_ambiente(texto)
    except ValueError as erro:
        raise argparse.ArgumentTypeError(str(erro)) from None


def _acrescentar_comuns(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--ambiente", required=True, type=_ambiente,
        help="ambiente dos catálogos (variável 'ambiente' do bundle: dev ou prd)",
    )


def _imprimir_catalogos(destino: DestinoUC) -> None:
    print(f"Catálogos: {', '.join(destino.catalogos.values())}. Landing de cada sistema em "
          f"/Volumes/{destino.catalogos['bronze']}/<sistema>/landing.")


def gerar_carga_inicial(argv: list[str] | None = None) -> None:
    """Job `00_setup`: prepara os catálogos da série e grava a carga inicial de todos os sistemas."""
    parser = argparse.ArgumentParser(prog="gerar_carga_inicial", description=gerar_carga_inicial.__doc__)
    _acrescentar_comuns(parser)
    parser.add_argument("--escala", type=float, default=1.0, help="multiplicador dos volumes (padrão 1)")
    parser.add_argument("--reset", type=_booleano, default=False, help="true apaga e recria os três catálogos")
    args = parser.parse_args(argv)

    from databricks.connect import DatabricksSession

    roteiro = carregar_roteiro()
    spark = DatabricksSession.builder.getOrCreate()
    destino = DestinoUC(args.ambiente, spark=spark)
    api.gerar_carga_inicial(destino, escala=args.escala, reset=args.reset, spark=spark, roteiro=roteiro)
    _imprimir_catalogos(destino)


def _dias(texto: str) -> int:
    try:
        valor = int(texto)
    except ValueError:
        raise argparse.ArgumentTypeError(f"dias deve ser um número inteiro (recebido '{texto}')") from None
    if valor < 1:
        raise argparse.ArgumentTypeError(f"dias deve ser pelo menos 1 (recebido {valor})")
    return valor


def avancar_tempo(argv: list[str] | None = None) -> None:
    """Job `avancar_tempo`: avança o relógio da série e grava os lotes novos de todos os sistemas."""
    parser = argparse.ArgumentParser(prog="avancar_tempo", description=avancar_tempo.__doc__)
    _acrescentar_comuns(parser)
    parser.add_argument("--dias", type=_dias, default=1, help="dias simulados a avançar (padrão 1)")
    args = parser.parse_args(argv)

    from databricks.connect import DatabricksSession

    roteiro = carregar_roteiro()
    spark = DatabricksSession.builder.getOrCreate()
    destino = DestinoUC(args.ambiente, spark=spark)
    api.avancar_tempo(destino, args.dias, spark=spark, roteiro=roteiro)
    _imprimir_catalogos(destino)


def _positivo(texto: str) -> float:
    try:
        valor = float(texto)
    except ValueError:
        raise argparse.ArgumentTypeError(f"use um número (recebido '{texto}')") from None
    if not valor > 0:
        raise argparse.ArgumentTypeError(f"velocidade deve ser positiva (recebido {texto})")
    return valor


def _hora(texto: str) -> int:
    try:
        return int(texto)
    except ValueError:
        raise argparse.ArgumentTypeError(f"use uma hora inteira de 0 a 24 (recebido '{texto}')") from None


def tempo_real(argv: list[str] | None = None) -> None:
    """Job `tempo_real`: avança o relógio em um dia e entrega o Núcleo minuto a minuto, em tempo real."""
    parser = argparse.ArgumentParser(prog="tempo_real", description=tempo_real.__doc__)
    _acrescentar_comuns(parser)
    parser.add_argument(
        "--velocidade", type=_positivo, default=10.0,
        help="minutos simulados por minuto real (padrão 10: o expediente das 8h às 18h dura 1 hora)",
    )
    parser.add_argument("--hora-inicio", type=_hora, default=8, help="hora simulada em que o ritmo real começa (padrão 8)")
    parser.add_argument("--hora-fim", type=_hora, default=18, help="hora simulada em que o ritmo real termina (padrão 18)")
    args = parser.parse_args(argv)
    try:  # valida antes de abrir a sessão: um erro de parâmetro não consome cota
        ritmo = Ritmo(args.velocidade, args.hora_inicio, args.hora_fim)
    except ValueError as erro:
        parser.error(str(erro))

    from databricks.connect import DatabricksSession

    roteiro = carregar_roteiro()
    spark = DatabricksSession.builder.getOrCreate()
    destino = DestinoUC(args.ambiente, spark=spark)
    api.tempo_real(destino, ritmo, spark=spark, roteiro=roteiro)
    _imprimir_catalogos(destino)
