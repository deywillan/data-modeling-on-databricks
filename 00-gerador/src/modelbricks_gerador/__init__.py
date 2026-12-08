"""Gerador de dados sintéticos do Grupo ModelBricks.

API pública: `gerar_carga_inicial`, `avancar_tempo` e `tempo_real`, com um `Destino` (`DestinoLocal` nos testes;
Unity Catalog nos jobs). O resto do pacote é interno.
"""

from .api import (
    EntregaDivergente,
    Resultado,
    avancar_tempo,
    gerar_carga_inicial,
    tempo_real,
)
from .catalogos import catalogos_da_serie, nome_catalogo
from .destino import ArquivoJaExiste, Destino, DestinoLocal
from .destino_uc import DestinoUC
from .relogio import RelogioIncompativel
from .ritmo import Ritmo
from .roteiro import RoteiroInvalido, carregar_roteiro

__all__ = [
    "ArquivoJaExiste",
    "Destino",
    "DestinoLocal",
    "DestinoUC",
    "EntregaDivergente",
    "RelogioIncompativel",
    "Resultado",
    "Ritmo",
    "RoteiroInvalido",
    "avancar_tempo",
    "carregar_roteiro",
    "catalogos_da_serie",
    "gerar_carga_inicial",
    "nome_catalogo",
    "tempo_real",
]
