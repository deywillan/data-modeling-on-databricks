"""Gerações compartilhadas dos testes: o roteiro de teste único, os sistemas de cada geração e
um executor com cache local.

Cada chamada de `gerar_carga_inicial`/`avancar_tempo` recalcula o mundo verdadeiro e os sistemas
da carga no Spark remoto e consome a cota diária do workspace. Por isso os testes não geram
nada por conta própria: pedem uma das gerações declaradas aqui, por fixture de sessão
(`conftest.py`), e cada geração roda no máximo uma vez por sessão de testes.

- **Roteiro de teste único.** Uma cópia do roteiro oficial com os ajustes que os testes de
  cada sistema precisam (taxas de defeito mais altas para medir com folga, página pequena no
  *PassagemHub* etc.). Cada ajuste só mexe no próprio sistema, então os sistemas podem ser
  gerados juntos na mesma carga. A variante `embarque_sujo` também dá ao *Embarque* taxas de
  todos os defeitos de linha (`test_defeitos.py`); os testes do *Embarque* (`test_embarque.py`)
  precisam do *Embarque* com as taxas oficiais, por isso são duas variantes.
- **Sistemas de cada geração.** O `00_setup` grava todos os sistemas; para gastar menos cota,
  cada geração troca a `carga` do roteiro de teste só pelos sistemas que os seus testes medem
  (`Geracao.sistemas`). As gerações `CARGA_COMPLETA` e `CARGA_MINIMA` usam a carga oficial.
- **Cache local.** O resultado de cada geração (uma cópia do destino depois de cada passo e
  os `Resultado`s) fica em `00-gerador/.cache-testes/`, sob uma chave que é o hash do código
  do gerador, do roteiro usado e da própria geração. Mudou o código ou o roteiro, a chave
  muda e a geração roda de novo. Para ignorar o cache, use `pytest --sem-cache`.
"""

import hashlib
import json
import os
import shutil
import uuid
from dataclasses import asdict, dataclass
from datetime import date
from importlib import resources
from pathlib import Path

import pyarrow.parquet as pq
import yaml

from modelbricks_gerador import (
    DestinoLocal, Resultado, Ritmo, avancar_tempo, carregar_roteiro, gerar_carga_inicial, tempo_real,
)
from modelbricks_gerador.roteiro import Carga

RAIZ_GERADOR = Path(__file__).resolve().parents[1]
CACHE = RAIZ_GERADOR / ".cache-testes"
CARGA_INICIAL = date(2025, 12, 31)
AMBIENTE = "t1"  # ambiente dos catálogos do destino local (nome das pastas); não aparece nos dados
# Com várias gerações em paralelo na mesma sessão, o servidor Connect às vezes invalida o cursor
# de um resultado grande (INVALID_CURSOR.POSITION_NOT_AVAILABLE); a geração é repetida uma vez.
TENTATIVAS = 2

# Ajustes do roteiro de teste, por sistema (cada um só afeta o próprio sistema).
TAXAS_SOLTICKET = {"pessoa_duplicada_no_sistema": 0.10, "fk_orfa": 0.05, "municipio_fora_do_padrao": 0.10}
TAXA_MUNICIPIO_PATIO = 0.10
TAXA_ATRASO_NUCLEO = 0.05
EVENTOS_POR_PAGINA_PASSAGEMHUB = 5
# Variante `embarque_sujo`: todos os defeitos de linha no Embarque.
TAXAS_EMBARQUE = {
    "cpf_fora_do_padrao": 0.10,
    "nome_abreviado_ou_com_erro": 0.10,
    "pessoa_duplicada_no_sistema": 0.05,
    "contato_nulo": 0.15,
    "evento_atrasado": 0.02,
    "cdc_duplicado": 0.01,
    "fk_orfa": 0.02,
}

# Sistemas gerados juntos na geração principal (as projeções são independentes entre si).
SISTEMAS = ("embarque", "nucleo", "rotacerta", "apolice", "passagemhub", "rastro")


def dados_do_roteiro(variante: str, sistemas: tuple[str, ...] | None = None) -> dict:
    """Roteiro de teste como dicionário: `teste` ou `embarque_sujo`, com a carga trocada por
    `sistemas` (sem eles, fica a carga oficial)."""
    texto = resources.files("modelbricks_gerador").joinpath("roteiro.yaml").read_text(encoding="utf-8")
    dados = yaml.safe_load(texto)
    defeitos, parametros = dados["defeitos"], dados["parametros"]
    for tipo, taxa in TAXAS_SOLTICKET.items():  # test_legados: defeitos raros com folga estatística
        defeitos[tipo]["taxas"]["solticket"] = taxa
    defeitos["municipio_fora_do_padrao"]["taxas"]["patio"] = TAXA_MUNICIPIO_PATIO  # test_patio
    defeitos["evento_atrasado"]["taxas"]["nucleo"] = TAXA_ATRASO_NUCLEO  # test_nucleo: motor incremental
    parametros["apolice"]["seguro_na_venda"] = 1.0  # test_apolice: seguros vendidos com veículos
    parametros["passagemhub"]["eventos_por_pagina"] = EVENTOS_POR_PAGINA_PASSAGEMHUB  # várias páginas por dia
    if variante == "embarque_sujo":
        for tipo, taxa in TAXAS_EMBARQUE.items():
            defeitos[tipo]["taxas"]["embarque"] = taxa
    elif variante != "teste":
        raise ValueError(f"variante de roteiro desconhecida: {variante}")
    if sistemas is not None:
        dados["carga"]["sistemas"] = list(sistemas)
    return dados


def texto_do_roteiro(variante: str, sistemas: tuple[str, ...] | None = None) -> str:
    return yaml.safe_dump(dados_do_roteiro(variante, sistemas), allow_unicode=True, sort_keys=True)


@dataclass(frozen=True)
class Geracao:
    """Uma sequência de chamadas da API num destino novo.

    `passos`: `("gerar", data_ate)`, `("avancar", dias)` e `("tempo_real", velocidade)`, na ordem.
    O `tempo_real` roda sem esperar (o relógio real é trocado por um que não dorme). O destino é
    copiado depois de cada passo (`Gerada.etapas`), para os testes compararem o antes e o depois.
    """

    nome: str
    sistemas: tuple[str, ...] | None  # a carga da geração; `None` é a carga oficial (todos)
    escala: float
    roteiro: str  # variante do roteiro de teste: "teste" ou "embarque_sujo"
    passos: tuple[tuple[str, object], ...]


# Gerações da execução padrão.
PRINCIPAL = Geracao(  # carga inicial e avanço até o reajuste de tarifas (12/01/2026)
    "principal", SISTEMAS, 0.05, "teste", (("gerar", CARGA_INICIAL), ("avancar", 12)),
)
LEGADOS = Geracao(  # até a segunda-feira 05/01/2026, com o Embarque sujo (test_defeitos)
    "legados", ("embarque", "solticket", "solfin"), 0.1, "embarque_sujo", (("gerar", date(2026, 1, 5)),),
)
PATIO = Geracao("patio", ("patio",), 0.2, "teste", (("gerar", date(2026, 1, 3)),))
# O dia seguinte à carga inicial entregue pelo tempo_real; comparado com o mesmo dia da PRINCIPAL,
# entregue pelo avancar_tempo (test_tempo_real).
NUCLEO_TEMPO_REAL = Geracao(
    "nucleo_tempo_real", ("nucleo",), 0.05, "teste", (("gerar", CARGA_INICIAL), ("tempo_real", 10)),
)

# Gerações dos testes marcados como `lento`.
# O Rastro e o IBGE dependem da data da carga inicial (janela de telemetria e data do arquivo
# de municípios), então não entram na comparação da geração em partes.
PRINCIPAL_EM_PARTES = Geracao(  # mesma história da PRINCIPAL, cortada em outros pontos
    "principal_em_partes", ("embarque", "nucleo", "rotacerta", "apolice", "passagemhub"), 0.05, "teste",
    (("gerar", date(2026, 1, 9)), ("avancar", 1), ("avancar", 2)),
)
LEGADOS_EM_PARTES = Geracao(  # véspera da aquisição e uma semana de avanço
    "legados_em_partes", ("solticket", "solfin"), 0.1, "embarque_sujo",
    (("gerar", date(2025, 6, 30)), ("avancar", 7)),
)
PATIO_EM_PARTES = Geracao(  # o avanço atravessa o fim do período diário fechado (31/12/2025)
    "patio_em_partes", ("patio",), 0.2, "teste", (("gerar", date(2025, 12, 30)), ("avancar", 4)),
)
MUNDO = Geracao("mundo", ("ibge",), 0.05, "teste", (("gerar", CARGA_INICIAL),))
# A carga oficial do roteiro, como o `00_setup` a grava: todos os sistemas.
ESCALA_CARGA_COMPLETA = 0.03
# Escala mínima do projeto (test_escala_minima): a Viação tem de ter rota e, portanto, passagens.
ESCALA_MINIMA = 0.01
CARGA_COMPLETA = Geracao(  # carga inicial e avanço de 1 dia (test_carga_inicial)
    "carga_completa", None, ESCALA_CARGA_COMPLETA, "teste", (("gerar", CARGA_INICIAL), ("avancar", 1)),
)
CARGA_MINIMA = Geracao("carga_minima", None, ESCALA_MINIMA, "teste", (("gerar", CARGA_INICIAL),))


@dataclass(frozen=True)
class Gerada:
    """O que uma geração deixou: o destino depois de cada passo e os resultados da API.

    Os destinos são só para leitura (podem estar no cache): copie antes de chamar a API.
    """

    roteiro: Path
    etapas: tuple[DestinoLocal, ...]
    resultados: tuple[Resultado, ...]

    @property
    def final(self) -> DestinoLocal:
        return self.etapas[-1]


def obter(geracao: Geracao, pasta_temporaria: Path, obter_spark, usar_cache: bool = True) -> Gerada:
    """Devolve a geração do cache ou a executa (e a guarda no cache, se `usar_cache`).

    `obter_spark` só é chamado quando a geração precisa rodar: com o cache cheio, os testes
    rodam sem abrir sessão no workspace.
    """
    roteiro = texto_do_roteiro(geracao.roteiro, geracao.sistemas)
    pasta = CACHE / f"{geracao.nome}-{_chave(geracao, roteiro)[:16]}"
    if usar_cache and (pasta / "resultados.json").exists():
        return _ler(pasta, geracao)

    # Com cache, o trabalho fica dentro do cache para o `os.replace` final não cruzar discos.
    base = CACHE if usar_cache else pasta_temporaria
    for tentativa in range(TENTATIVAS):
        trabalho = base / f".em-andamento-{geracao.nome}-{uuid.uuid4().hex[:8]}"
        trabalho.mkdir(parents=True)
        (trabalho / "roteiro.yaml").write_text(roteiro, encoding="utf-8")
        try:
            _executar(geracao, trabalho, obter_spark())
            break
        except BaseException as erro:
            shutil.rmtree(trabalho, ignore_errors=True)
            if tentativa + 1 == TENTATIVAS or "INVALID_CURSOR" not in str(erro):
                raise
    if not usar_cache:
        return _ler(trabalho, geracao)
    shutil.rmtree(pasta, ignore_errors=True)
    try:
        os.replace(trabalho, pasta)
    except OSError:  # outra sessão gravou a mesma chave ao mesmo tempo: as duas são iguais
        return _ler(trabalho, geracao)
    return _ler(pasta, geracao)


def _executar(geracao: Geracao, trabalho: Path, spark) -> None:
    caminho_roteiro = trabalho / "roteiro.yaml"
    destino = DestinoLocal(trabalho / "destino", AMBIENTE)
    resultados = []
    for indice, (passo, valor) in enumerate(geracao.passos):
        if passo == "gerar":
            r = gerar_carga_inicial(destino, escala=geracao.escala, ate=valor, spark=spark, roteiro=caminho_roteiro)
        elif passo == "tempo_real":
            r = tempo_real(destino, Ritmo(valor), spark=spark, roteiro=caminho_roteiro, dormir=lambda _: None)
        else:
            r = avancar_tempo(destino, valor, spark=spark, roteiro=caminho_roteiro)
        resultados.append({**asdict(r), "data_relogio": r.data_relogio.isoformat()})
        shutil.copytree(destino.raiz, trabalho / f"etapa-{indice}")
    shutil.rmtree(trabalho / "destino")
    # Gravado por último: a presença dele marca a geração como completa no cache.
    (trabalho / "resultados.json").write_text(json.dumps(resultados, ensure_ascii=False, indent=2), encoding="utf-8")


def _ler(pasta: Path, geracao: Geracao) -> Gerada:
    roteiro = pasta / "roteiro.yaml"
    resultados = json.loads((pasta / "resultados.json").read_text(encoding="utf-8"))
    return Gerada(
        roteiro=roteiro,
        etapas=tuple(DestinoLocal(pasta / f"etapa-{i}", AMBIENTE) for i in range(len(geracao.passos))),
        resultados=tuple(Resultado(**{**r, "data_relogio": date.fromisoformat(r["data_relogio"])}) for r in resultados),
    )


def _chave(geracao: Geracao, roteiro: str) -> str:
    """Hash do código do gerador (e das dependências travadas), do roteiro e da geração."""
    h = hashlib.sha256()
    pacote = RAIZ_GERADOR / "src" / "modelbricks_gerador"
    arquivos = sorted(p for p in pacote.rglob("*") if p.is_file() and "__pycache__" not in p.parts)
    for p in [*arquivos, RAIZ_GERADOR / "pyproject.toml", RAIZ_GERADOR / "uv.lock"]:
        if p.exists():
            h.update(p.relative_to(RAIZ_GERADOR).as_posix().encode())
            h.update(p.read_bytes())
    h.update(roteiro.encode())
    h.update(repr(geracao).encode())
    return h.hexdigest()


def roteiro_so_ibge():
    """O roteiro oficial com a carga reduzida ao IBGE: para testar onde um destino grava
    (Unity Catalog), sem pagar a geração dos sistemas."""
    return carregar_roteiro().model_copy(update={"carga": Carga(sistemas=["ibge"])})


# Leitura do que foi gravado (comum aos módulos de teste).


def arquivos(destino: DestinoLocal, sistema: str) -> dict[str, bytes]:
    """Arquivos da landing de um sistema: caminho do contrato (`<sistema>/<entidade>/...`) → conteúdo."""
    return {c: destino.ler(c) for c in destino.listar(sistema)}


def conteudo(destino: DestinoLocal) -> dict[str, bytes]:
    """Tudo o que o destino guarda nos Volumes do Bronze (landing de cada sistema e o relógio):
    caminho do contrato → conteúdo."""
    return {c: destino.ler(c) for c in destino.listar("")}


def arvore(destino: DestinoLocal) -> dict[str, bytes]:
    """Todos os arquivos sob a raiz do destino (landing, relógio e gabarito): caminho relativo → conteúdo."""
    return {p.relative_to(destino.raiz).as_posix(): p.read_bytes() for p in destino.raiz.rglob("*") if p.is_file()}


def gabarito(destino: DestinoLocal, sistema: str | None = None) -> dict[str, list[dict]]:
    """Tabelas do gabarito (todas as partes de cada uma). Com `sistema`, `mapa_chaves` e
    `defeitos` ficam só com as linhas dele (a carga de teste tem vários sistemas)."""
    pasta = destino.pasta_gabarito()
    tabelas = {
        p.name: [r for parte in sorted(p.glob("*.parquet")) for r in pq.read_table(parte).to_pylist()]
        for p in sorted(pasta.iterdir()) if p.is_dir()
    }
    if sistema is not None:
        for nome in ("mapa_chaves", "defeitos"):
            tabelas[nome] = [r for r in tabelas.get(nome, []) if r["sistema"] == sistema]
    return tabelas
