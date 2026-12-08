"""Job `tempo_real`: um dia simulado com o *Núcleo* entregue em arquivos de um minuto, liberados
ao longo do tempo real.

A maior parte dos testes não abre sessão no workspace: usa sistemas falsos (um que entrega de
uma vez, `falso_a`, e um de tempo real, `falso_rt`) e um relógio real falso, que só anda quando
o job "dorme". Eles cobrem o ritmo da liberação, a retomada depois de uma queda e a proteção
contra misturar o `tempo_real` e o `avancar_tempo` no mesmo dia.

Os testes com Spark usam a geração `nucleo_tempo_real` (o dia 01/01/2026 entregue pelo
`tempo_real`) e comparam com o mesmo dia da `principal`, entregue pelo `avancar_tempo`: as
linhas têm de ser as mesmas, só divididas em outros arquivos.
"""

import io
import re
from collections import defaultdict
from datetime import date, datetime, time, timedelta

import geracoes
import pyarrow.parquet as pq
import pytest
from falsos import CARGA, SPARK_FALSO, projecao_falsa

from modelbricks_gerador import (
    DestinoLocal,
    EntregaDivergente,
    Ritmo,
    api,
    avancar_tempo,
    carregar_roteiro,
    gerar_carga_inicial,
    tempo_real,
)
from modelbricks_gerador.escritor import Arquivo, caminho_landing
from modelbricks_gerador.relogio import ler_relogio
from modelbricks_gerador.roteiro import Carga
from modelbricks_gerador.sistemas import PROJECOES
from modelbricks_gerador.sistemas.base import Entrega, Lote

DIA = CARGA + timedelta(days=1)  # o dia que o tempo_real entrega
SISTEMA_RT = "falso_rt"
# Mudanças do sistema de tempo real em cada dia: entidade e hora simulada.
MUDANCAS = (
    ("itens", time(7, 30)),  # antes da faixa: sai no início
    ("itens", time(9, 0)),
    ("pedidos", time(9, 0)),  # mesma janela, outra entidade: sai junto
    ("itens", time(10, 15)),
    ("itens", time(19, 0)),  # depois da faixa: sai no fim
)


def projecao_tempo_real(contexto, inicio: date, fim: date) -> Entrega:
    """Sistema falso de tempo real: no `tempo_real`, um arquivo por mudança (janela de um
    minuto, com a hora no nome); fora dele, um arquivo por entidade e dia, com as mesmas linhas."""
    lotes = []
    for dia in (inicio + timedelta(days=i) for i in range((fim - inicio).days + 1)):
        if contexto.tempo_real:
            for entidade, hora in MUDANCAS:
                caminho = caminho_landing(SISTEMA_RT, entidade, dia, "json", hora.hour * 100 + hora.minute)
                instante = datetime.combine(dia, hora) + timedelta(minutes=1)
                lotes.append(Lote(SISTEMA_RT, entidade, dia, "json", 1, Arquivo(caminho, _linha(dia, hora)), instante))
        else:
            for entidade in ("itens", "pedidos"):
                conteudo = b"".join(_linha(dia, hora) for e, hora in MUDANCAS if e == entidade)
                caminho = caminho_landing(SISTEMA_RT, entidade, dia, "json")
                lotes.append(Lote(SISTEMA_RT, entidade, dia, "json", conteudo.count(b"\n"), Arquivo(caminho, conteudo)))
    return Entrega(lotes=lotes)


def _linha(dia: date, hora: time) -> bytes:
    return f'{{"dia": "{dia}", "hora": "{hora:%H:%M}"}}\n'.encode()


class RelogioFalso:
    """Relógio real falso: só anda quando o job dorme."""

    def __init__(self):
        self.agora = 0.0
        self.dormidas: list[float] = []

    def dormir(self, segundos: float) -> None:
        self.dormidas.append(segundos)
        self.agora += segundos

    def cronometro(self) -> float:
        return self.agora


class DestinoObservado(DestinoLocal):
    """Destino local que anota quando (no relógio falso) cada arquivo chegou e, se pedido, cai
    depois de gravar `cair_apos` arquivos do sistema de tempo real."""

    def __init__(self, raiz, relogio: RelogioFalso, cair_apos: int | None = None):
        super().__init__(raiz, "t1")
        self.relogio = relogio
        self.cair_apos = cair_apos
        self.chegadas: dict[str, float] = {}

    def gravar_arquivos(self, arquivos):
        for arquivo in arquivos:
            if arquivo.caminho.startswith(SISTEMA_RT + "/") and self.cair_apos is not None:
                if self.cair_apos == 0:
                    raise OSError("queda simulada")
                self.cair_apos -= 1
            super().gravar_arquivos([arquivo])
            self.chegadas.setdefault(arquivo.caminho, self.relogio.agora)


@pytest.fixture
def roteiro(monkeypatch, mundo_vazio):
    monkeypatch.setitem(PROJECOES, "falso_a", projecao_falsa("falso_a"))
    monkeypatch.setitem(PROJECOES, SISTEMA_RT, projecao_tempo_real)
    monkeypatch.setattr(api, "SISTEMAS_TEMPO_REAL", (SISTEMA_RT,))  # a conferência do avancar_tempo
    return carregar_roteiro().model_copy(update={"carga": Carga(sistemas=["falso_a", SISTEMA_RT])})


def _preparado(raiz, roteiro, relogio: RelogioFalso, cair_apos: int | None = None) -> DestinoObservado:
    """Destino com a carga inicial feita; a queda (`cair_apos`) só conta os arquivos de depois dela."""
    destino = DestinoObservado(raiz, relogio)
    gerar_carga_inicial(destino, ate=CARGA, spark=SPARK_FALSO, roteiro=roteiro)
    destino.chegadas.clear()
    destino.cair_apos = cair_apos
    return destino


RITMO_PADRAO = Ritmo(10, 8, 18)


def _tempo_real(destino, roteiro, relogio: RelogioFalso, ritmo: Ritmo = RITMO_PADRAO):
    return tempo_real(
        destino, ritmo, sistemas=(SISTEMA_RT,), spark=SPARK_FALSO, roteiro=roteiro,
        dormir=relogio.dormir, cronometro=relogio.cronometro,
    )


def _arquivos_rt(hora: str, entidade: str = "itens") -> str:
    return f"{SISTEMA_RT}/{entidade}/{DIA}/{entidade}_{DIA:%Y%m%d}_{hora}.json"


def _conteudo(destino: DestinoLocal) -> dict[str, bytes]:
    return {p.relative_to(destino.raiz).as_posix(): p.read_bytes() for p in destino.raiz.rglob("*") if p.is_file()}


# --- ritmo ----------------------------------------------------------------------------------


def test_tempo_real_libera_cada_arquivo_no_seu_minuto_e_so_entao_avanca_o_relogio(tmp_path, roteiro):
    relogio = RelogioFalso()
    destino = _preparado(tmp_path / "d", roteiro, relogio)

    resultado = _tempo_real(destino, roteiro, relogio)

    # 10 minutos simulados por minuto real: 1 minuto simulado = 6 segundos reais, contados das 8h.
    assert destino.chegadas == {
        f"falso_a/itens/{DIA}/itens_{DIA:%Y%m%d}_0001.json": 0,  # sistema comum: de uma vez, no início
        _arquivos_rt("0730"): 0,  # disponível às 07:31, antes da faixa
        _arquivos_rt("0900"): 61 * 6,  # disponível às 09:01
        _arquivos_rt("0900", "pedidos"): 61 * 6,
        _arquivos_rt("1015"): 136 * 6,
        _arquivos_rt("1900"): 600 * 6,  # depois da faixa: no fim (18h)
        f"_controle/relogio/{DIA}.json": 600 * 6,  # o relógio só avança no fim
    }
    assert (resultado.data_relogio, resultado.gerou, resultado.arquivos) == (DIA, True, 6)
    assert ler_relogio(destino).data_simulada == DIA


def test_velocidade_e_faixa_mudam_so_o_ritmo_nao_os_arquivos(tmp_path, roteiro):
    lento, rapido = RelogioFalso(), RelogioFalso()
    destino_lento = _preparado(tmp_path / "lento", roteiro, lento)
    destino_rapido = _preparado(tmp_path / "rapido", roteiro, rapido)

    _tempo_real(destino_lento, roteiro, lento, Ritmo(1, 8, 18))
    _tempo_real(destino_rapido, roteiro, rapido, Ritmo(60, 9, 10))

    assert lento.agora == 600 * 60  # 1 para 1: dez horas reais
    assert destino_rapido.chegadas[_arquivos_rt("1015")] == 60  # depois da faixa de 9h às 10h
    assert rapido.agora == 60
    assert _conteudo(destino_lento) == _conteudo(destino_rapido)


def test_ritmo_rejeita_parametros_invalidos():
    with pytest.raises(ValueError, match="velocidade"):
        Ritmo(0)
    with pytest.raises(ValueError, match="hora_inicio < hora_fim"):
        Ritmo(10, 18, 8)
    with pytest.raises(ValueError, match="hora_fim <= 24"):
        Ritmo(10, 8, 25)


# --- queda e retomada -----------------------------------------------------------------------


def test_queda_no_meio_nao_avanca_o_relogio_e_a_nova_tentativa_termina_sem_esperar_de_novo(tmp_path, roteiro):
    referencia_relogio = RelogioFalso()
    referencia = _preparado(tmp_path / "referencia", roteiro, referencia_relogio)
    _tempo_real(referencia, roteiro, referencia_relogio)

    relogio = RelogioFalso()
    destino = _preparado(tmp_path / "d", roteiro, relogio, cair_apos=2)  # cai no meio da janela das 09:01
    with pytest.raises(OSError, match="queda simulada"):
        _tempo_real(destino, roteiro, relogio)
    assert ler_relogio(destino).data_simulada == CARGA

    destino.cair_apos, destino.chegadas, de_novo = None, {}, RelogioFalso()
    destino.relogio = de_novo
    _tempo_real(destino, roteiro, de_novo)

    # Continua da janela das 09:01, a primeira com arquivo faltando: nada espera antes dela.
    assert destino.chegadas[_arquivos_rt("0900", "pedidos")] == 0
    assert destino.chegadas[_arquivos_rt("1015")] == (136 - 61) * 6
    assert _conteudo(destino) == _conteudo(referencia)


def test_avancar_tempo_recusa_o_dia_que_o_tempo_real_comecou(tmp_path, roteiro):
    relogio = RelogioFalso()
    destino = _preparado(tmp_path / "d", roteiro, relogio, cair_apos=1)
    with pytest.raises(OSError):
        _tempo_real(destino, roteiro, relogio)
    destino.cair_apos = None

    with pytest.raises(EntregaDivergente, match="tempo_real"):
        avancar_tempo(destino, 1, spark=SPARK_FALSO, roteiro=roteiro)
    assert not [c for c in _conteudo(destino) if f"/{SISTEMA_RT}/" in c and f"/{DIA}/" in c and c.endswith("_0001.json")]


def test_tempo_real_recusa_o_dia_que_o_avancar_tempo_comecou(tmp_path, roteiro):
    relogio = RelogioFalso()
    destino = _preparado(tmp_path / "d", roteiro, relogio)
    # O avancar_tempo caiu depois de gravar o lote diário de uma entidade do sistema de tempo real.
    destino.gravar_arquivos([Arquivo(caminho_landing(SISTEMA_RT, "itens", DIA, "json"), b"{}\n")])

    with pytest.raises(EntregaDivergente, match="avancar_tempo"):
        _tempo_real(destino, roteiro, relogio)
    assert not any(c.startswith(f"{SISTEMA_RT}/") and not c.endswith("_0001.json") for c in destino.chegadas)
    assert ler_relogio(destino).data_simulada == CARGA


def test_avancar_tempo_continua_igual_quando_nenhum_job_comecou_o_dia(tmp_path, roteiro):
    relogio = RelogioFalso()
    destino = _preparado(tmp_path / "d", roteiro, relogio)

    resultado = avancar_tempo(destino, 2, spark=SPARK_FALSO, roteiro=roteiro)

    assert resultado.arquivos == 2 * 3  # falso_a e as duas entidades do falso_rt, um arquivo por dia
    assert relogio.dormidas == []


# --- job ------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("argumentos", "mensagem"),
    [
        (["--velocidade", "0"], "velocidade deve ser positiva"),
        (["--velocidade", "rápido"], "use um número"),
        (["--hora-inicio", "18", "--hora-fim", "8"], "hora_inicio < hora_fim"),
        (["--hora-fim", "25"], "hora_fim <= 24"),
    ],
)
def test_job_rejeita_parametros_invalidos_antes_de_abrir_sessao(argumentos, mensagem, capsys):
    from modelbricks_gerador import cli

    with pytest.raises(SystemExit):
        cli.tempo_real(["--ambiente", "dev", *argumentos])

    assert mensagem in capsys.readouterr().err


def test_tempo_real_sem_carga_inicial_falha_com_orientacao(destino):
    with pytest.raises(RuntimeError, match="gerar_carga_inicial antes de tempo_real"):
        tempo_real(destino)


# --- Núcleo de verdade (Spark) --------------------------------------------------------------

DIA_NUCLEO = date(2026, 1, 1)
ARQUIVO_MINUTO = re.compile(r"nucleo/([a-z_]+)/2026-01-01/\1_20260101_(\d{2})(\d{2})\.parquet")


def _linhas_do_dia(destino: DestinoLocal) -> dict[str, list[dict]]:
    linhas = defaultdict(list)
    for caminho, conteudo in geracoes.arquivos(destino, "nucleo").items():
        if f"/{DIA_NUCLEO}/" in caminho:
            linhas[caminho.split("/")[1]] += pq.read_table(io.BytesIO(conteudo)).to_pylist()
    return linhas


def _ordenadas(linhas: list[dict]) -> list:
    return sorted(linhas, key=lambda r: sorted((k, str(v)) for k, v in r.items()))


def test_nucleo_em_tempo_real_entrega_as_mesmas_linhas_do_lote_diario(nucleo_tempo_real, principal):
    tempo_real_, diario = _linhas_do_dia(nucleo_tempo_real.final), _linhas_do_dia(principal.final)

    assert nucleo_tempo_real.resultados[-1].data_relogio == DIA_NUCLEO
    assert tempo_real_.keys() == diario.keys() and diario
    for entidade in diario:
        assert _ordenadas(tempo_real_[entidade]) == _ordenadas(diario[entidade]), entidade


def test_nucleo_em_tempo_real_tem_um_arquivo_por_entidade_e_minuto(nucleo_tempo_real):
    arquivos = {c: v for c, v in geracoes.arquivos(nucleo_tempo_real.final, "nucleo").items() if f"/{DIA_NUCLEO}/" in c}

    # Na escala 0,05, o 01/01/2026 do Núcleo tem só alguns títulos (4 linhas, em 4 minutos): o
    # que importa é o dia chegar em vários arquivos, e não num só, como no lote diário.
    assert len(arquivos) > 1, "o dia chega em vários arquivos de minuto"
    for caminho, conteudo in arquivos.items():
        casamento = ARQUIVO_MINUTO.fullmatch(caminho)
        assert casamento, caminho
        hora, minuto = int(casamento[2]), int(casamento[3])
        for linha in pq.read_table(io.BytesIO(conteudo)).to_pylist():
            mudanca = linha["updated_at"].replace(tzinfo=None)
            if mudanca.date() == DIA_NUCLEO:  # as atrasadas chegam depois do instante da mudança
                assert (mudanca.hour, mudanca.minute) == (hora, minuto), caminho


def test_defeitos_do_nucleo_em_tempo_real_apontam_para_os_arquivos_de_minuto(nucleo_tempo_real):
    destino = nucleo_tempo_real.final
    arquivos = set(geracoes.arquivos(destino, "nucleo"))
    do_dia = [r for r in geracoes.gabarito(destino, "nucleo")["defeitos"] if r["data_entrega"] == DIA_NUCLEO]

    assert all(r["arquivo"] in arquivos and ARQUIVO_MINUTO.fullmatch(r["arquivo"]) for r in do_dia)
