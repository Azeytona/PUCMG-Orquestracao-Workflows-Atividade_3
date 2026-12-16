"""Persistência de auditoria em Postgres.

Resumo: cria o esquema e grava, por data de referência, os dados coletados
por município (identificado por município e UF), o status da coleta e a
decisão de cada apólice. Como o banco é compartilhado, qualquer worker lê
os mesmos resultados. Reexecuções do mesmo dia substituem os registros anteriores.
"""
from sqlalchemy import create_engine, text

from prefect.blocks.system import Secret

DDL = [
    """CREATE TABLE IF NOT EXISTS execucao_coleta (
        data_ref DATE PRIMARY KEY,
        status TEXT NOT NULL,
        total_municipios INT NOT NULL,
        falhas INT NOT NULL,
        atualizado_em TIMESTAMPTZ NOT NULL DEFAULT now())""",
    """CREATE TABLE IF NOT EXISTS coleta_municipio (
        data_ref DATE NOT NULL,
        municipio TEXT NOT NULL,
        uf TEXT NOT NULL,
        status TEXT NOT NULL,
        chuva_30d_mm NUMERIC(8,2),
        chuva_prevista_7d_mm NUMERIC(8,2),
        temp_open_meteo NUMERIC(5,2),
        temp_owm NUMERIC(5,2),
        suspeito BOOLEAN NOT NULL DEFAULT FALSE,
        erro TEXT,
        PRIMARY KEY (data_ref, municipio, uf))""",
    """CREATE TABLE IF NOT EXISTS decisao_apolice (
        data_ref DATE NOT NULL,
        apolice TEXT NOT NULL,
        municipio TEXT NOT NULL,
        decisao TEXT NOT NULL,
        valor_indenizacao NUMERIC(14,2),
        motivo TEXT,
        PRIMARY KEY (data_ref, apolice))""",
]


def get_engine():
    url = Secret.load("pipeline-db-url").get()
    return create_engine(url, pool_pre_ping=True)


def criar_schema(engine) -> None:
    with engine.begin() as conn:
        for ddl in DDL:
            conn.execute(text(ddl))


def gravar_coleta(engine, ref, linhas: list[dict]) -> None:
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM coleta_municipio WHERE data_ref = :d"), {"d": ref})
        if linhas:
            conn.execute(
                text("""INSERT INTO coleta_municipio
                    (data_ref, municipio, uf, status, chuva_30d_mm, chuva_prevista_7d_mm,
                     temp_open_meteo, temp_owm, suspeito, erro)
                    VALUES (:data_ref, :municipio, :uf, :status, :chuva_30d_mm,
                     :chuva_prevista_7d_mm, :temp_open_meteo, :temp_owm, :suspeito, :erro)"""),
                [{**linha, "data_ref": ref} for linha in linhas],
            )


def gravar_execucao(engine, ref, status: str, total: int, falhas: int) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("""INSERT INTO execucao_coleta (data_ref, status, total_municipios, falhas)
                VALUES (:d, :s, :t, :f)
                ON CONFLICT (data_ref) DO UPDATE SET status = EXCLUDED.status,
                    total_municipios = EXCLUDED.total_municipios,
                    falhas = EXCLUDED.falhas, atualizado_em = now()"""),
            {"d": ref, "s": status, "t": total, "f": falhas},
        )


def ler_status_execucao(engine, ref) -> str | None:
    with engine.connect() as conn:
        return conn.execute(
            text("SELECT status FROM execucao_coleta WHERE data_ref = :d"), {"d": ref}
        ).scalar_one_or_none()


def ler_coleta(engine, ref) -> dict[tuple[str, str], dict]:
    """Retorna a coleta do dia indexada por (município, UF)."""
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT * FROM coleta_municipio WHERE data_ref = :d"), {"d": ref}
        ).mappings().all()
    return {(r["municipio"], r["uf"]): dict(r) for r in rows}


def gravar_decisoes(engine, ref, decisoes: list) -> None:
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM decisao_apolice WHERE data_ref = :d"), {"d": ref})
        if decisoes:
            conn.execute(
                text("""INSERT INTO decisao_apolice
                    (data_ref, apolice, municipio, decisao, valor_indenizacao, motivo)
                    VALUES (:data_ref, :apolice, :municipio, :decisao, :valor, :motivo)"""),
                [{"data_ref": ref, "apolice": d.apolice, "municipio": d.municipio,
                  "decisao": d.decisao, "valor": d.valor, "motivo": d.motivo}
                 for d in decisoes],
            )