import json
import logging
import os
from datetime import datetime, timezone

import azure.functions as func
import pyodbc
from azure.storage.blob import BlobServiceClient

app = func.FunctionApp()

# Silencia logs HTTP do SDK.
logging.getLogger("azure").setLevel(logging.WARNING)

CONTAINER_NAME = "bronze"
FONTE = "itsm"
ESQUEMA = "itsm"

TABELAS = [
    "analista",
    "categoria",
    "chamado",
    "chamado_sla",
    "chamado_status_historico",
    "cliente_organizacao",
    "csat",
    "csat_avaliacao",
    "fila",
    "sla",
    "solicitante",
]


def montar_conexao_sql(sufixo: str = "") -> str:
    """sufixo="_DESTINO" usa o banco de destino; vazio usa o de origem."""
    return (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.environ['HOST' + sufixo]};"
        f"DATABASE={os.environ['DATABASE' + sufixo]};"
        f"UID={os.environ['USER' + sufixo]};"
        f"PWD={os.environ['PASSWORD' + sufixo]};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=60;"
    )


# Extração: origem -> Bronze (JSON particionado por data)
@app.timer_trigger(
    schedule="0 0 3 * * *",  # 03:00 UTC
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True,
)
def extrair_chamados(myTimer: func.TimerRequest) -> None:
    storage_connection_string = os.environ["AZURE_STORAGE_CONNECTION_STRING"]

    blob_service_client = BlobServiceClient.from_connection_string(
        storage_connection_string
    )

    agora = datetime.now(timezone.utc)
    ano = agora.strftime("%Y")
    mes = agora.strftime("%m")
    dia = agora.strftime("%d")
    timestamp = agora.strftime("%Y%m%dT%H%M%SZ")

    falhas = []
    ausentes = []

    try:
        with pyodbc.connect(montar_conexao_sql()) as conexao:
            cursor = conexao.cursor()

            for tabela in TABELAS:
                try:
                    cursor.execute(
                        """
                        SELECT TABLE_SCHEMA
                        FROM INFORMATION_SCHEMA.TABLES
                        WHERE TABLE_NAME = ?
                          AND TABLE_SCHEMA = ?
                        """,
                        tabela,
                        ESQUEMA,
                    )
                    resultado = cursor.fetchone()

                    if not resultado:
                        # Inexistente ou sem permissão de leitura.
                        cursor.execute(
                            """
                            SELECT TABLE_NAME
                            FROM INFORMATION_SCHEMA.TABLES
                            WHERE TABLE_SCHEMA = ?
                            ORDER BY TABLE_NAME
                            """,
                            ESQUEMA,
                        )
                        visiveis = [linha[0] for linha in cursor.fetchall()]
                        logging.warning(
                            "Tabela %s.%s não encontrada (ou sem permissão) na "
                            "origem. IGNORADA. Tabelas visíveis em %s: %s",
                            ESQUEMA,
                            tabela,
                            ESQUEMA,
                            visiveis,
                        )
                        ausentes.append(tabela)
                        continue

                    esquema = resultado[0]

                    cursor.execute(f"SELECT * FROM [{esquema}].[{tabela}]")
                    colunas = [coluna[0] for coluna in cursor.description]
                    linhas = cursor.fetchall()

                    dados_tabela = [dict(zip(colunas, linha)) for linha in linhas]

                    # default=str: datas, Decimal etc.
                    dados_json = json.dumps(
                        dados_tabela, ensure_ascii=False, default=str, indent=4
                    )

                    blob_path = (
                        f"{FONTE}/{tabela}/ano={ano}/mes={mes}/dia={dia}/"
                        f"{tabela}_{timestamp}.json"
                    )

                    blob_client = blob_service_client.get_blob_client(
                        container=CONTAINER_NAME, blob=blob_path
                    )
                    blob_client.upload_blob(dados_json, overwrite=True)

                    logging.info(
                        "SUCESSO: Tabela '%s' enviada. Registros: %d -> %s",
                        tabela,
                        len(dados_tabela),
                        blob_path,
                    )

                except Exception as erro_tabela:
                    logging.error(
                        "ERRO ao extrair a tabela '%s': %s", tabela, erro_tabela
                    )
                    falhas.append(tabela)

            cursor.close()

    except Exception:
        logging.exception("Erro geral durante a extração para o Data Lake.")
        raise

    # Falha explícita: evita carga com arquivos incompletos.
    if falhas:
        raise RuntimeError(f"Extração incompleta. Tabelas com erro: {falhas}")

    if ausentes:
        logging.warning("Tabelas ignoradas (ausentes na origem): %s", ausentes)

    logging.info("EXTRAÇÃO CONCLUÍDA COM SUCESSO.")


# Carga: Bronze -> destino (Azure SQL), respeitando as FKs
def obter_ultimo_json(container_client, tabela):
    prefixo = f"{FONTE}/{tabela}/"

    arquivos = [
        blob
        for blob in container_client.list_blobs(name_starts_with=prefixo)
        if blob.name.lower().endswith(".json")
    ]

    if not arquivos:
        raise FileNotFoundError(f"Nenhum JSON encontrado para a tabela {tabela}")

    ultimo = max(arquivos, key=lambda arquivo: arquivo.last_modified)

    blob_client = container_client.get_blob_client(ultimo.name)
    conteudo = blob_client.download_blob().readall()
    dados = json.loads(conteudo.decode("utf-8-sig"))

    if not isinstance(dados, list):
        raise ValueError(f"O arquivo da tabela {tabela} não contém uma lista JSON.")

    if not all(isinstance(registro, dict) for registro in dados):
        raise ValueError(f"O JSON da tabela {tabela} contém registros inválidos.")

    return dados, ultimo.name


def obter_colunas(cursor, tabela):
    cursor.execute(
        """
        SELECT c.name, c.is_identity
        FROM sys.columns c
        JOIN sys.tables t ON c.object_id = t.object_id
        JOIN sys.schemas s ON t.schema_id = s.schema_id
        WHERE s.name = ?
          AND t.name = ?
        ORDER BY c.column_id
        """,
        ESQUEMA,
        tabela,
    )
    return {linha[0]: bool(linha[1]) for linha in cursor.fetchall()}


def calcular_ordem_carga(cursor, tabelas):
    """Pais antes dos filhos, conforme as FKs."""
    cursor.execute(
        """
        SELECT
            tf.name AS filho,
            tp.name AS pai
        FROM sys.foreign_keys fk
        JOIN sys.tables tf ON fk.parent_object_id = tf.object_id
        JOIN sys.schemas sf ON tf.schema_id = sf.schema_id
        JOIN sys.tables tp ON fk.referenced_object_id = tp.object_id
        JOIN sys.schemas sp ON tp.schema_id = sp.schema_id
        WHERE sf.name = ?
          AND sp.name = ?
        """,
        ESQUEMA,
        ESQUEMA,
    )

    conjunto = set(tabelas)
    pais_de = {tabela: set() for tabela in tabelas}

    for filho, pai in cursor.fetchall():
        # Ignora FKs externas à lista e auto-referências.
        if filho in conjunto and pai in conjunto and filho != pai:
            pais_de[filho].add(pai)

    ordem = []
    restantes = dict(pais_de)

    while restantes:
        prontas = sorted(t for t, pais in restantes.items() if not (pais - set(ordem)))

        if not prontas:
            raise ValueError(
                f"Dependência circular entre as tabelas: {sorted(restantes)}"
            )

        for tabela in prontas:
            ordem.append(tabela)
            del restantes[tabela]

    return ordem


@app.timer_trigger(
    schedule="0 0 4 * * *",  # 04:00 UTC, após a extração
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True,
)
def carregar_bronze_para_sql(myTimer: func.TimerRequest) -> None:
    storage_connection_string = os.environ["AZURE_STORAGE_CONNECTION_STRING"]

    try:
        blob_service_client = BlobServiceClient.from_connection_string(
            storage_connection_string
        )
        container_client = blob_service_client.get_container_client(CONTAINER_NAME)

        # Lê tudo antes de alterar o SQL.
        dados_tabelas = {}

        for tabela in TABELAS:
            try:
                dados, caminho = obter_ultimo_json(container_client, tabela)
            except FileNotFoundError:
                logging.warning(
                    "Sem JSON no bronze para '%s'. Tabela IGNORADA na carga "
                    "(os dados dela no destino não serão alterados).",
                    tabela,
                )
                continue

            dados_tabelas[tabela] = dados
            logging.info(
                "Arquivo selecionado: %s | Registros: %d", caminho, len(dados)
            )

        tabelas_ativas = [t for t in TABELAS if t in dados_tabelas]

        if not tabelas_ativas:
            raise FileNotFoundError("Nenhum JSON encontrado no bronze.")

        with pyodbc.connect(montar_conexao_sql("_DESTINO")) as conexao:
            conexao.autocommit = False
            cursor = conexao.cursor()
            cursor.fast_executemany = True

            ordem_carga = calcular_ordem_carga(cursor, tabelas_ativas)
            ordem_exclusao = list(reversed(ordem_carga))
            logging.info("Ordem de carga: %s", ordem_carga)

            # Valida colunas antes de apagar dados.
            metadados = {}

            for tabela in ordem_carga:
                colunas_banco = obter_colunas(cursor, tabela)

                if not colunas_banco:
                    raise ValueError(f"Tabela {ESQUEMA}.{tabela} não encontrada.")

                registros = dados_tabelas[tabela]

                if registros:
                    colunas_json = list(registros[0].keys())

                    if not all(
                        set(registro.keys()) == set(colunas_json)
                        for registro in registros
                    ):
                        raise ValueError(
                            f"Registros com colunas diferentes em {tabela}."
                        )

                    colunas_invalidas = set(colunas_json) - set(colunas_banco)

                    if colunas_invalidas:
                        raise ValueError(
                            f"Colunas inexistentes em {tabela}: {colunas_invalidas}"
                        )

                    metadados[tabela] = (colunas_json, colunas_banco)

            # Filhos primeiro.
            for tabela in ordem_exclusao:
                cursor.execute(f"DELETE FROM [{ESQUEMA}].[{tabela}]")
                logging.info("Dados antigos removidos: %s.%s", ESQUEMA, tabela)

            for tabela in ordem_carga:
                registros = dados_tabelas[tabela]

                if not registros:
                    logging.info("Tabela %s sem registros no JSON.", tabela)
                    continue

                colunas_json, colunas_banco = metadados[tabela]

                nomes_colunas = ", ".join(f"[{coluna}]" for coluna in colunas_json)
                parametros = ", ".join("?" for _ in colunas_json)

                comando = (
                    f"INSERT INTO [{ESQUEMA}].[{tabela}] "
                    f"({nomes_colunas}) VALUES ({parametros})"
                )

                possui_identity = any(colunas_banco[c] for c in colunas_json)

                if possui_identity:
                    cursor.execute(f"SET IDENTITY_INSERT [{ESQUEMA}].[{tabela}] ON")

                try:
                    valores = [
                        tuple(registro[coluna] for coluna in colunas_json)
                        for registro in registros
                    ]
                    cursor.executemany(comando, valores)
                finally:
                    if possui_identity:
                        cursor.execute(
                            f"SET IDENTITY_INSERT [{ESQUEMA}].[{tabela}] OFF"
                        )

                logging.info(
                    "SUCESSO: %s recebeu %d registros.", tabela, len(registros)
                )

            # Commit único: falha não altera o destino.
            conexao.commit()
            logging.info("CARGA CONCLUÍDA COM SUCESSO.")

            cursor.execute("SELECT @@SERVERNAME, DB_NAME()")
            servidor, banco = cursor.fetchone()
            logging.info("DESTINO DA CARGA: servidor=%s | banco=%s", servidor, banco)

            for tabela in ordem_carga:
                cursor.execute(f"SELECT COUNT(*) FROM [{ESQUEMA}].[{tabela}]")
                logging.info(
                    "CONTAGEM NO DESTINO: %s.%s = %d",
                    ESQUEMA,
                    tabela,
                    cursor.fetchone()[0],
                )

            cursor.close()

    except Exception as erro:
        logging.exception("ERRO DURANTE A CARGA DO DATA LAKE PARA O SQL: %s", erro)
        raise
