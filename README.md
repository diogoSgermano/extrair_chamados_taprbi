# Pipeline de Dados ITSM com Azure

Projeto desenvolvido na disciplina de Tópicos Avançados em Programação I, no 6º semestre do curso de Bacharelado em Engenharia de Software da Univille. O objetivo da disciplina foi aprender a usar os serviços da Azure, como Functions, banco de dados, servidor de banco de dados e Data Lake.

## Sobre o projeto

O projeto extrai dados de chamados de um banco genérico, grava os dados em JSON em um Data Lake seguindo a arquitetura medalhão, carrega esses dados em um banco Azure SQL pessoal e exibe os resultados em um dashboard no Power BI.

## Arquitetura

![Desenho da arquitetura](arquitetura_do_projeto_desenho.png)
O fluxo possui quatro partes:

1. **Origem dos dados:** banco de dados genérico com as tabelas do ITSM.
2. **Ingestão:** Azure Functions executam a extração e a carga.
3. **Armazenamento:** Data Lake (camada bronze) e Azure SQL Database.
4. **Visualização:** dashboard no Power BI conectado ao Azure SQL.

## Tecnologias

| Uso | Ferramenta |
| --- | --- |
| Linguagens | Python e SQL (Azure SQL) |
| Ingestão | Azure Functions |
| Armazenamento | Azure Data Lake e Azure SQL Database |
| Dashboard | Power BI |
| Edição de código | VS Code |
| Versionamento | GitHub |

## Como funciona

O código está no arquivo `function_app.py` e possui duas Functions com gatilho por horário.

### 1. Extração (origem para Data Lake)

A função `extrair_chamados` roda todos os dias às 03:00 UTC. Ela lê cada tabela do esquema `itsm` no banco de origem e salva um arquivo JSON no container `bronze` do Data Lake. Os arquivos são particionados por data:

```
itsm/<tabela>/ano=AAAA/mes=MM/dia=DD/<tabela>_<timestamp>.json
```

![Data Lake - Arquitetura medalhão](data_lake.png)
Tabelas extraídas: `analista`, `categoria`, `chamado`, `chamado_sla`, `chamado_status_historico`, `cliente_organizacao`, `csat`, `csat_avaliacao`, `fila`, `sla` e `solicitante`.

Se alguma tabela falhar, a função termina com erro para evitar uma carga com arquivos incompletos.

### 2. Carga (Data Lake para Azure SQL)

A função `carregar_bronze_para_sql` roda todos os dias às 04:00 UTC, depois da extração. Ela segue estes passos:

1. Busca o JSON mais recente de cada tabela no container `bronze`.
2. Calcula a ordem de carga conforme as chaves estrangeiras, com as tabelas pai antes das filhas.
3. Valida as colunas do JSON contra as colunas do banco.
4. Apaga os dados antigos (filhas primeiro) e insere os novos.
5. Confirma tudo em um único commit. Se algo falhar, o destino não é alterado.

### 3. Visualização (Power BI)

O Power BI se conecta ao Azure SQL e exibe o dashboard de chamados, com total de chamados, chamados abertos, tempo médio de resolução, percentual de cumprimento de SLA, CSAT médio, chamados por mês, por analista, por categoria e por prioridade.

![Dashboard ITSM](dashboard-chamados.png)
## Configuração

As credenciais ficam em variáveis de ambiente da Function App. Elas não devem ser gravadas no código.

| Variável | Descrição |
| --- | --- |
| `HOST`, `DATABASE`, `USER`, `PASSWORD` | Conexão com o banco de origem |
| `HOST_DESTINO`, `DATABASE_DESTINO`, `USER_DESTINO`, `PASSWORD_DESTINO` | Conexão com o Azure SQL de destino |
| `AZURE_STORAGE_CONNECTION_STRING` | Conexão com a conta de armazenamento do Data Lake |

## Como executar

1. Clone o repositório.
2. Crie um ambiente virtual e instale as dependências: `azure-functions`, `azure-storage-blob` e `pyodbc`.
3. Instale o ODBC Driver 18 for SQL Server.
4. Configure as variáveis de ambiente no arquivo `local.settings.json` ou na Function App.
5. Execute localmente com o Azure Functions Core Tools (`func start`) ou publique na Azure.

## Estrutura do repositório

```
.
├── function_app.py
└── README.md
```