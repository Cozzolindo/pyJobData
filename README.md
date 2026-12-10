# pyJobData

Pipeline ELT que coleta vagas de TI remotas da API pública do [Remotive](https://remotive.com/api/remote-jobs) e as organiza em uma arquitetura medalhão (bronze → silver → gold), usando PySpark e Delta Lake.

> Projeto de portfólio/estudo. Status atual: **bronze** e **silver** implementados. **Gold**, Docker e orquestração com Airflow ainda não existem.

## Arquitetura

```
API Remotive ──► ingestion/extract_remote.py ──► data/bronze/remotive/ingestion_date=YYYY-MM-DD/*.json
                                                          │
                                                          ▼
                                       transformations/silver_jobs.py (PySpark)
                                                          │
                                                          ▼
                                              data/silver/jobs/  (tabela Delta)
```

| Camada | O que contém | Como é gravada |
|---|---|---|
| **Bronze** | Resposta completa da API, sem alterações, mais metadados da coleta (`source`, `ingested_at`, `http_status`, `record_count`, `payload_hash`). | Um arquivo JSON por coleta. Se o conteúdo for idêntico ao da última coleta do dia, nada é gravado. |
| **Silver** | Uma linha por vaga `(source, job_id)`, com tipos corrigidos e textos limpos. A descrição da vaga fica só na bronze. | `MERGE` em tabela Delta. Rodar duas vezes com os mesmos dados não duplica nada. |
| **Gold** | Ainda não implementada. | — |

A tabela silver também guarda `first_seen_at`, `last_seen_at` e `last_updated_at`, o que permite saber por quanto tempo cada vaga ficou publicada e quando ela mudou.

## Estrutura do projeto

```
functions/
  config.py            caminhos das camadas e fuso horário
  utils.py             hash, nomes de arquivo, escrita atômica, sessão HTTP com retry e timeout
  spark.py             cria a SparkSession com Delta Lake
ingestion/
  extract_remote.py    camada bronze: busca na API e grava o JSON
transformations/
  silver_jobs.py       camada silver: lê o bronze, limpa, valida e faz o MERGE
tests/                 testes com pytest (os da silver sobem um Spark local)
data/                  dados gerados (ignorado pelo git)
```

## Pré-requisitos

- Python 3.10 ou superior
- Java 17 ou superior, exigido pelo Spark (`java -version` para conferir)

No Ubuntu/WSL:

```bash
sudo apt update && sudo apt install -y openjdk-17-jdk
```

## Instalação

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Ative o ambiente virtual (`source .venv/bin/activate`) em todo terminal novo. Sem isso, o `python` usado não terá as dependências e você verá erros como `ModuleNotFoundError: No module named 'delta'`. Se preferir não ativar, use `.venv/bin/python` no lugar de `python`.

## Como executar

Rode sempre a partir da raiz do projeto e use `python -m`, para que os imports de `functions.*` funcionem.

**1. Bronze: coletar vagas da API**

```bash
python -m ingestion.extract_remote
```

Cria `data/bronze/remotive/ingestion_date=<hoje>/remotive_<timestamp>.json` e o arquivo `_last_hash`. Rodando de novo sem que a API tenha mudado, o log informa que o conteúdo não mudou e nenhum arquivo novo é criado.

**2. Silver: transformar em tabela Delta**

```bash
python -m transformations.silver_jobs --date 2026-10-21   # processa uma data
python -m transformations.silver_jobs                      # processa todo o bronze
```

Rode a bronze antes, pois a silver precisa de arquivos para ler. Na primeira execução o Spark baixa os jars do Delta, o que leva um ou dois minutos. O resultado fica em `data/silver/jobs/`, e o log final informa quantas vagas foram processadas.

**3. Consultar o resultado**

```bash
python - <<'EOF'
from functions.spark import get_spark
from functions.config import silver_path

spark = get_spark("inspect")
df = spark.read.format("delta").load(str(silver_path("jobs")))
df.printSchema()
df.select("job_id", "title", "company_name", "category", "first_seen_at", "last_seen_at").show(10, truncate=False)
spark.stop()
EOF
```

## Testes

```bash
pytest -q                      # todos (os testes de Spark levam cerca de 1 minuto)
pytest -q -m "not spark"       # só os rápidos, sem Spark
```

Sem Java instalado, os testes de Spark são pulados automaticamente.

## Configuração

| Variável | Padrão | Função |
|---|---|---|
| `PYJOBDATA_DATA_DIR` | `<projeto>/data` | Pasta raiz onde bronze e silver são gravadas. |

## Decisões de projeto

- **Pastas `ingestion_date=AAAA-MM-DD`**: o Spark reconhece esse formato como partição e cria a coluna `ingestion_date` sozinho.
- **Nomes de arquivo sem `:`**: o Spark/Hadoop não aceita dois-pontos em caminhos.
- **`_last_hash` com `_` no início**: o Spark ignora arquivos que começam com `_`, então ele não é lido como dado.
- **Escrita atômica**: os arquivos são gravados em `.tmp` e depois renomeados. Uma falha no meio não deixa arquivo pela metade.
- **Relógio lido uma vez por coleta**: a data da pasta e o horário do arquivo sempre concordam, mesmo perto da meia-noite.
- **Salário guardado como texto** (`salary_raw`): o formato da API é livre (por exemplo `"$35,3k- $52k"`), então a interpretação fica para a camada gold.
- **Datas da API tratadas como UTC**: o Remotive envia `publication_date` sem fuso horário e o código assume UTC. Isso ainda não foi confirmado.

## Próximos passos

1. `Dockerfile` e `docker-compose.yml` com Airflow, e uma DAG diária `extract_remotive >> silver_jobs`.
2. Camada gold: demanda por tecnologia (tags), vagas por categoria e localização, faixas salariais e tempo de vida das vagas.
3. CI com GitHub Actions (pytest e ruff).
4. Uma segunda fonte de vagas para validar que o padrão de extração se generaliza.
