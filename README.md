# Pipeline de streaming da Wikimedia

[![CI](https://github.com/GuilhermeBustos/wikimedia-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/GuilhermeBustos/wikimedia-streaming-pipeline/actions/workflows/ci.yml)

Pipeline que lê, em tempo real, as alterações feitas na Wikipédia e nos projetos irmãos, publicadas em
**JSON**, e grava tabelas em **Parquet** com Spark Structured Streaming. Trabalho da pós-graduação em
Engenharia de Dados da FIAP.

O passo a passo, com os resultados de uma execução real, está no notebook
[`walkthrough.ipynb`](notebooks/walkthrough.ipynb).

## Requisitos atendidos

| Requisito | Como foi atendido | Onde ver |
|---|---|---|
| Ingestão e saída em outro formato | JSON da Wikimedia gravado em Parquet | [`producer/`](producer/), [`bronze.py`](src/pipeline/bronze.py) |
| Bônus 1: filtro, Structured Streaming ou validação | Os três: schema explícito, descarte de eventos de teste e 13 regras, com quarentena para os inválidos | [`silver.py`](src/pipeline/silver.py) |
| Bônus 2: agregação | Atividade por wiki, proporção de bots e bytes alterados | [`gold.py`](src/pipeline/gold.py) |
| Bônus 3: função `window` | Janelas fixas e deslizantes sobre o horário do evento, com watermark | [`gold.py`](src/pipeline/gold.py) |
| Bônus 4: processo de deploy | Imagem testada e publicada pelo GitHub Actions, executada com Docker Compose | [Deploy](#deploy-bônus-4) |
| Passo a passo | Notebook executado, com as saídas salvas | [`walkthrough.ipynb`](notebooks/walkthrough.ipynb) |

## Arquitetura

```mermaid
flowchart LR
    wiki(["Wikimedia EventStreams<br/>JSON via SSE"]) --> producer["producer<br/>Python"]
    producer --> topic[("Redpanda<br/>wikimedia.recentchange")]
    topic --> bronze

    subgraph spark ["Spark Structured Streaming"]
        bronze["bronze<br/>JSON bruto"] --> silver["silver<br/>tipado e validado"]
        bronze --> quarantine["quarantine<br/>eventos inválidos"]
        silver --> gold["gold<br/>janelas de tempo"]
    end

    spark --> parquet[("Parquet<br/>data/")]
```

| Etapa | O que faz | Saída em `data/` |
|---|---|---|
| **producer** | Mantém a conexão com a Wikimedia e envia cada evento ao Kafka sem alterar o JSON. Se a conexão cair, reconecta e retoma do último evento. | (tópico Kafka) |
| **bronze** | Grava em Parquet o JSON original e a origem de cada mensagem (partição, offset e horário). | `bronze/` |
| **silver** | Converte o JSON em colunas tipadas, descarta os eventos *canary*, valida e remove duplicatas. | `silver/` |
| **quarantine** | Guarda os eventos inválidos, com o JSON original e a lista de regras que falharam. | `quarantine/` |
| **gold** | Agrega por janelas de tempo e grava cada janela uma única vez, quando ela fecha. | `gold/<tabela>/` |

As tabelas da gold:

| Tabela | Janela | Conteúdo |
|---|---|---|
| `edits_per_wiki` | fixa, 1 minuto | eventos, edições, páginas novas, bots e usuários aproximados por wiki |
| `bot_share` | fixa, 1 minuto | eventos de bots e de humanos, e a proporção de bots |
| `bytes_changed` | deslizante, 1 minuto a cada 30 segundos | bytes adicionados, removidos e saldo |

O watermark de 2 minutos define quanto tempo o Spark espera por eventos atrasados antes de fechar uma
janela.

## Como executar

O único pré-requisito é o Docker com o Compose 2.24 ou mais recente: Docker Desktop no Windows e no
macOS, ou Docker Engine no Linux. Reserve cerca de 6 GB de memória para o Docker. Não é preciso instalar
Python, Java nem Spark. Os comandos são os mesmos no PowerShell, no cmd e no bash:

```bash
git clone https://github.com/GuilhermeBustos/wikimedia-streaming-pipeline.git
```

```bash
cd wikimedia-streaming-pipeline
```

```bash
docker compose up -d --build
```

Os arquivos Parquet aparecem em `data/` em cerca de um minuto. As tabelas da gold ficam vazias por uns
5 minutos, até a primeira janela fechar.

| Serviço | Para que serve | Endereço |
|---|---|---|
| JupyterLab | Abrir e executar o notebook | <http://localhost:8888/lab/tree/notebooks/walkthrough.ipynb> |
| Redpanda Console | Ver as mensagens do tópico | <http://localhost:8080> |
| Spark UI | Acompanhar as queries | <http://localhost:4041> |

Para acompanhar os logs:

```bash
docker compose logs -f producer pipeline
```

Para parar, mantendo os dados:

```bash
docker compose down
```

## Configuração

Os valores padrão funcionam sem nenhum ajuste. Para mudá-los, copie `.env.example` para `.env`, edite e
execute `docker compose up -d` de novo.

| Variável | Padrão | Descrição |
|---|---|---|
| `APP_IMAGE` | imagem gerada localmente | Imagem da aplicação; veja [Deploy](#deploy-bônus-4) |
| `KAFKA_TOPIC` | `wikimedia.recentchange` | Tópico de entrada |
| `TRIGGER_INTERVAL` | `30 seconds` | Intervalo entre os micro-lotes |
| `WINDOW_DURATION` | `1 minute` | Duração das janelas |
| `SLIDE_DURATION` | `30 seconds` | Intervalo entre as janelas deslizantes |
| `WATERMARK_DELAY` | `2 minutes` | Tolerância a eventos atrasados |

A lista completa está em [`.env.example`](.env.example). Se mudar a duração das janelas, pare o pipeline
e apague a pasta `data/` antes de subir de novo, para não misturar janelas de tamanhos diferentes.

## Testes

```bash
docker compose run --rm tests
```

São 56 testes: configuração, producer, cada regra de validação, as agregações e um teste de ponta a ponta
com as queries de streaming. Eles rodam em um container, então também só dependem do Docker.

## Estrutura do projeto

```
docker-compose.yml         serviços: redpanda, console, producer, pipeline, jupyter e tests
Dockerfile                 imagem única da aplicação (amd64 e arm64)
producer/                  Wikimedia (SSE) → Kafka
src/pipeline/              configuração, schemas e as etapas bronze, silver e gold
notebooks/                 passo a passo executado
tests/                     testes unitários e de streaming
.github/workflows/ci.yml   lint, testes e publicação da imagem
data/                      saída do pipeline (fora do Git)
```

## Deploy (Bônus 4)

Deploy é o caminho que leva o código do repositório até o pipeline em execução em outra máquina. Aqui
ele tem duas partes:

1. **Construir e publicar**: a cada alteração na `main`, o GitHub Actions testa o código e publica uma
   imagem Docker pronta para uso.
2. **Executar**: qualquer máquina com Docker (Windows, Linux ou macOS, em amd64 ou arm64) baixa essa
   imagem e sobe o pipeline com o Docker Compose.

```mermaid
flowchart LR
    push["git push na main"] --> checks["lint + testes"]
    checks -->|"se passarem"| build["imagem amd64 + arm64"]
    build --> ghcr[("GHCR")]
    ghcr -->|"docker compose pull"| host["outra máquina"]
    host -->|"docker compose up -d"| run["pipeline em execução"]
```

Esse processo publica a imagem, mas não atualiza sozinho uma máquina em que o pipeline já está
rodando. A atualização é manual, com `docker compose pull` e `docker compose up -d`.

### 1. Integração contínua

O workflow [`ci.yml`](.github/workflows/ci.yml) roda a cada push na `main` e a cada pull request:

| Job | O que faz |
|---|---|
| `lint` | Confere o `uv.lock` e executa o `ruff` |
| `test` | Executa os testes no container, com o mesmo comando usado localmente |
| `image` | Gera a imagem para `linux/amd64` e `linux/arm64`, se os dois anteriores passarem |

Na `main`, o job `image` também publica a imagem no GitHub Container Registry (GHCR), com duas tags:

- `ghcr.io/guilhermebustos/wikimedia-streaming-pipeline:latest`: a versão mais recente;
- `ghcr.io/guilhermebustos/wikimedia-streaming-pipeline:sha-<commit>`: uma versão fixa, por commit.

### 2. Executar com a imagem publicada

Há duas formas de obter a imagem da aplicação:

| Forma | Quando usar | Precisa de `.env`? |
|---|---|---|
| Gerar localmente, como em [Como executar](#como-executar) | Para desenvolver ou testar o projeto | Não |
| Baixar a imagem publicada pela CI | Para executar em outra máquina, sem gerar nada | Sim |

Esta seção mostra a segunda forma. A variável `APP_IMAGE` diz ao Compose qual imagem usar. Ela não
existe por padrão: é definida em um arquivo `.env`, que você cria na pasta do projeto.

**1.** Crie o `.env` a partir do exemplo (no cmd do Windows, use `copy` no lugar de `cp`):

```bash
cp .env.example .env
```

**2.** Abra o `.env` e apague o `#` do início da linha `APP_IMAGE`, que deve ficar assim:

```
APP_IMAGE=ghcr.io/guilhermebustos/wikimedia-streaming-pipeline:latest
```

**3.** Baixe as imagens:

```bash
docker compose pull
```

**4.** Suba todos os serviços:

```bash
docker compose up -d
```

Para voltar a gerar a imagem localmente, coloque o `#` de volta e execute
`docker compose up -d --build`.

### 3. Conferir

```bash
docker compose ps
```

```bash
docker compose logs -f pipeline
```

Os arquivos Parquet aparecem em `data/` em cerca de um minuto. As tabelas da gold ficam vazias por uns
5 minutos, porque cada janela só é gravada depois que o watermark passa do seu fim.

O JupyterLab, o Redpanda Console e a Spark UI não pedem senha. Em um servidor, não exponha as portas
8080 e 19092 à internet.

### 4. Atualizar, voltar de versão e parar

- **Atualizar**: execute de novo `docker compose pull` e `docker compose up -d`. Os checkpoints em
  `data/checkpoints/` fazem cada query retomar de onde parou.
- **Voltar de versão**: troque `latest` por `sha-<commit>` em `APP_IMAGE` e repita os dois comandos.
- **Parar**: `docker compose down`. O tópico e os arquivos em `data/` são mantidos.
- **Recomeçar do zero**: `docker compose down -v` e apague a pasta `data/`. O `-v` apaga o tópico, e os
  checkpoints antigos apontariam para mensagens que não existem mais.
