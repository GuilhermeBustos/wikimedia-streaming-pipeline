# wikimedia-streaming-pipeline

## Deploy

O deploy tem duas partes: o GitHub Actions testa o código e publica a imagem, e o Docker Compose
executa o pipeline em qualquer máquina com Docker (Windows, Linux ou macOS, em amd64 ou arm64).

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

Clone o repositório e entre na pasta:

```bash
git clone https://github.com/GuilhermeBustos/wikimedia-streaming-pipeline.git
```

```bash
cd wikimedia-streaming-pipeline
```

Copie o arquivo `.env.example` para `.env` e remova o `#` da linha `APP_IMAGE`. Depois, baixe as
imagens e suba os serviços:

```bash
docker compose pull
```

```bash
docker compose up -d
```

Sem `APP_IMAGE`, o Compose gera a imagem localmente, com `docker compose up -d --build`.

### 3. Conferir

```bash
docker compose ps
```

```bash
docker compose logs -f pipeline
```

Os arquivos Parquet aparecem em `data/` em cerca de um minuto. As tabelas da gold ficam vazias por uns
5 minutos, porque cada janela só é gravada depois que o watermark passa do seu fim.

| Serviço | Endereço |
|---|---|
| JupyterLab | <http://localhost:8888> |
| Redpanda Console | <http://localhost:8080> |
| Spark UI | <http://localhost:4041> |

Nenhum desses serviços pede senha. Em um servidor, não exponha as portas 8080 e 19092 à internet.

### 4. Atualizar, voltar de versão e parar

- **Atualizar**: execute de novo `docker compose pull` e `docker compose up -d`. Os checkpoints em
  `data/checkpoints/` fazem cada query retomar de onde parou.
- **Voltar de versão**: troque `latest` por `sha-<commit>` em `APP_IMAGE` e repita os dois comandos.
- **Parar**: `docker compose down`. O tópico e os arquivos em `data/` são mantidos.
- **Recomeçar do zero**: `docker compose down -v` e apague a pasta `data/`. Faça sempre os dois juntos,
  porque os checkpoints dependem do conteúdo do tópico.
