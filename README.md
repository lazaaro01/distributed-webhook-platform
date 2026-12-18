# Distributed Webhook Delivery Platform

Plataforma backend em Go para receber eventos e organizar a entrega confiável de webhooks a endpoints HTTP inscritos em cada tipo de evento.

O projeto centraliza persistência, controle de duplicidade, distribuição assíncrona e recuperação de falhas. A arquitetura é projetada para entrega **at-least-once**: uma notificação pode ser enviada mais de uma vez, e o consumidor também precisa implementar idempotência.

**Status: fase 1 funcional.** A API persiste eventos, entregas e outbox em uma única transação. Publisher, workers e entrega HTTP externa ainda serão implementados. Não há frontend.

## Funcionalidades implementadas

- Organizações isoladas e criação protegida por token administrativo.
- API Keys com autenticação, criação, listagem, última utilização e revogação.
- CRUD de endpoints, habilitação/desabilitação e inscrições em tipos de evento.
- Ingestão transacional e idempotência por organização/chave, inclusive sob concorrência.
- Consultas paginadas por cursor e filtros de eventos por tipo e período.
- Hash SHA-256 para API Keys e AES-256-GCM para segredos dos endpoints.
- Validação de destinos por URL e DNS/IP no cadastro.
- Migrations versionadas, health checks, logs JSON, timeouts e shutdown controlado.

## Arquitetura

Monólito modular com separação entre domínio, aplicação, interfaces HTTP e infraestrutura. PostgreSQL é a fonte de verdade. API, Outbox Publisher e Worker terão processos independentes em um único módulo Go.

### Fluxo implementado

```mermaid
flowchart LR
    Client[Aplicação cliente] -->|API Key e evento| API[API Go]
    API --> Validation[Autenticação e validação]
    Validation --> TX[Transação de ingestão]
    subgraph Database[PostgreSQL]
        Events[(Eventos)]
        Deliveries[(Entregas pending)]
        Outbox[(Outbox pendente)]
    end
    TX --> Events
    TX --> Deliveries
    TX --> Outbox
    TX -->|Após commit| Accepted[HTTP 202 Accepted]
```

A mesma chave de idempotência com conteúdo equivalente retorna o evento original. Conteúdo diferente retorna `409 Conflict`. Uma falha em qualquer escrita causa rollback, sem confirmação de recebimento.

### Arquitetura de entrega planejada

```mermaid
flowchart LR
    Client[Aplicação cliente] --> API[API Go]
    API -->|Evento, entregas e outbox| DB[(PostgreSQL)]
    DB -.->|Leitura da outbox| Publisher[Outbox Publisher]
    Publisher -.->|Publicação com confirms| Broker[(RabbitMQ)]
    Broker -.->|Consumo com ACK manual| Worker[Delivery Worker]
    Worker -.->|Claim, tentativas e resultado| DB
    Worker -.->|POST assinado| Endpoint[Endpoint externo]
```

As conexões tracejadas representam o fluxo ainda não implementado. RabbitMQ já está provisionado no ambiente e é verificado pelo readiness. Publisher e Worker serão adicionados como executáveis na fase 2.

## Tecnologias

| Tecnologia | Responsabilidade |
| --- | --- |
| Go 1.25.5 | API e componentes backend |
| Biblioteca padrão Go | HTTP, JSON, contexto, logs e criptografia |
| PostgreSQL 18 | Persistência transacional e integridade dos dados |
| pgx/v5 | Pool de conexões e acesso ao banco |
| RabbitMQ 4.2 | Distribuição assíncrona nas próximas fases |
| amqp091-go | Handshake AMQP de readiness e base para mensageria |
| Docker Compose | Ambiente local e testes isolados |
| GitHub Actions | Pipeline de análise estática, testes e build |

As versões das dependências Go estão fixadas em `go.mod` e `go.sum`.

## Estrutura do projeto

```text
cmd/
  api/                          Processo HTTP
  migrate/                      Executor de migrations
internal/
  domain/                       Entidades e erros
  application/                  Casos de uso e validação
  infrastructure/postgres/      Persistência e transações
  interfaces/httpapi/           Rotas e contratos HTTP
  config/                       Configuração por ambiente
  security/                     Credenciais, criptografia e validação de destinos
  devcheck/                     Cliente e verificações do ambiente de desenvolvimento
migrations/                     Schema SQL versionado
deployments/docker/             Dockerfile multi-stage
tests/integration/              Testes com PostgreSQL real
scripts/                        Segredos, smoke HTTP e recuperação
docker-compose.yml
Makefile
```

## Executar localmente

O ambiente utiliza **Ubuntu no WSL2 com Docker Engine e Compose v2**, sem necessidade de Docker Desktop. Go e Make no host são opcionais para execução via Compose. A geração de segredos utiliza `openssl` no WSL.

Na raiz do projeto, pelo terminal WSL:

```sh
# Somente na primeira execução; preserva um .env existente.
sh scripts/generate-secrets.sh

docker compose up --build -d --wait
docker compose ps
```

A migration é aplicada antes da API. Os dados ficam em volumes Docker, e as portas publicadas estão vinculadas ao loopback. As credenciais do Compose são exclusivas para desenvolvimento.

| Serviço | Endereço local |
| --- | --- |
| API | http://localhost:8080 |
| Liveness | http://localhost:8080/health/live |
| Readiness | http://localhost:8080/health/ready |
| RabbitMQ Management | http://localhost:15672 |

O readiness verifica PostgreSQL, migration e autenticação no RabbitMQ. Com o broker indisponível, retorna `503`, mas a API continua viva e pode persistir eventos. As entregas permanecem pendentes nesta fase.

Para parar os serviços preservando os dados:

```sh
docker compose down
```

### Configuração

O script gera `.env` a partir de `.env.example`, com token administrativo e chave de criptografia aleatórios. Não versionar esse arquivo. Guarde a `ENCRYPTION_KEY`: perdê-la impede decifrar segredos existentes.

| Variável | Uso |
| --- | --- |
| `APP_ENV` | development, test ou production |
| `HTTP_ADDR` | Endereço HTTP; padrão `:8080` |
| `DATABASE_URL` | Conexão PostgreSQL |
| `RABBITMQ_URL` | Conexão RabbitMQ |
| `ADMIN_TOKEN` | Autorização para criar organizações |
| `ENCRYPTION_KEY` | Chave AES-256 em base64 |
| `TEST_DATABASE_URL` | Banco dos testes de integração |

O Compose configura os endereços internos dos serviços. Para rodar Go diretamente no WSL, exporte as variáveis com `set -a; . ./.env; set +a`, inicie PostgreSQL e RabbitMQ e execute `go run ./cmd/migrate` seguido de `go run ./cmd/api`.

## API

As rotas da organização usam `X-API-Key`. A criação de organizações exige `Authorization: Bearer <ADMIN_TOKEN>` e retorna a primeira API Key. Chaves e segredos originais são apresentados somente na criação.

| Recurso | Rotas |
| --- | --- |
| Organizações | `POST /v1/organizations`, `GET /v1/organizations/me` |
| API Keys | `POST /v1/api-keys`, `GET /v1/api-keys`, `DELETE /v1/api-keys/{id}` |
| Endpoints | `POST /v1/endpoints`, `GET /v1/endpoints`, `GET/PATCH/DELETE /v1/endpoints/{id}` |
| Inscrições | `GET/PUT /v1/endpoints/{id}/subscriptions` |
| Eventos | `POST /v1/events`, `GET /v1/events`, `GET /v1/events/{id}` |

Exemplo de ingestão, após obter uma API Key e definir a variável `API_KEY`:

```sh
curl -i http://localhost:8080/v1/events \
  -H "X-API-Key: $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"payment.approved","idempotency_key":"payment-123","payload":{"amount":150,"currency":"BRL"}}'
```

Retorna `202 Accepted` com `event_id` e `status: accepted`, após persistência durável. O payload tem limite de 64 KiB; o corpo HTTP, de 70 KiB.

## Testes

No terminal WSL:

```sh
docker compose --profile test run --rm test
```

Executa `go vet`, testes unitários e integração com `-race`, além de `go build`. A integração usa PostgreSQL real e schemas isolados por teste. Há cobertura de isolamento, revogação, idempotência concorrente, paginação e rollback da ingestão.

Smoke HTTP opcional, com Go 1.25.5+ no WSL e serviços ativos. O comando usa
apenas a biblioteca padrão de Go:

```sh
set -a; . ./.env; set +a
go run ./scripts/smoke
```

Cria um tenant, endpoint e inscrição, persiste evento, verifica duplicata/conflito, exclui logicamente o endpoint e revoga a chave. O histórico permanece no banco.

Para verificar falha do broker e reinício da API, execute
`go run ./scripts/check-recovery` no WSL, na raiz do projeto e com as variáveis
exportadas. Esse teste utiliza a CLI Docker, interrompe temporariamente apenas
os serviços deste projeto e os restaura mesmo em caso de falha ou cancelamento.
Os dois comandos retornam código diferente de zero se uma verificação falhar.

### Atalhos com Make

Make é opcional. No Ubuntu/WSL, instale com `sudo apt-get install make`.

| Comando no WSL | Ação |
| --- | --- |
| `make up` | Compilar e iniciar o ambiente |
| `make check` | Executar a suíte completa pelo Compose |
| `make smoke` | Executar o smoke HTTP em Go, carregando `.env` |
| `make recovery` | Verificar falha do broker e reinício da API com Go |
| `make down` | Parar e remover containers, preservando volumes |

No PowerShell, dentro da pasta do projeto, encaminhe o comando ao WSL:

```powershell
wsl make up
wsl make check
wsl make down
```