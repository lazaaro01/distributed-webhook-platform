# Distributed Webhook Delivery Platform

Plataforma backend em Go para receber eventos e organizar a entrega confiável de webhooks a endpoints HTTP inscritos em cada tipo de evento.

O projeto centraliza persistência, controle de duplicidade, distribuição assíncrona e recuperação de falhas. A arquitetura é projetada para entrega **at-least-once**: uma notificação pode ser enviada mais de uma vez, e o consumidor também precisa implementar idempotência.

**Status: fundação, entrega HTTP e retries/DLQ/replay implementados.** A API persiste eventos, entregas e outbox em uma única transação. Publisher e Workers executam entregas assinadas com retries duráveis, fila de mensagens esgotadas e reprocessamento auditado. Não há frontend. Circuit breaker e observabilidade completa continuam pendentes; o projeto ainda não está pronto para produção.

## Funcionalidades implementadas

- Organizações isoladas e criação protegida por token administrativo.
- API Keys com autenticação, criação, listagem, última utilização e revogação.
- CRUD de endpoints, habilitação/desabilitação e inscrições em tipos de evento.
- Ingestão transacional e idempotência por organização/chave, inclusive sob concorrência.
- Consultas paginadas por cursor e filtros de eventos por tipo e período.
- Hash SHA-256 para API Keys e AES-256-GCM para segredos dos endpoints.
- Validação de destinos por URL e DNS/IP no cadastro.
- Migrations versionadas, health checks, logs JSON, timeouts e shutdown controlado.
- Publisher com mensagens persistentes, roteamento obrigatório e publisher confirms.
- Workers com concorrência configurável, prefetch, claim atômico e ACK após persistência.
- HTTP POST com HMAC-SHA256, timeout e proteção SSRF no dial, sem redirects ou proxy.
- Registro de tentativas e recuperação transacional de leases interrompidos.
- Retry com backoff exponencial, jitter, Retry-After limitado e orçamento persistido por entrega.
- Dead Letter Queue durável, consultas de entregas/tentativas e replay com histórico e auditoria.

## Arquitetura

Monólito modular com separação entre domínio, aplicação, interfaces HTTP e infraestrutura. PostgreSQL é a fonte de verdade. API, Outbox Publisher e Worker são processos independentes em um único módulo Go.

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

### Fluxo de entrega implementado

```mermaid
flowchart LR
    Client[Aplicação cliente] --> API[API Go]
    API -->|Evento, entregas e outbox| DB[(PostgreSQL)]
    DB -->|Leitura da outbox com lock| Publisher[Outbox Publisher]
    Publisher -->|Publicação com confirms| Broker[(RabbitMQ)]
    Broker -->|Consumo com ACK manual| Worker[Delivery Worker]
    Worker -->|Claim, tentativas e resultado| DB
    Worker -->|POST assinado| Endpoint[Endpoint externo]
    Worker -->|Retry agendado ou notificação DLQ via outbox| DB
    Publisher -->|Tentativas esgotadas| DLQ[(RabbitMQ .dead)]
```

O Publisher marca a outbox somente após confirmação e sem retorno de mensagem não roteada. O Worker verifica o estado antes do HTTP e confirma o consumo após gravar o resultado. Um crash após a chamada externa pode causar repetição: o consumidor precisa usar os IDs do evento ou entrega para idempotência.

2xx produz `succeeded`. HTTP 408/429/5xx, erros de conexão, timeouts e interrupções com resultado desconhecido geram `retrying`. Outros 4xx/3xx, destino bloqueado, endpoint desabilitado ou segredo inválido geram `failed`. Esgotar o orçamento de falhas recuperáveis gera `dead_letter`. Todas as transições, tentativas e novas mensagens de outbox são persistidas atomicamente antes do ACK.

O padrão é **8 tentativas totais**, intervalo inicial de 5s, fator 2 e teto de 1h. Equal jitter escolhe entre metade e total do intervalo calculado; o primeiro retry fica entre 2,5s e 5s. Em 429, `Retry-After` válido (segundos ou HTTP-date) é um atraso mínimo limitado pelo teto da política. O horário é persistido no PostgreSQL, sem goroutine aguardando cada retry nem plugin RabbitMQ.

Política e contador são preservados após reinícios. Leases expirados entram na mesma política de retry e no mesmo orçamento. Ao chegar a `dead_letter`, uma notificação contendo somente o ID é publicada via outbox na fila `webhook.deliveries.dead` por padrão; Workers não a consomem. PostgreSQL continua sendo a fonte de verdade, mesmo com o broker indisponível.

## Tecnologias

| Tecnologia | Responsabilidade |
| --- | --- |
| Go 1.25.5 | API e componentes backend |
| Biblioteca padrão Go | HTTP, JSON, contexto, logs e criptografia |
| PostgreSQL 18 | Persistência transacional e integridade dos dados |
| pgx/v5 | Pool de conexões e acesso ao banco |
| RabbitMQ 4.2 | Distribuição assíncrona com exchange e fila duráveis |
| amqp091-go | Publicação confirmada, consumo e reconexão |
| Docker Compose | Ambiente local e testes isolados |
| GitHub Actions | Pipeline de análise estática, testes e build |

As versões das dependências Go estão fixadas em `go.mod` e `go.sum`.

## Estrutura do projeto

```text
cmd/
  api/                          Processo HTTP
  migrate/                      Executor de migrations
  outbox-publisher/              Publicação confirmada
  worker/                       Processo de entrega HTTP
internal/
  domain/                       Entidades e erros
  application/                  Casos de uso e validação
  infrastructure/postgres/      Persistência e transações
  infrastructure/messaging/     Topologia e sessões RabbitMQ
  infrastructure/httpclient/    HTTP assinado e dial protegido
  interfaces/httpapi/           Rotas e contratos HTTP
  config/                       Configuração por ambiente
  runtimeapp/                   Composição e ciclo de vida dos processos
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

**Atualização de um ambiente da fase 2:** interrompa consumidores e Publisher antigos antes de aplicar a migration nova e iniciar os binários novos:

```sh
docker compose stop worker outbox-publisher
docker compose up --build -d --wait
```

A migration `002_retries_replay.sql` é aditiva e preserva eventos/tentativas existentes. Execuções já tentadas na fase 2 recebem a política padrão do PRD. Entregas que já estavam em `failed` não são reativadas automaticamente: use replay explícito. Não misture Workers das duas versões durante a atualização.

A migration é aplicada antes da API. Os dados ficam em volumes Docker, e as portas publicadas estão vinculadas ao loopback. As credenciais do Compose são exclusivas para desenvolvimento.

| Serviço | Endereço local |
| --- | --- |
| API | http://localhost:8080 |
| Liveness | http://localhost:8080/health/live |
| Readiness | http://localhost:8080/health/ready |
| Publisher live/ready | http://localhost:8081/health/live e /health/ready |
| Worker live/ready | http://localhost:8082/health/live e /health/ready |
| RabbitMQ Management | http://localhost:15672 |

O readiness verifica PostgreSQL, migration e RabbitMQ. Com o broker indisponível, retorna `503`, mas a API continua viva e pode persistir eventos. Publisher e Worker reconectam e retomam o backlog após a recuperação.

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
| `TEST_RABBITMQ_URL` | Broker dos testes de integração |
| `WORKER_CONCURRENCY` | Máximo de chamadas por processo; padrão 4 |
| `DELIVERY_HTTP_TIMEOUT` | Timeout HTTP; padrão 10s |
| `WORKER_LEASE` | Lease; padrão 45s, mínimo timeout HTTP + 10s |
| `WORKER_MAX_ATTEMPTS` | Tentativas totais de novas execuções; padrão 8 |
| `RETRY_INITIAL_INTERVAL` | Base inicial; padrão 5s |
| `RETRY_MULTIPLIER` | Fator exponencial; padrão 2 |
| `RETRY_MAX_INTERVAL` | Teto do backoff e Retry-After; padrão 1h, máximo 1h |
| `HTTP_RESPONSE_LIMIT` | Bytes lidos da resposta; padrão 4096; corpo não persistido |
| `PUBLISH_TIMEOUT` | Prazo por publicação e confirm; padrão 5s |
| `OUTBOX_POLL_INTERVAL` | Pausa sem outbox pronta; padrão 500ms |
| `RABBITMQ_EXCHANGE`, `RABBITMQ_QUEUE`, `RABBITMQ_ROUTING_KEY` | Padrões webhook.deliveries, webhook.deliveries, delivery |

A política é capturada no primeiro claim e permanece na entrega, mesmo após mudar as variáveis. Um replay copia essa política e começa com zero tentativas. A fila DLQ e sua routing key recebem o sufixo `.dead` dos respectivos nomes configurados.

O Compose configura os endereços internos dos serviços. Para rodar Go diretamente no WSL, exporte as variáveis com `set -a; . ./.env; set +a`, inicie PostgreSQL e RabbitMQ e execute `go run ./cmd/migrate` seguido de `go run ./cmd/api`.

Em outros terminais WSL, com o mesmo ambiente exportado, execute `HTTP_ADDR=:8081 go run ./cmd/outbox-publisher` e `HTTP_ADDR=:8082 go run ./cmd/worker`. Para escalar workers, use endereços HTTP diferentes ou override de Compose sem porta fixa de host; o mapeamento padrão de 8082 impede usar diretamente `--scale worker`.

## API

As rotas da organização usam `X-API-Key`. A criação de organizações exige `Authorization: Bearer <ADMIN_TOKEN>` e retorna a primeira API Key. Chaves e segredos originais são apresentados somente na criação.

| Recurso | Rotas |
| --- | --- |
| Organizações | `POST /v1/organizations`, `GET /v1/organizations/me` |
| API Keys | `POST /v1/api-keys`, `GET /v1/api-keys`, `DELETE /v1/api-keys/{id}` |
| Endpoints | `POST /v1/endpoints`, `GET /v1/endpoints`, `GET/PATCH/DELETE /v1/endpoints/{id}` |
| Inscrições | `GET/PUT /v1/endpoints/{id}/subscriptions` |
| Eventos | `POST /v1/events`, `GET /v1/events`, `GET /v1/events/{id}` |
| Entregas | `GET /v1/deliveries`, `GET /v1/deliveries/{id}` |
| Tentativas | `GET /v1/deliveries/{id}/attempts` |
| Replay | `POST /v1/deliveries/{id}/replay` |

Exemplo de ingestão, após obter uma API Key e definir a variável `API_KEY`:

```sh
curl -i http://localhost:8080/v1/events \
  -H "X-API-Key: $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"payment.approved","idempotency_key":"payment-123","payload":{"amount":150,"currency":"BRL"}}'
```

Retorna `202 Accepted` com `event_id` e `status: accepted`, após persistência durável. O payload tem limite de 64 KiB; o corpo HTTP, de 70 KiB.

Para receber webhooks, cadastre um endpoint público ativo e inscreva-o no tipo do evento. Destinos locais/privados são bloqueados, inclusive no WSL. O corpo é o payload original, com headers `X-Webhook-ID`, `X-Webhook-Delivery`, `X-Webhook-Timestamp` e `X-Webhook-Signature`. A assinatura é hexadecimal de HMAC-SHA256 sobre `timestamp + "." + raw_body`, usando a string do segredo apresentada no cadastro. Produção exige HTTPS.

Consulte entregas e mensagens esgotadas pela API:

```sh
curl -fsS 'http://localhost:8080/v1/deliveries?status=dead_letter&limit=20' -H "X-API-Key: $API_KEY"
curl -fsS "http://localhost:8080/v1/deliveries/$DELIVERY_ID/attempts" -H "X-API-Key: $API_KEY"
```

A listagem aceita `status`, `endpoint_id`, `event_type`, `from` (inclusivo), `until` (exclusivo), `limit` (1–100) e `cursor`. Datas usam RFC3339. Mantenha os mesmos filtros entre páginas. `max_attempts` é nulo enquanto a política ainda não foi capturada. Tentativas usam cursor e filtros de período; resultados nunca expõem segredos ou corpos de respostas.

### Replay

Permitido somente para `failed` ou `dead_letter`, com endpoint ativo. Cria uma nova entrega com `replay_of`, nova outbox e auditoria da organização/horário. A original e suas tentativas permanecem intactas.

```sh
curl -i -X POST "http://localhost:8080/v1/deliveries/$DELIVERY_ID/replay" \
  -H "X-API-Key: $API_KEY" \
  -H 'Idempotency-Key: replay-manual-001'
```

Retorna `202` com `delivery_id`, `original_delivery_id` e `status: accepted`. `Idempotency-Key` é opcional e deduplica repetições concorrentes para a mesma organização/original/chave. Reutilize-a se a resposta se perder. Sem ela, cada solicitação explícita cria uma nova execução. Estados não elegíveis ou endpoint inativo retornam `409`; recurso de outra organização retorna `404`.

Retirar uma notificação da fila `.dead` não executa replay e não altera o estado canônico. O reprocessamento deve ser solicitado pela API.

## Testes

No terminal WSL:

```sh
docker compose --profile test run --rm test
```

Executa `go vet`, testes unitários e integração com `-race`, além de `go build`. Usa PostgreSQL e RabbitMQ reais, schemas/filas isolados e receptor HTTP de teste. Cobre HMAC, confirms, duplicatas, leases, retries, Retry-After, DLQ real, replay concorrente/auditado, isolamento e rollback de falhas de persistência. Não requer destinatários na internet nem libera redes privadas em produção.

Smoke HTTP opcional, com Go 1.25.5+ no WSL e serviços ativos. O comando usa
apenas a biblioteca padrão de Go:

```sh
set -a; . ./.env; set +a
go run ./scripts/smoke
```

Cria um tenant e endpoint desabilitado, configura inscrição, persiste evento, verifica duplicata/conflito, exclui logicamente o endpoint e revoga a chave. Não envia notificações externas. O histórico permanece no banco; a primeira entrega HTTP é validada pela integração.

Para verificar falha do broker e reinício da API, execute
`go run ./scripts/check-recovery` no WSL, na raiz do projeto e com as variáveis
exportadas. Esse teste utiliza a CLI Docker, interrompe temporariamente apenas
os serviços deste projeto e os restaura mesmo em caso de falha ou cancelamento.
Os dois comandos retornam código diferente de zero se uma verificação falhar.
O teste de recuperação verifica live/ready e reconexão dos três processos, além de SIGTERM com exit=0. `PUBLISHER_URL` e `WORKER_URL` permitem alterar os endereços dos checks.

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
