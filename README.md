# Distributed Wagering Processor

Serviço financeiro distribuído que processa transações de apostas (`BET → WIN | LOSS | REFUND | ROLLBACK`) vindas de vários provedores, via HTTP e SQS,
sobre **Bun + TypeScript (strict) + NestJS + MikroORM + PostgreSQL + SQS**. Correto com N instâncias, mensagens duplicadas, fora de ordem e processos que morrem.

> **Decisões e porquês, trade-offs, limitações e como cada requisito é verificado: [ARCHITECTURE.md](./ARCHITECTURE.md)** (o §1 mapeia requisito → implementação → teste).

### Para avaliar em poucos minutos

| Quero… | Onde |
|---|---|
| as 3 decisões que sustentam o resto | [ARCHITECTURE.md › Resumo](./ARCHITECTURE.md#resumo) |
| ver cada requisito do desafio ligado ao código e ao teste que o prova | [ARCHITECTURE.md §1](./ARCHITECTURE.md#1-mapa-requisito--implementação--evidência) |
| o porquê de cada escolha (Money, MikroORM, locks, idempotência, schema, SQS, outbox…) | [ARCHITECTURE.md §4](./ARCHITECTURE.md#4-decisões), no formato *pede → feito → por quê → custo* |
| o que ficou de fora e por quê | [ARCHITECTURE.md §5](./ARCHITECTURE.md#5-limitações-e-trade-offs-conhecidos) |
| comprovar rodando | `docker compose up -d --build`, depois `bun install && bun run test && bun run test:e2e` |

## Subir tudo (Docker Compose)

Pré-requisitos: Docker + Docker Compose, Bun 1.x.

```bash
bun install              # dependências (o bun.lock está versionado; o Dockerfile usa o mesmo)
docker compose up --build
```

Sobem: PostgreSQL 16, **MiniStack** (emulador de SQS gratuito, porta 4566), um job `migrate` e **3 instâncias idênticas** da aplicação em `:3001`, `:3002`, `:3003`.
Cada instância recebe HTTP, consome SQS, publica o outbox e reprocessa referências pendentes; a correção não depende de haver uma só.

> LocalStack: as imagens recentes exigem conta/token. Para usá-lo, troque o serviço `sqs` por `localstack/localstack` com `LOCALSTACK_AUTH_TOKEN` e `SERVICES=sqs`. Nada mais muda (ambos na `:4566`).

### Exemplo

```bash
BASE=http://localhost:3001
PLAYER=$(uuidgen | tr A-Z a-z)

WALLET=$(curl -s $BASE/wallets -H 'content-type: application/json' \
  -d "{\"playerId\":\"$PLAYER\",\"initialBalance\":{\"amount\":\"1000.00\",\"currency\":\"BRL\"}}" | jq -r .id)

curl -i $BASE/wagering/transactions -H 'content-type: application/json' \
  -H 'Idempotency-Key: provider-a:transaction-123' -d "{
    \"providerId\":\"provider-a\",\"externalTransactionId\":\"transaction-123\",
    \"playerId\":\"$PLAYER\",\"walletId\":\"$WALLET\",\"roundId\":\"round-987\",\"gameId\":\"fortune-chimp\",
    \"kind\":\"BET\",\"money\":{\"amount\":\"25.00\",\"currency\":\"BRL\"}}"
# 201 {"status":"PROCESSED","balance":{"amount":"975.00",...},"idempotentReplay":false}
# o mesmo comando de novo -> 200 ... "idempotentReplay":true
```

## Endpoints

| Método | Rota | |
|---|---|---|
| POST | `/wallets` | cria wallet (saldo inicial > 0 gera `OPENING` + lançamento CREDIT na mesma transação) |
| GET | `/wallets/:walletId` | |
| GET | `/wallets/:walletId/ledger?cursor=&limit=50` | cursor opaco e estável |
| POST | `/wallets/:walletId/reconciliation` | saldo armazenado × reconstruído pelo ledger |
| POST | `/wagering/transactions` | header `Idempotency-Key` obrigatório |
| GET | `/wagering/transactions/:transactionId` | |
| GET | `/providers/:providerId/wagering/transactions/:externalTransactionId` | |
| GET | `/health/live`, `/health/ready` | abertos; *ready* checa PostgreSQL e SQS |
| GET | `/metrics` | Prometheus |

**Status HTTP** (idêntico em todos os endpoints): `201` processada · `200` replay · `202` aguardando referência · `422` rejeitada por regra (`failureCode` + `resolution`) ·
`400` payload inválido · `409` conflito de idempotência · `404` · `503` transitória (reenviar a mesma requisição) · `500`. Detalhes em [ARCHITECTURE.md §4.12](./ARCHITECTURE.md).

**Fila:** envie à `wager-transactions.fifo` o envelope `{ messageId, type: "WagerTransactionRequested", occurredAt, data: {...} }` (`MessageGroupId` = `walletId`).
Falhas permanentes vão para `wager-transactions-dlq.fifo`. Eventos de integração saem em `wager-events.fifo`.

## Testes

```bash
docker compose up -d postgres sqs      # PostgreSQL (:5432, bancos wager e wager_test) e SQS (:4566)
bun install

bun run test:unit           # domínio, validação, hash, logger, métricas, mapeamento HTTP  (sem infraestrutura)
bun run test:integration    # constraints/migrations/atomicidade/inbox/outbox/DLQ/shutdown contra PostgreSQL e SQS REAIS
bun run test:concurrency    # paralelismo real: 50× mesma aposta, 2×80 sobre 100, 3 processos, SIGKILL, 2+ publishers...
bun run test                # tudo (136 testes)

# os padrões já apontam para a stack do compose; para usar outro banco / outro emulador:
TEST_DATABASE_URL=postgres://wager:wager@localhost:5432/wager_test \
SQS_TEST_ENDPOINT=http://localhost:4566 bun run test:integration
```

**Ponta a ponta contra a stack real** (3 instâncias + PostgreSQL + MiniStack): com `docker compose up --build` rodando,

```bash
bun run test:e2e     # 21 checks: 2×80 entre instâncias, replay/409/400, REFUND fora de ordem, SQS duplicado e DLQ, ledger, reconciliação, outbox
```

Os testes de integração usam **PostgreSQL e SQS reais** (padrões: banco `wager_test` em `:5432` e MiniStack em `:4566`). Se um deles estiver fora do ar,
os testes **falham** em vez de serem pulados; `SQS_TEST_ENDPOINT=off` desliga de propósito as suítes que dependem do broker.
Os testes **derrubam e recriam** o schema do `TEST_DATABASE_URL`; nunca aponte para um banco com dados.
Todo teste de concorrência termina verificando `wallet.balance == saldo reconstruído pelo ledger`.

## Teste de carga

```bash
bun run test:load                                   # modo engine (núcleo financeiro, só PostgreSQL)
BASE_URLS=http://localhost:3001,http://localhost:3002,http://localhost:3003 \
  bun run test:load -- --mode=http --duration=30 --concurrency=64 --wallets=200 --hot=0.2
```

Relata throughput, p50/p95/p99, taxa de erro, conflitos de lock e lag do outbox. Metodologia, ambiente e leitura crítica dos números: [ARCHITECTURE.md §7](./ARCHITECTURE.md).

## Migrations

```bash
bun run migrate:up        # aplica pendentes (seguro com várias instâncias: advisory lock)
bun run migrate:down      # reverte a última (ou: migrate:down 2)
bun run migrate:status
```

## Configuração

Veja `.env.example` (todas as variáveis, com comentários). Principais: `DATABASE_URL`, `AWS_ENDPOINT_URL`, `CONSUMER_ENABLED`, `OUTBOX_PUBLISHER_ENABLED`,
`REFERENCE_RETRY_ENABLED`, `REFERENCE_MAX_ATTEMPTS/BASE_DELAY_MS/MAX_DELAY_MS`, `DB_LOCK_TIMEOUT_MS`, `SQS_MAX_RECEIVE_COUNT`.

## Estrutura

```
migrations/                 SQL versionado e reversível (schema + triggers + constraints)
src/domain/                 Money, Wallet, WagerTransaction, LedgerEntry, Inbox/Outbox, eventos, FailureCode
src/application/            WagerEngine, queries, outbox publisher, reference retrier, portas
src/infrastructure/         persistence (MikroORM: EntitySchema, repositórios, unit of work; migrador), messaging (SQS), http (Nest), observability, config
test/{unit,integration,concurrency,support}/
scripts/load-test.ts        teste de carga (bun run test:load)
scripts/e2e.ts              ponta a ponta contra a stack do compose (bun run test:e2e)
```

## Resiliência (resumo)

Idempotência persistente (chave + hash SHA-256 do JSON canônico) · lock por linha de wallet + UPDATE por versão + constraints/triggers no banco · inbox e outbox na **mesma transação** do efeito ·
ack do SQS somente após o commit · retry com backoff / DLQ · referências fora de ordem com backoff exponencial e acordar-cedo · SIGTERM conclui o que está em andamento.
