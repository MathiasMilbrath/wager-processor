# ARCHITECTURE — Distributed Wagering Processor

Este documento explica **como o sistema funciona, quais decisões foram tomadas e por quê**, na ordem dos critérios de avaliação do desafio
(correção financeira → concorrência → idempotência → mensageria → modelagem → observabilidade). Cada decisão segue o mesmo formato:
**o que o desafio pede → o que foi feito → por quê → quanto custa**.

Setup e comandos estão no [README](./README.md).

---

## Resumo

Serviço que processa operações de apostas (`BET`, `WIN`, `LOSS`, `REFUND`, `ROLLBACK`) vindas de vários provedores, por HTTP e por SQS,
mantendo uma wallet por jogador e moeda e um ledger que só aceita inserções. Ele continua correto quando há várias instâncias, mensagens duplicadas
ou fora de ordem e processos que morrem no meio.

As três decisões que sustentam tudo:

1. **O PostgreSQL é a fonte da verdade, e não a aplicação nem o broker.** Saldo não negativo, unicidade da idempotência, imutabilidade do ledger e
   "saldo = ledger" são garantidos por constraints e triggers. Mesmo que o código erre, o banco recusa o estado inválido.
2. **Um único caso de uso de escrita** (`WagerEngine`) atende HTTP, fila SQS e o worker de referências pendentes. Há um só caminho para o dinheiro
   se mover, testado uma vez para todas as entradas.
3. **Uma transação SQL por operação, com lock pessimista por wallet.** Inbox, saldo, ledger, transação e evento (outbox) são confirmados juntos ou
   não são confirmados. Wallets diferentes nunca se bloqueiam.

Verificação: **136 testes** contra PostgreSQL e SQS reais (unidade, integração e concorrência com 3 processos do SO) e um teste de ponta a ponta
(`bun run test:e2e`) contra a stack do Docker Compose com 3 instâncias. Detalhes na §6.

---

## 1. Mapa: requisito → implementação → evidência

Os números entre parênteses são seções do **enunciado do desafio**.

| Requisito do desafio | Onde está | Teste que prova |
|---|---|---|
| Sem `number`/float para dinheiro (§5) | `Money` em centavos `bigint`; coluna `numeric(20,2)`; trafega como string | `test/unit/money.test.ts` |
| MikroORM, mapeamento do Money, estratégia transacional (§4) | `EntitySchema` + `DecimalAmountType` + `em.transactional` + `LockMode` (§4.2) | todas as suítes de integração e concorrência rodam sobre ele |
| Idempotência persistente, sem cache (§5, §9) | `UNIQUE(idempotency_key)`, `UNIQUE(provider_id, external_transaction_id)`, hash do payload | `engine.test.ts` › *idempotency*; `concurrency.test.ts` › *same bet sent 50 times* |
| Não confiar só no SQS FIFO (§5, §8) | lock por wallet + constraints; a ordem do broker é só otimização | `concurrency.test.ts` › *3 processes race on ONE wallet* |
| Não publicar antes do commit (§5, §11) | outbox na mesma transação; o publisher só lê linhas commitadas | `engine.test.ts` › *atomicity*; `concurrency.test.ts` › *publisher dies…* |
| Ledger imutável (§5, §6.4) | triggers `BEFORE UPDATE/DELETE/TRUNCATE` | `schema.test.ts` › *ledger rows are append-only* |
| Sem lock global (§5) | `SELECT … FOR UPDATE` só na linha da wallet | `concurrency.test.ts` › *a locked hot wallet does not block another wallet* |
| Sem read → calculate → update solto (§5) | lock + `UPDATE … WHERE version = $esperada` | `concurrency.test.ts` › *hot wallet*; `schema.test.ts` › *version moves by +1* |
| Garantias no schema (§5, §6) | tabela completa na §4.5 | `schema.test.ts`: cada garantia tem um teste que tenta violá-la |
| Cenário 2 × 80,00 sobre 100,00 (§8) | `WagerEngine.apply` com a wallet travada | `concurrency.test.ts` › *mandatory scenario* (25×); `test:e2e` (entre 2 instâncias) |
| ≥ 3 instâncias (§8) | Compose com `app-1..3`; nada depende de instância única | `concurrency.test.ts` › *multiple OS processes*; `test:e2e` |
| Regras BET/WIN/LOSS/REFUND/ROLLBACK (§7) | `WagerTransaction.validateAgainst`, `WagerEngine.evaluate` | `transaction-rules.test.ts`; `engine.test.ts` › *REFUND / ROLLBACK* |
| Referências fora de ordem (§7.1) | `PENDING_REFERENCE` + `ReferenceRetrier` com backoff | `engine.test.ts` › *out-of-order references*; `concurrency.test.ts` › *out-of-order delivery* |
| Reconciliação (§9) | uma instrução SQL, num snapshot só | `engine.test.ts` › *reconciliation*; `test:e2e` |
| Status HTTP distintos (§9) | `http-mapping.ts`, um filtro de exceção único | `http-mapping.test.ts`; `test:e2e` |
| Inbox, ack após commit, retry/DLQ (§10) | `WagerMessageHandler`, `SqsConsumer` | `message-handler.test.ts`; `sqs.integration.test.ts` |
| Worker morto entre commit e ack (§13) | inbox + idempotência absorvem a reentrega | `concurrency.test.ts` › *SIGKILLed AFTER commit and BEFORE ack* |
| SIGTERM com mensagem em andamento (§10) | `SqsConsumer.stop()` | `sqs-shutdown.integration.test.ts` |
| Publishers concorrentes (§11) | `FOR UPDATE SKIP LOCKED` | `concurrency.test.ts` › *three publishers on the same outbox* |
| Reinício com consistência final (§13) | — | `concurrency.test.ts` › *service killed mid-flight, restarted…* |
| Logs, métricas, health (§12) | `JsonLogger`, `MetricsRegistry`, `/health/live`, `/health/ready` | `observability.test.ts`; `test:e2e` |
| Invariante final `wallet.balance == ledger` (§13) | `assertBalanceMatchesLedger` | chamado ao fim de todos os testes de concorrência |

---

## 2. Visão geral e camadas

```
 HTTP (NestJS) ─────┐
 SQS consumer ──────┼──> WagerEngine ──> UnitOfWork ──> PostgreSQL
 Reference worker ──┘    (único caso       (UMA transação   wallets · wager_transactions · wallet_ledger_entries
                          de escrita)       SQL por operação) inbox_messages · outbox_messages
                                                                   │
                                            OutboxPublisher <──────┘  (lê só o que foi commitado)
                                                   │
                                                   └──> SQS wager-events.fifo
```

As dependências apontam para dentro. O domínio não importa NestJS, ORM nem AWS.

| Camada | Pasta | Conteúdo | Por que existe |
|---|---|---|---|
| Domínio | `src/domain` | `Money`, `Wallet`, `WagerTransaction`, `WalletLedgerEntry`, `InboxMessage`, `OutboxMessage`, eventos, `FailureCode` | As regras financeiras ficam testáveis sem banco, e as invariantes ficam encapsuladas nas classes (§6.0 do desafio) |
| Aplicação | `src/application` | `WagerEngine`, `WagerQueries`, `OutboxPublisher`, `ReferenceRetrier`, validação, hash, **portas** | Orquestra os casos de uso sem conhecer a tecnologia; as portas permitem testar com PostgreSQL real e trocar o transporte |
| Infraestrutura | `src/infrastructure` | MikroORM (mapeamento `EntitySchema`, repositórios, unit of work), migrador, SQS, NestJS, logs, métricas | Adaptadores concretos; é a única camada que conhece banco, broker e HTTP |

**Por que só três camadas, e não DDD completo com módulos por contexto:** há um único contexto (wagering) e um único agregado que muda saldo (a
wallet). Mais divisão só traria indireção, sem isolar nada de verdade.

---

## 3. O caminho de uma operação

Uma `BET` chegando por HTTP ou SQS:

```mermaid
sequenceDiagram
    participant P as Provedor (HTTP ou SQS)
    participant E as WagerEngine
    participant DB as PostgreSQL (1 transação)
    participant O as OutboxPublisher
    participant Q as SQS wager-events

    P->>E: submit(cmd, Idempotency-Key)
    E->>DB: BEGIN
    E->>DB: [SQS] INSERT inbox ON CONFLICT DO NOTHING
    E->>DB: busca pela chave (sem lock): replay? devolve o resultado original
    E->>DB: SELECT wallet FOR UPDATE (lock só desta wallet)
    E->>DB: busca de novo (um gêmeo pode ter commitado enquanto esperávamos)
    E->>DB: INSERT transação ON CONFLICT DO NOTHING
    E->>E: regras (player, moeda, referência, saldo)
    E->>DB: UPDATE wallet WHERE version = esperada
    E->>DB: INSERT ledger · UPDATE transação · INSERT outbox
    E->>DB: COMMIT (triggers diferidos conferem saldo = ledger)
    E-->>P: 201 / ack da mensagem SQS
    O->>DB: SELECT outbox FOR UPDATE SKIP LOCKED
    O->>Q: publica (MessageDeduplicationId = eventId)
    O->>DB: marca publicado · COMMIT
```

**E se o processo morrer?** Cada ponto de falha tem uma resposta definida:

| Onde morre | O que fica no banco | O que acontece depois |
|---|---|---|
| Antes do COMMIT | Nada: rollback de tudo (inbox, saldo, ledger, transação, evento) | O provedor reenvia ou o SQS reentrega, e a operação é processada pela primeira vez |
| Depois do COMMIT, antes do ack/resposta | Tudo confirmado | A reentrega bate no inbox ou na idempotency key e vira **replay**: devolve o resultado original sem mover saldo |
| Publisher morre antes de publicar | Evento pendente no outbox; o lock some com a conexão | Outra instância pega a linha (`SKIP LOCKED`) e publica |
| Publisher morre depois de publicar, antes do COMMIT | Evento ainda pendente | É republicado com o **mesmo `eventId`**: duplicação possível e segura (§4.11) |

---

## 4. Decisões

### 4.1 Money

**O desafio pede:** nada de `number`/float; string decimal com 2 casas; rejeitar NaN, Infinity, notação científica, valor vazio, mais de 2 casas e negativos na entrada;
o domínio não pode depender de tipos do ORM.

**Feito:** `Money` guarda um `bigint` em **centavos** (escala fixa 2). O parser de entrada é uma regex estrita: `^\d{1,15}(\.\d{1,2})?$`.
No banco, são duas colunas, `amount numeric(20,2)` e `currency char(3)`. O valor entra e sai como **string** e nunca passa por `number`: no
caminho do ORM, pelo tipo customizado `DecimalAmountType` (§4.2), que recusa um `number`; no SQL nativo da reconciliação, por `::text`.

**Por quê:** com escala fixa, inteiro em centavos é a representação exata mais simples, sem biblioteca de decimal (o esqueleto do desafio sugere
`Decimal`). Comparar, somar e subtrair inteiros não tem arredondamento a decidir. A regex rejeita na fronteira tudo o que o desafio lista,
porque `1e3`, `NaN`, `-5` e `1.005` simplesmente não casam com ela.

**Multimoeda:** o desafio permite assumir só BRL, desde que o modelo continue multimoeda. Continua: uma wallet por `playerId + currency` (o
mesmo jogador pode ter BRL e USD), toda conta entre moedas diferentes lança `CurrencyMismatchError` no `Money`, e uma operação em moeda diferente
da wallet é **rejeitada e gravada** com `CURRENCY_MISMATCH`. Testado em `money.test.ts` e `engine.test.ts`.

**Custo:** teto de 15 dígitos inteiros (a coluna comporta 18). Multimoeda com escalas diferentes de 2 (JPY, BHD) exigiria escala por moeda.

### 4.2 ORM e estratégia transacional

**O desafio pede:** MikroORM (preferencial) ou TypeORM, com a escolha, o mapeamento do Money e a estratégia transacional justificados.

**Feito: MikroORM, com o modelo de persistência separado do domínio.**

| Camada | O que é | Onde |
|---|---|---|
| Domínio | `Wallet`, `WagerTransaction`, … com construtor privado, invariantes e `rehydrate`. Não conhece o ORM | `src/domain` |
| Modelo de persistência | Registros simples (`WalletRecord`, `WagerTransactionRecord`, …) mapeados com **`EntitySchema`**, sem decorators | `orm/entities.ts` |
| Tipo do Money | `DecimalAmountType`: `numeric(20,2)` ↔ string decimal. **Recusa um `number`** dos dois lados | `orm/decimal-amount.type.ts` |
| Mappers | Registro → domínio sempre via `rehydrate` + `Money.from`; domínio → registro via `toString()` | `orm/mappers.ts` |
| Unit of Work | Cada operação = `orm.em.fork().transactional(...)`: um EntityManager novo (identity map vazio) e uma transação SQL | `orm/orm-unit-of-work.ts` |

**Como cada operação usa o ORM** (`orm/orm-repositories.ts`):

| Operação | Recurso do MikroORM | Por quê |
|---|---|---|
| Leituras (wallet, transação, inbox, ledger paginado) | `em.find` / `em.findOne`, Identity Map da unidade de trabalho | Mapeamento e conversão de tipos pelo ORM |
| **Lock da wallet** | `em.findOne(…, { lockMode: LockMode.PESSIMISTIC_WRITE, refresh: true })` → `SELECT … FOR UPDATE` | É o lock por linha da §4.3; `refresh` relê o saldo depois que o lock é concedido |
| Lançamento no ledger | Unit of Work: `em.create` + `em.flush()` **explícito** | O lançamento precisa existir (e passar pelo trigger de encadeamento) antes do próximo passo |
| Inserção idempotente (transação, inbox, wallet, outbox) | QueryBuilder: `insert(…).onConflict(…).ignore()` → `INSERT … ON CONFLICT DO NOTHING` | O conflito precisa ser absorvido **na instrução**. Um `INSERT` que falha aborta a transação inteira no PostgreSQL, então não dá para "tentar e capturar o erro" |
| Gravação do saldo | QueryBuilder: `update(…).where({ id, version: esperada })` | A condição de versão **é** o mecanismo de correção; um flush implícito geraria `UPDATE … WHERE id` sem a guarda |
| Mudança de estado da transação/outbox/inbox | QueryBuilder `update` | Grava só as colunas mutáveis, explicitamente |

**SQL nativo só onde o ORM não chega** (pela mesma conexão e transação do EntityManager):
- **relógio do banco** (`now()`): "vencido" é avaliado pelo mesmo relógio em todas as instâncias (retry de referências, acordar dependentes, outbox);
- **`FOR UPDATE SKIP LOCKED`** no claim do outbox. O SQL devolve só os ids travados, e as linhas são carregadas pelo ORM;
- **reconciliação**: uma única instrução, ou seja, um único snapshot MVCC. Duas consultas pelo ORM seriam dois snapshots e poderiam acusar uma
  divergência que nunca existiu.

**Por quê:**
- **Por que separar registro e domínio, em vez de mapear o domínio direto:** o desafio exige construtor privado e reidratação por `rehydrate`
  (§6.0) e um domínio sem tipos do ORM (§6.1). Se o ORM hidratasse as classes de domínio, ele as instanciaria por fora das factories e passaria a
  controlar os campos privados (`_balance`, `_status`). Com registros, o ORM cuida de mapeamento, tipos e identity map, e o domínio continua sendo
  a única porta para o estado.
- **Por que as escritas são explícitas, e não flush implícito de entidades alteradas:** neste sistema a forma da escrita é a correção. O
  `ON CONFLICT` arbitra a idempotência e o `WHERE version` impede o *lost update*. Um flush automático trocaria essas instruções por outras sem as
  guardas e esconderia exatamente o que o desafio avalia: quem trava o quê, e quando. Depois de uma escrita pelo QueryBuilder, a cópia gerenciada
  da linha é retirada do identity map, para nunca servir um estado antigo.

**Custo:**
- Existem dois modelos (registro e domínio) e um mapper entre eles. É código a mais, mas é mecânico e fica concentrado num arquivo.
- **CPU:** o ORM acrescenta trabalho de JavaScript por operação (montar consultas, hidratar registros), sem mudar as instruções SQL. É um custo
  que se dilui com mais instâncias, e foi aceito em troca de usar o ORM que o desafio pede.

**Migrations:** SQL versionado (`migrations/NNNN_nome.up.sql` / `.down.sql`) com um migrador próprio, que usa a tabela `schema_migrations`, aplica
cada migration na sua transação e usa `pg_advisory_xact_lock` para que várias instâncias subindo juntas não apliquem duas vezes. Escolhi SQL puro
porque triggers, constraint triggers e índices únicos parciais são o centro do desenho, e o gerador de migrations do ORM não os expressa.
Testado: `up → down → up` e 4 migradores concorrentes.

### 4.3 Concorrência

**O desafio pede:** correção com apostas disputando o mesmo saldo, vários workers na mesma wallet, wallets em paralelo e 3 ou mais instâncias.
A estratégia é livre, mas justificada.

**Feito:** lock pessimista por linha, `UPDATE` guardado por versão e constraints como rede de segurança.

1. Toda mudança de saldo acontece com `SELECT … FROM wallets WHERE id = $1 FOR UPDATE`. O lock é **por wallet**, nunca global.
2. O `UPDATE` é `WHERE id = $1 AND version = $esperada`. Se afetar 0 linhas, vira erro transitório. Com o lock isso nunca dispara, mas torna
   impossível um *lost update* silencioso se alguém remover o lock no futuro.
3. Se mesmo assim algo passar, o banco recusa o estado (§4.5).

**Por que pessimista, e não otimista:** numa wallet com muito tráfego (um jogador apostando rápido, um provedor reenviando em rajada), o otimista
faz N-1 de N tentativas perderem a cada rodada. Isso gera uma tempestade de retries, latência imprevisível e um limite de tentativas que pode
estourar. Com o lock, a fila é o próprio PostgreSQL: cada operação é feita uma vez, em ordem, e o cenário obrigatório (2 × 80,00 sobre 100,00)
se resolve deterministicamente na primeira tentativa.

**Custo:** o throughput **por wallet** fica limitado à duração de uma transação (alguns ms). Wallets diferentes escalam em paralelo. Medido na §7.

**Anti-deadlock:**
- **Ordem fixa de locks:** sempre `wallet → linhas de transação`, inclusive no worker de referências, que trava a wallet antes da linha pendente.
- **Sem locks cruzados:** acordar dependentes (`wakeDependents`) só mexe em linhas da **mesma** wallet, que já está travada.
- **Espera limitada:** `lock_timeout` (`DB_LOCK_TIMEOUT_MS`, padrão 5 s). Estouro, deadlock ou falha de serialização viram
  `TransientInfrastructureError`, que resulta em HTTP 503 ou retry no SQS, e são contados em `wager_lock_conflicts_total`.

**Replays não pegam o lock:** a primeira busca pela idempotency key é feita sem lock, então repetir algo já concluído nunca toca a linha da
wallet. Depois do lock há uma segunda busca, que pega o gêmeo concorrente que commitou enquanto esperávamos.

### 4.4 Idempotência

**O desafio pede:** o header `Idempotency-Key` é obrigatório e é a fonte da verdade; `payloadHash` é o hash do JSON canônico dos campos de negócio,
com algoritmo documentado; requisição idêntica é replay, e mesma chave com payload diferente é conflito.

**Feito:**
- `payloadHash = SHA-256 (hex minúsculo)` do **JSON canônico** (chaves ordenadas recursivamente, sem espaços, `undefined` omitido) de:
  `providerId, externalTransactionId, playerId, walletId, roundId, gameId, kind, money{amount normalizado a 2 casas, currency}, referenceExternalTransactionId | null`.
  O header, o `messageId`, timestamps e metadados de transporte **não** entram. `"25"` e `"25.00"` geram o mesmo hash, porque o valor é normalizado
  pelo `Money` antes.
- A decisão acontece dentro do `WagerEngine.apply`:
  - chave existente e mesmo hash → **replay**: devolve o resultado original, **incluindo o saldo observado na época** (`observed_balance`), com
    `idempotentReplay: true`;
  - chave existente e hash diferente → `IdempotencyConflictError` (HTTP 409 ou DLQ). **Nunca** é replay;
  - mesmo `(providerId, externalTransactionId)` sob **outra** chave → também conflito. Sem isso, o mesmo fato do provedor poderia ser aplicado
    duas vezes com chaves diferentes.
- A garantia está no schema: `UNIQUE(idempotency_key)` e `UNIQUE(provider_id, external_transaction_id)`. Duas instâncias inserindo ao mesmo
  tempo: o banco escolhe uma (`ON CONFLICT DO NOTHING`) e a outra vira replay ou conflito. Não há cache em memória.

**Por que guardar o saldo observado:** o desafio pede que a repetição devolva "o resultado original, incluindo o saldo observado naquele
momento". Recalcular a partir do saldo atual devolveria outro número a cada repetição.

### 4.5 Garantias aplicadas no schema

**O desafio pede:** unicidade, imutabilidade e não negatividade aplicadas **no banco**, não só no código.

| Garantia | Mecanismo |
|---|---|
| Saldo nunca negativo | `CHECK (balance >= 0)`; `balance_before/after >= 0` no ledger |
| Uma wallet por `playerId + currency` | `UNIQUE (player_id, currency)` |
| Idempotência | `UNIQUE (idempotency_key)`, `UNIQUE (provider_id, external_transaction_id)` |
| Ledger imutável | triggers `BEFORE UPDATE OR DELETE` e `BEFORE TRUNCATE` levantam exceção |
| Aritmética do lançamento | `CHECK (before ± amount = after)` conforme a direção; `amount > 0` |
| Encadeamento do ledger | trigger `ledger_chain`: `balance_before` = `balance_after` do lançamento anterior (ou 0); moeda e wallet coerentes com a transação |
| Um lançamento por wallet/transação; uma versão = um lançamento | `UNIQUE (wallet_id, transaction_id)`, `UNIQUE (wallet_id, wallet_version)` |
| **Saldo ≡ ledger** | constraint trigger `DEFERRABLE INITIALLY DEFERRED`: no COMMIT, `wallets.balance/version` precisam bater com o último lançamento (ou 0/1 sem lançamentos) |
| `version` só muda com o saldo, sempre +1 | trigger `BEFORE UPDATE` em `wallets` |
| Wallet sem DELETE; identidade imutável | triggers |
| Transação terminal não muda; payload imutável | trigger `BEFORE UPDATE` em `wager_transactions` |
| Uma reversão por referência | índice único parcial `(reference_transaction_id) WHERE kind IN ('REFUND','ROLLBACK') AND status = 'PROCESSED'` |
| `REFUND`/`ROLLBACK` exigem referência | `CHECK` por `kind` |
| Forma coerente por status (REJECTED ⇒ `failure_code`) | `CHECK wager_tx_status_shape` |

**Por que o "saldo ≡ ledger" é diferido:** dentro da transação, a wallet e o lançamento são gravados em sequência, então por um instante eles
divergem. Checar no COMMIT, e não a cada instrução, é o que permite exigir a igualdade sem impor uma ordem artificial de escrita.

Cada linha desta tabela tem um teste em `test/integration/schema.test.ts` que **tenta violá-la** diretamente com SQL, contornando a aplicação.

### 4.6 Modelo de domínio e máquina de estados

**O desafio pede:** construtor privado com factories (`create`/`from`/`rehydrate`); a reidratação não revalida transições; estados terminais
imutáveis; transições explícitas e documentadas.

**Feito:** todas as entidades seguem esse padrão. `WalletLedgerEntry` não tem nenhum método que altere estado, então a imutabilidade é
estrutural, e a factory valida a aritmética (`isBalanced`). `IntegrationEvent` é abstrata, com uma subclasse por evento, e o `eventType` e a
`version` ficam no tipo.

```
            ┌──────────────► PROCESSED   (terminal)
  PENDING ──┼──────────────► REJECTED    (terminal, failureCode)
            ├──────────────► FAILED      (terminal, failureCode = INTERNAL_ERROR)
            └─► PENDING_REFERENCE ─┬────► PROCESSED
                   ▲ │ (nova falta) ├────► REJECTED
                   └─┘              └────► FAILED
```

Uma transição fora dessas, inclusive qualquer uma a partir de um estado terminal, lança `InvalidTransactionStateError`: é erro de programação,
não caminho de negócio. O banco também recusa `UPDATE` em linha terminal.

**Assinaturas adaptadas** (o desafio permite, desde que as garantias se mantenham):

| Diferença em relação ao esqueleto | Por quê |
|---|---|
| `Wallet.debit/credit` **devolvem o `WalletLedgerEntry`** | Não existe como mudar o saldo sem receber o lançamento que o explica |
| `markProcessed` e `reject` recebem o saldo observado (`observedBalance`) | O replay precisa devolver o saldo **daquele momento** (§4.4) |
| `markPendingReference(nextAttemptAt)` e `recordReferenceMiss`, com `referenceAttempts` persistido | O backoff da §4.9 é estado da transação no banco, não memória do worker |
| `WalletLedgerEntry.walletVersion` | Encadeia o ledger com a versão da wallet: `UNIQUE (wallet_id, wallet_version)` |

Os demais acréscimos são auxiliares: `createOpening` (porque `create` recusa `OPENING`), `validateAgainst(reference)` com as regras do §7 do
desafio e `now` opcional nas factories, para os testes controlarem o tempo.

### 4.7 Regras de negócio e interpretações

Implementadas conforme o §7 do desafio. Onde o enunciado deixa espaço, a decisão foi esta:

| Ponto | Decisão | Por quê |
|---|---|---|
| "Uma referência não pode ser revertida duas vezes **pelo mesmo tipo** de operação" | **Mais restritivo:** uma referência é revertida **no máximo uma vez, por qualquer** REFUND ou ROLLBACK | Pela leitura literal, `BET → REFUND → ROLLBACK(BET)` seria permitido e devolveria o valor da aposta **duas vezes**. Isso quebra a invariante global "não duplicar créditos" (§3 do desafio), que prevalece |
| ROLLBACK de REFUND | Permitido; o ROLLBACK debita | O desafio lista REFUND como referência válida de ROLLBACK |
| Sentido do ROLLBACK | O inverso da referência: de BET credita, de WIN ou REFUND debita | "inverso da referência" (tabela do §7) |
| ROLLBACK que deixaria saldo negativo | `REJECTED` + `REVERSAL_WOULD_OVERDRAW`, diferente de `INSUFFICIENT_FUNDS` | O desafio pede um código distinto: para o operador, "aposta sem saldo" e "não dá para estornar um prêmio" são situações diferentes |
| `WIN` com valor zero e `LOSS` | `PROCESSED` sem lançamento e **sem** incrementar `version`; emite `WagerTransactionProcessed` (`balanceChanged: false`), não `WalletBalanceChanged` | "version incrementa somente quando o saldo muda"; "WalletBalanceChanged somente quando o saldo muda" |
| WIN/LOSS com referência | Opcional; se vier, é validada (mesma rodada, wallet, player, moeda) e pode ficar `PENDING_REFERENCE` | "WIN pode referenciar a BET da mesma rodada" |
| Valor de REFUND/ROLLBACK | Igual ao da referência e `> 0` | Reversão parcial está fora do escopo |
| Referência `REJECTED`/`FAILED` | `REFERENCE_NOT_PROCESSED` | Só se reverte algo `PROCESSED` |
| `playerId` ≠ dono da wallet; moeda ≠ moeda da wallet | **Rejeição persistida** (`PLAYER_MISMATCH`, `CURRENCY_MISMATCH`) | Fica auditável e o provedor recebe um código estável |
| Wallet inexistente | 404 / DLQ, **sem** persistir nada | Não há onde ancorar o registro (`wallet_id` é FK) |
| Resposta de uma transação ainda `PENDING_REFERENCE` | `balance: null` | Ainda não existe saldo "observado" |
| Wallet duplicada | 409, sem idempotência por chave | O desafio especifica conflito |
| Quando usar `FAILED` | Só quando uma mensagem SQS esgota as tentativas por erro **inesperado**: o registro é gravado e a mensagem vai à DLQ. Nunca move saldo | O provedor consegue consultar um desfecho definitivo em vez de uma lacuna |
| `OPENING` | Interno: rejeitado na validação de HTTP e SQS, e o `providerId` `internal` é reservado | "OPENING não pode ser submetido pela API nem pela fila" |

### 4.8 Códigos de falha

**O desafio pede:** um `failureCode` estável e legível por máquina, suficiente para o provedor decidir se reenvia, corrige o payload ou desiste.

**Feito:** cada código vem com uma `resolution` explícita na resposta, para o provedor decidir sem interpretar texto. O contrato é estável:
códigos só são adicionados, nunca renomeados.

| Código | Quando | `resolution` |
|---|---|---|
| `INSUFFICIENT_FUNDS` | BET sem saldo | `RESUBMIT_AS_NEW_TRANSACTION` (o id rejeitado é final) |
| `REVERSAL_WOULD_OVERDRAW` | ROLLBACK cujo débito deixaria saldo < 0 | `RESUBMIT_AS_NEW_TRANSACTION` |
| `REFERENCE_NOT_FOUND` | A referência não chegou dentro da política (§4.9) | `RESUBMIT_AS_NEW_TRANSACTION` |
| `REFERENCE_NOT_PROCESSED` | A referência terminou `REJECTED`/`FAILED` | `GIVE_UP` |
| `REFERENCE_MISMATCH` | Outro player, wallet, moeda ou rodada | `CORRECT_PAYLOAD` |
| `INVALID_REFERENCE_KIND` | Por exemplo, REFUND de um WIN | `CORRECT_PAYLOAD` |
| `REFERENCE_AMOUNT_MISMATCH` | Valor diferente do da referência | `CORRECT_PAYLOAD` |
| `ALREADY_REVERSED` | A referência já foi revertida | `GIVE_UP` |
| `PLAYER_MISMATCH` / `CURRENCY_MISMATCH` | Operação incompatível com a wallet | `CORRECT_PAYLOAD` |
| `INTERNAL_ERROR` | Só em `FAILED` | `GIVE_UP` (contatar o operador) |

**Por que "o id rejeitado é final":** se o mesmo `externalTransactionId` pudesse virar `PROCESSED` depois de um `REJECTED`, a idempotência
deixaria de devolver sempre o mesmo resultado para a mesma requisição. O provedor reenvia como uma transação nova.

### 4.9 Referências fora de ordem

**O desafio pede:** referência ausente → `PENDING_REFERENCE`; reprocessar com backoff exponencial num worker agendado; limite justificado; ao
esgotar, `REJECTED` com um código próprio e evento publicado.

**Feito:**
- `REFUND`, `ROLLBACK`, `WIN` ou `LOSS` cuja referência não existe (ou ainda não terminou) ficam `PENDING_REFERENCE` e emitem
  `WagerTransactionPendingReference`.
- **Worker:** cada instância roda um `ReferenceRetrier`, que busca as pendentes vencidas e chama `engine.retryPendingReference`. Esse método trava
  a wallet e depois a linha, com a condição "ainda pendente e vencida". N workers sobre as mesmas linhas aplicam **uma** vez (testado com 3 em
  paralelo).
- **Acordar cedo:** quando a referência chega (`PROCESSED` **ou** `REJECTED`), `wakeDependents` torna as dependentes da mesma wallet vencidas na
  hora, sem esperar o backoff.
- **Política:** `base · 2^(n-1)`, com base 2 s, teto 300 s e **8 verificações** no total (a 1ª na submissão). As esperas são de 2, 4, 8, 16, 32, 64 e
  128 s, **~254 s (≈ 4 min)** ao todo. Ao esgotar: `REJECTED` + `REFERENCE_NOT_FOUND` + evento `WagerTransactionRejected`. Tudo é configurável por
  variável de ambiente.

**Por que ~4 minutos:** provedores costumam reordenar mensagens em escala de milissegundos a segundos e reenviar em minutos. Quatro minutos cobrem
o caso realista sem deixar uma transação com dinheiro "em dúvida" por horas, o que também atrasaria a resposta definitiva ao provedor.

**Custo:** sem jitter, para manter os testes determinísticos; com muitas instâncias, vale adicionar. O agendamento usa o relógio da aplicação e o
vencimento usa o do banco, então uma diferença de relógio entre instâncias desloca o agendamento em segundos.

### 4.10 SQS e inbox

**O desafio pede:** reutilizar o caso de uso do HTTP; inbox persistente por `(consumerName, messageId)`; ack só depois do commit; distinguir erro
de negócio, transitório e permanente; limite de tentativas antes da DLQ; SIGTERM; reentrega sem duplicar efeitos.

**Feito:** o `SqsConsumer` faz long polling e chama o `WagerMessageHandler`, que chama o mesmo `WagerEngine.submit` do HTTP.

| Resultado | Ação | Exemplos |
|---|---|---|
| `ACK` (apaga a mensagem) | só **depois** do commit | processada, replay, **rejeição de negócio**, `PENDING_REFERENCE` |
| `RETRY` | a mensagem fica na fila, com visibility = backoff de 1, 2, 4… até 300 s; o SQS move para a DLQ após `maxReceiveCount` | lock timeout, deadlock, queda de conexão, erro inesperado |
| `DLQ` (envia e apaga) | permanente, imediato | JSON inválido, payload inválido, `OPENING`, wallet inexistente, conflito de idempotência |

- **Rejeição de negócio é `ACK`:** uma transação `REJECTED` é uma resposta final e persistida. Retentar não muda nada e só atrasaria o grupo FIFO.
- **Deduplicação em dois níveis:** pelo `messageId` (inbox, na **mesma transação** do efeito financeiro) e pela idempotency key (quando o produtor
  reenvia o mesmo fato com outro `messageId`). Um `messageId` reutilizado com outro payload é conflito.
- **Última tentativa com erro inesperado:** `recordFailed` grava a transação como `FAILED` antes de mandar a mensagem à DLQ.
- **FIFO:** `MessageGroupId = walletId`. As mensagens de um grupo são processadas em sequência e grupos diferentes em paralelo. Se uma mensagem do
  grupo não recebe ack, o resto do lote daquele grupo é devolvido com visibilidade 0, para preservar a ordem. **A ordem do broker é otimização;
  a correção vem do banco**, como pede o desafio.
- **SIGTERM:** interrompe o long poll, **termina as mensagens em andamento** (commit e ack), devolve com visibilidade 0 as recebidas e não iniciadas,
  para os pollers, fecha o HTTP e por último o pool de conexões (`beforeApplicationShutdown` → fechamento → `onApplicationShutdown`).

**Custo:** uma mensagem que falha repetidamente bloqueia o próprio grupo FIFO (a wallet dela) até ir para a DLQ. É o preço de preservar a
ordem por wallet.

### 4.11 Transactional outbox

**O desafio pede:** evento atômico com o efeito financeiro; publishers concorrentes sem perder nem duplicar indefinidamente; recuperar a
publicação quando o processo morre depois do commit; duplicação segura para o consumidor.

**Feito:**
- O evento é inserido em `outbox_messages` (`id = eventId`) na **mesma transação** do efeito. Nada é publicado antes do commit, por construção:
  o publisher só enxerga linhas já commitadas.
- O `OutboxPublisher` usa `SELECT … FOR UPDATE SKIP LOCKED`, então vários publishers nunca pegam a mesma linha. A transação dura o lote inteiro:
  se um publisher **morre**, os locks somem e outra instância assume.
- Uma falha de publicação incrementa `attempts` e agenda a próxima tentativa com backoff exponencial (1 s … 60 s). O evento **nunca é descartado**.
- **Duplicação inevitável em at-least-once:** se o broker aceitou e o processo morreu antes do commit, o evento é republicado com o **mesmo
  `eventId`**. A mitigação é `MessageDeduplicationId = eventId`, que absorve a duplicata na janela de 5 min do SQS FIFO. Fora dela, **os
  consumidores devem deduplicar por `eventId`**, e o envelope existe para isso.
- **Ordem:** `MessageGroupId = walletId`, e `walletVersion` vai no payload para o consumidor poder ordenar. Com vários publishers e falhas, a ordem
  global de publicação **não** é garantida.

**Eventos:** `WagerTransactionProcessed` (inclui LOSS), `WagerTransactionRejected`, `WalletBalanceChanged` (só quando o saldo muda, inclusive na
abertura da wallet) e `WagerTransactionPendingReference`. O `data` carrega `MoneyProps` (string decimal), nunca `Money`. O envelope é versionado.

**Custo:** o publisher segura uma transação durante a chamada ao SQS. É simples e correto, mas ocupa uma conexão por publisher e limita o tamanho
do lote.

### 4.12 API HTTP

**O desafio pede:** distinguir com clareza, e do mesmo jeito em todos os endpoints, payload inválido, conflito de idempotência, rejeição de
negócio, aceite pendente e falha transitória.

| Situação | Status | O provedor deve… |
|---|---|---|
| Processada agora | **201** | — |
| Replay de uma processada | **200** (`idempotentReplay: true`) | — |
| Aceita, aguardando referência | **202** | **não** reenviar |
| Rejeitada por regra de negócio (ou `FAILED`) | **422** + `failureCode` + `resolution` | seguir a `resolution` |
| Payload ou header inválido | **400** + `issues[]` | corrigir; não reenviar igual |
| Conflito de idempotência / wallet duplicada | **409** | investigar; não é replay |
| Não encontrado | **404** | — |
| Falha transitória (lock, banco, conexão) | **503** + `Retry-After` (`retryable: true`) | reenviar a **mesma** requisição |
| Erro inesperado | **500** (`retryable: true`) | reenviar é seguro: a operação é idempotente |

**Por que 422 e não 200 para rejeição de negócio:** o provedor precisa saber pelo status, sem ler o corpo, que o dinheiro **não** se moveu. Já
`GET` de uma transação `REJECTED` responde 200, porque o recurso existe e o status dele está no corpo.

O mapeamento fica num único lugar (`http-mapping.ts`, aplicado por um filtro de exceção global). Corpo de erro:
`{ error: { code, message, retryable, issues? }, correlationId }`. O `X-Correlation-Id` é aceito, se for seguro, ou gerado, e sempre volta na
resposta. O cursor do ledger é opaco e aponta para `seq`, uma coluna que só cresce, então continua estável mesmo com inserções concorrentes.

**Reconciliação** (`POST /wallets/:id/reconciliation`): uma **única** instrução SQL, ou seja, um único snapshot MVCC, compara o saldo armazenado
com `Σ(créditos − débitos)` e confere o encadeamento do ledger. Uma divergência é **sinalizada** (`consistent: false`, log de erro e a métrica
`wager_reconciliation_divergences_total`) e **nunca corrigida** automaticamente, como pede o desafio.

### 4.13 Observabilidade

- **Logs:** JSON, uma linha por evento, com `correlationId`, `messageId`, `transactionId`, `walletId` e `providerId`. O logger **esconde** as chaves
  financeiras e sensíveis (`money`, `amount`, `balance`, `payload`, `body`, `authorization`…) **em qualquer nível** do objeto logado, então valores e
  payloads nunca saem nos logs, nem aninhados. Isso é testado.
- **Métricas** Prometheus em `/metrics`: `wager_transactions_total{status,kind}`, `wager_duplicates_total`, `wager_reference_retries_total`,
  `wager_message_retries_total{reason}`, `wager_messages_dlq_total`, `wager_lock_conflicts_total{kind}`, `wager_outbox_lag_seconds`,
  `wager_outbox_published_total`, `wager_outbox_publish_failures_total`, `wager_processing_seconds` (histograma),
  `wager_reconciliation_divergences_total` e `wager_http_requests_total`. Os contadores de **resultado** (transações por status, duplicatas,
  retries de referência, eventos publicados) só são incrementados **depois** do commit, então uma tentativa que sofreu rollback não conta. Os de
  **falha** (conflitos de lock, retries de mensagem, DLQ) contam justamente a tentativa que não foi confirmada.
- **Health:** `/health/live` não toca dependências, para que uma queda do banco não faça o orquestrador reiniciar o pod à toa. `/health/ready`
  checa PostgreSQL **e** SQS com timeout de 2 s e devolve 503 se algum estiver fora.

### 4.14 Autenticação

**O desafio permite** não implementar, desde que a decisão, o desenho e o ponto de extensão fiquem documentados.

**Decisão:** não implementada. A autenticação não vale pontos, e o tempo foi para correção, concorrência e idempotência.

**Ponto de extensão no código:** `NoopAuthGuard` global (`APP_GUARD`), o decorator `@Public()` e a porta `ProviderIdentityPort` em
`src/infrastructure/auth/provider-identity.port.ts`.

**Desenho que eu adotaria:**
- **Emissão:** Keycloak (ou Zitadel) emite um JWT OIDC por *client credentials* para cada provedor.
- **Validação:** um guard confere assinatura, `exp` e `aud` contra o JWKS do IdP e extrai o `providerId` de um claim.
- **Autorização:** os controllers exigem `body.providerId === identity.providerId`, para que um provedor não opere em nome de outro.
- **Exceções:** health e `/metrics` continuam abertos. As mensagens da fila são um canal interno confiável, mas o `providerId` delas continua
  sujeito às validações de domínio.

---

## 5. Limitações e trade-offs conhecidos

| Limitação | Por que foi aceita | O que eu faria em produção |
|---|---|---|
| Wallet com muito tráfego serializa | É a garantia de correção (§4.3); wallets diferentes escalam | Particionar o saldo em sub-wallets, o que muda o modelo |
| Head-of-line no grupo FIFO quando uma mensagem falha várias vezes | Preserva a ordem por wallet | Reduzir `maxReceiveCount` e alertar sobre a idade da mensagem mais antiga |
| O publisher segura uma transação durante a chamada ao SQS | Simples e correto | Fazer o claim com lease (`locked_until`) e publicar fora da transação |
| `inbox_messages` e `outbox_messages` crescem sem limite | Fora do escopo | Job de limpeza ou particionamento por data |
| Reconciliação O(n) no tamanho do ledger | Simples e exata | Checkpoints de saldo por janela |
| Backoff de referência sem jitter | Testes determinísticos | Adicionar jitter |
| Métricas por instância | O Prometheus agrega; `wager_outbox_lag_seconds` só é atualizado por quem publica | — |
| Teto de 15 dígitos inteiros em `Money` | Suficiente para o domínio | — |
| Autenticação não implementada | Permitido pelo desafio (§4.14) | O desenho da §4.14 |
| Referência de outra wallet que ainda está pendente termina em `REFERENCE_NOT_FOUND`, e não em `REFERENCE_MISMATCH` | Não move dinheiro; só o código final é menos preciso | Rejeitar como `REFERENCE_MISMATCH` assim que a referência for encontrada em outra wallet |

**Diferenciais opcionais que ficaram de fora, de propósito:**
- **Ledger de partidas dobradas:** o desafio diz que é opcional. O ledger de entrada única, com `balance_before/after` encadeado e conferido pelo banco,
  já prova "saldo = ledger" (§4.5), que é o que o desafio avalia. Partidas dobradas exigiriam contas de contrapartida (casa, provedor) que o
  enunciado não modela.
- **OpenTelemetry e dashboard:** também opcionais. O `correlationId` percorre HTTP, SQS, worker e eventos (`causationId`), então um trace
  distribuído seria um acréscimo e não uma mudança de desenho. As métricas já saem em formato Prometheus.
- **Teste de carga:** feito (`bun run test:load`, §7).

---

## 6. Testes

| Suíte | Comando | O que cobre | Infraestrutura |
|---|---|---|---|
| Unidade | `bun run test:unit` | `Money` (escala, entradas inválidas, imutabilidade), invariantes da `Wallet`, regras por tipo, máquina de estados, hash canônico, validação, mapeamento HTTP, logger e métricas | nenhuma |
| Integração | `bun run test:integration` | cada constraint e trigger, migrations, atomicidade (crash antes do commit não deixa rastro), inbox, reconciliação, cursor, destino das mensagens (ACK/RETRY/DLQ), consumo e outbox com SQS real, **shutdown com mensagem em andamento** | PostgreSQL + MiniStack |
| Concorrência | `bun run test:concurrency` | paralelismo real (ver abaixo) | PostgreSQL |
| Ponta a ponta | `bun run test:e2e` | a stack do Compose com 3 instâncias, por HTTP e SQS (21 checks) | `docker compose up` |

**Concorrência, com paralelismo real e não mocks sequenciais:**
- o cenário obrigatório 2 × 80,00 sobre 100,00, repetido 25 vezes;
- a mesma aposta 50 vezes em paralelo, e a mesma mensagem SQS 30 vezes;
- 200 apostas de 1,00 numa wallet com 60,00;
- 40 wallets em paralelo, e uma wallet travada que não atrasa outra;
- **3 processos do sistema operacional** disputando a mesma wallet;
- **processo morto com SIGKILL depois do commit e antes do ack**, seguido de reentrega;
- serviço morto no meio de 400 operações e retomado por 3 instâncias;
- 3 publishers sobre o mesmo outbox;
- publisher morto antes do commit, e broker fora do ar;
- REFUND e ROLLBACK chegando antes da referência;
- lock timeout.

Todos terminam conferindo `wallet.balance == saldo reconstruído pelo ledger`.

**Shutdown:** a mensagem em andamento fica parada logo antes do COMMIT enquanto `stop()` é chamado. O teste confere que ela é concluída e que as
mensagens não iniciadas voltam para a fila na hora (o visibility timeout é longo de propósito, para que um esquecimento faça o teste falhar).

**As suítes usam a mesma persistência da produção** (os repositórios do MikroORM). As asserções leem o banco por **outro** cliente, um
observador independente do que a aplicação gravou.

**Ambiente verificado:** Bun 1.4.5, PostgreSQL 16 e MiniStack, via Docker. **136 testes, 0 falhas.**

**O que não é coberto por teste automatizado:** o sinal SIGTERM real chegando ao container **com mensagens em andamento.** O teste chama `stop()`
diretamente; o caminho sinal → hooks do Nest foi conferido com `docker compose stop` e a fila ociosa.

---

## 7. Teste de carga (`bun run test:load`)

**Ambiente:** uma máquina Windows 10 com 12 CPUs lógicas e Docker Desktop. O gerador de carga, a aplicação e o PostgreSQL 16 rodam todos nela.
**Carga:** 32 workers concorrentes, 10 s, 50 wallets, mix de 70% BET / 20% WIN / 10% LOSS e 10% de duplicatas exatas (replays).
- **Modo `engine`:** o `WagerEngine` com MikroORM e PostgreSQL, sem HTTP nem SQS, num **único processo**.
- **Modo `http`:** `POST /wagering/transactions` distribuído entre as 3 instâncias do Compose.

| Modo | Cenário | Throughput | p50 | p95 | p99 | Erros | Conflitos de lock |
|---|---|---|---|---|---|---|---|
| `engine` | sem hot wallet | 190 req/s | 158 ms | 289 ms | 404 ms | 0% | 0 |
| `engine` | 20% do tráfego em 1 wallet | 181 req/s | 47 ms | 1.445 ms | 2.035 ms | 0% | 0 |
| `http` (3 instâncias) | 20% do tráfego em 1 wallet | 211 req/s | 56 ms | 924 ms | 1.187 ms | 0% | 0 |

**Leitura dos números:**
- **O teto é CPU, não lock.** O throughput quase não muda com a wallet quente. Tudo roda numa máquina só, então os números não devem ser
  extrapolados; o desafio também não tem meta de RPS.
- **Wallet quente:** a cauda (p95/p99) cresce porque as operações daquela wallet entram em fila, que é o preço esperado da serialização por wallet
  (§4.3). O gerador espera cada resposta antes de enviar a próxima requisição, então esse efeito aparece subestimado.
- **Conflitos de lock = 0:** o `lock_timeout` nunca estourou; a espera aparece como latência, não como erro.
- **Outbox lag:** no modo `http`, o último valor medido foi de ~5,5 s sob carga. No modo `engine` não há publisher, então os eventos só se acumulam.
- **Ledger:** a invariante `saldo = ledger` foi conferida em todas as wallets ao fim de cada execução.

---

## 8. Nota sobre o processo

O projeto foi desenvolvido com apoio de IA (Claude Code). As decisões e os trade-offs estão descritos acima. A evidência de que o comportamento
corresponde a eles está nos testes da §6, que rodam contra PostgreSQL e SQS reais.
