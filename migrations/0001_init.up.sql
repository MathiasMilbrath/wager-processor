-- ============================================================================
-- 0001_init: wallets, wager transactions, immutable ledger, inbox, outbox.
-- Every guarantee of the domain (uniqueness, immutability, non-negativity,
-- wallet <-> ledger agreement) is enforced HERE, not only in application code.
-- ============================================================================

CREATE TABLE wallets (
  id          uuid PRIMARY KEY,
  player_id   uuid        NOT NULL,
  currency    char(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  balance     numeric(20,2) NOT NULL CHECK (balance >= 0),            -- never negative, exact decimal
  version     bigint      NOT NULL CHECK (version >= 1),
  created_at  timestamptz NOT NULL,
  updated_at  timestamptz NOT NULL,
  CONSTRAINT wallets_player_currency_uq UNIQUE (player_id, currency)  -- at most one wallet per player+currency
);

CREATE TABLE wager_transactions (
  id                               uuid PRIMARY KEY,
  provider_id                      text        NOT NULL,
  external_transaction_id          text        NOT NULL,
  idempotency_key                  text        NOT NULL,
  payload_hash                     text        NOT NULL,
  wallet_id                        uuid        NOT NULL REFERENCES wallets(id),
  player_id                        uuid        NOT NULL,
  round_id                         text        NOT NULL,
  game_id                          text        NOT NULL,
  kind                             text        NOT NULL CHECK (kind IN ('OPENING','BET','WIN','LOSS','REFUND','ROLLBACK')),
  amount                           numeric(20,2) NOT NULL CHECK (amount >= 0),
  currency                         char(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  reference_external_transaction_id text,
  reference_transaction_id         uuid        REFERENCES wager_transactions(id),
  correlation_id                   text        NOT NULL,
  status                           text        NOT NULL CHECK (status IN ('PENDING','PENDING_REFERENCE','PROCESSED','REJECTED','FAILED')),
  failure_code                     text,
  processed_at                     timestamptz,
  observed_balance                 numeric(20,2) CHECK (observed_balance >= 0),
  reference_attempts               integer     NOT NULL DEFAULT 0 CHECK (reference_attempts >= 0),
  next_reference_attempt_at        timestamptz,
  created_at                       timestamptz NOT NULL,
  updated_at                       timestamptz NOT NULL DEFAULT now(),

  CONSTRAINT wager_tx_idempotency_key_uq UNIQUE (idempotency_key),
  CONSTRAINT wager_tx_provider_external_uq UNIQUE (provider_id, external_transaction_id),
  -- REFUND / ROLLBACK carry a reference; BET and OPENING never do
  CONSTRAINT wager_tx_reference_by_kind CHECK (
    (kind IN ('REFUND','ROLLBACK') AND reference_external_transaction_id IS NOT NULL)
    OR (kind IN ('BET','OPENING') AND reference_external_transaction_id IS NULL)
    OR kind IN ('WIN','LOSS')
  ),
  CONSTRAINT wager_tx_status_shape CHECK (
    CASE status
      WHEN 'PROCESSED'         THEN failure_code IS NULL AND processed_at IS NOT NULL AND observed_balance IS NOT NULL
      WHEN 'REJECTED'          THEN failure_code IS NOT NULL AND observed_balance IS NOT NULL
      WHEN 'FAILED'            THEN failure_code IS NOT NULL
      WHEN 'PENDING_REFERENCE' THEN failure_code IS NULL AND next_reference_attempt_at IS NOT NULL
      ELSE failure_code IS NULL
    END
  )
);

CREATE INDEX wager_tx_wallet_idx ON wager_transactions (wallet_id);
-- reference lookups by the provider's id
CREATE INDEX wager_tx_pending_reference_idx ON wager_transactions (next_reference_attempt_at)
  WHERE status = 'PENDING_REFERENCE';
CREATE INDEX wager_tx_dependents_idx ON wager_transactions (provider_id, reference_external_transaction_id, wallet_id)
  WHERE status = 'PENDING_REFERENCE';
-- A transaction can be reverted at most once (by a REFUND or a ROLLBACK), enforced by the database.
CREATE UNIQUE INDEX wager_tx_single_reversal_uq ON wager_transactions (reference_transaction_id)
  WHERE kind IN ('REFUND','ROLLBACK') AND status = 'PROCESSED' AND reference_transaction_id IS NOT NULL;

CREATE TABLE wallet_ledger_entries (
  seq             bigint GENERATED ALWAYS AS IDENTITY,                -- stable, monotonic cursor for pagination
  id              uuid PRIMARY KEY,
  wallet_id       uuid NOT NULL REFERENCES wallets(id),
  transaction_id  uuid NOT NULL REFERENCES wager_transactions(id),
  direction       text NOT NULL CHECK (direction IN ('DEBIT','CREDIT')),
  amount          numeric(20,2) NOT NULL CHECK (amount > 0),
  currency        char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  balance_before  numeric(20,2) NOT NULL CHECK (balance_before >= 0),
  balance_after   numeric(20,2) NOT NULL CHECK (balance_after >= 0),
  wallet_version  bigint NOT NULL CHECK (wallet_version >= 1),
  created_at      timestamptz NOT NULL,
  CONSTRAINT ledger_seq_uq UNIQUE (seq),
  -- one entry per wallet per financial transaction
  CONSTRAINT ledger_wallet_tx_uq UNIQUE (wallet_id, transaction_id),
  -- every balance change is exactly one wallet version
  CONSTRAINT ledger_wallet_version_uq UNIQUE (wallet_id, wallet_version),
  CONSTRAINT ledger_balanced CHECK (
    (direction = 'CREDIT' AND balance_before + amount = balance_after)
    OR (direction = 'DEBIT' AND balance_before - amount = balance_after)
  )
);
CREATE INDEX ledger_wallet_seq_idx ON wallet_ledger_entries (wallet_id, seq);

CREATE TABLE inbox_messages (
  consumer_name text        NOT NULL,
  message_id    text        NOT NULL,
  payload_hash  text        NOT NULL,
  received_at   timestamptz NOT NULL,
  processed_at  timestamptz,
  PRIMARY KEY (consumer_name, message_id)
);

CREATE TABLE outbox_messages (
  seq             bigint GENERATED ALWAYS AS IDENTITY,
  id              uuid PRIMARY KEY,                                    -- = eventId (stable dedup identity)
  aggregate_id    text        NOT NULL,
  event_type      text        NOT NULL,
  payload         jsonb       NOT NULL,
  occurred_at     timestamptz NOT NULL,
  attempts        integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  next_attempt_at timestamptz NOT NULL,
  published_at    timestamptz,
  last_error      text
);
CREATE INDEX outbox_due_idx ON outbox_messages (next_attempt_at, seq) WHERE published_at IS NULL;
CREATE INDEX outbox_pending_seq_idx ON outbox_messages (seq) WHERE published_at IS NULL;

-- ============================================================================
-- Guards
-- ============================================================================

-- Ledger is append-only.
CREATE FUNCTION ledger_forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'wallet_ledger_entries is append-only (% not allowed)', TG_OP USING ERRCODE = 'integrity_constraint_violation';
END $$;
CREATE TRIGGER ledger_no_update_delete BEFORE UPDATE OR DELETE ON wallet_ledger_entries
  FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation();
CREATE TRIGGER ledger_no_truncate BEFORE TRUNCATE ON wallet_ledger_entries
  FOR EACH STATEMENT EXECUTE FUNCTION ledger_forbid_mutation();

-- Ledger chain: each entry starts where the previous one ended (or at 0), on a strictly higher version,
-- and its currency / ownership agree with the wallet and the transaction.
CREATE FUNCTION ledger_check_chain() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  prev_after numeric(20,2);
  prev_version bigint;
  w_currency char(3);
  t_wallet uuid;
BEGIN
  SELECT currency INTO w_currency FROM wallets WHERE id = NEW.wallet_id;
  IF w_currency IS DISTINCT FROM NEW.currency THEN
    RAISE EXCEPTION 'ledger currency % differs from wallet currency %', NEW.currency, w_currency USING ERRCODE = 'check_violation';
  END IF;
  SELECT wallet_id INTO t_wallet FROM wager_transactions WHERE id = NEW.transaction_id;
  IF t_wallet IS DISTINCT FROM NEW.wallet_id THEN
    RAISE EXCEPTION 'ledger entry wallet differs from its transaction wallet' USING ERRCODE = 'check_violation';
  END IF;
  SELECT balance_after, wallet_version INTO prev_after, prev_version
    FROM wallet_ledger_entries WHERE wallet_id = NEW.wallet_id ORDER BY wallet_version DESC LIMIT 1;
  IF NOT FOUND THEN
    IF NEW.balance_before <> 0 THEN
      RAISE EXCEPTION 'first ledger entry must start from a zero balance' USING ERRCODE = 'check_violation';
    END IF;
  ELSE
    IF NEW.wallet_version <= prev_version OR NEW.balance_before <> prev_after THEN
      RAISE EXCEPTION 'ledger chain broken for wallet % (version %, balance_before %)', NEW.wallet_id, NEW.wallet_version, NEW.balance_before
        USING ERRCODE = 'check_violation';
    END IF;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER ledger_chain BEFORE INSERT ON wallet_ledger_entries
  FOR EACH ROW EXECUTE FUNCTION ledger_check_chain();

-- Wallet rules: identity is immutable; version moves by exactly +1 iff the balance changed.
CREATE FUNCTION wallets_guard_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.id <> OLD.id OR NEW.player_id <> OLD.player_id OR NEW.currency <> OLD.currency OR NEW.created_at <> OLD.created_at THEN
    RAISE EXCEPTION 'wallet identity columns are immutable' USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  IF NEW.balance <> OLD.balance AND NEW.version <> OLD.version + 1 THEN
    RAISE EXCEPTION 'wallet version must advance by exactly 1 when the balance changes' USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.balance = OLD.balance AND NEW.version <> OLD.version THEN
    RAISE EXCEPTION 'wallet version can only change together with the balance' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER wallets_guard BEFORE UPDATE ON wallets FOR EACH ROW EXECUTE FUNCTION wallets_guard_update();

CREATE FUNCTION wallets_forbid_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'wallets cannot be deleted' USING ERRCODE = 'integrity_constraint_violation';
END $$;
CREATE TRIGGER wallets_no_delete BEFORE DELETE ON wallets FOR EACH ROW EXECUTE FUNCTION wallets_forbid_delete();

-- At COMMIT, wallet.balance/version must equal the last ledger entry (or 0 / 1 when there is none).
-- This makes "every balance change has a ledger entry (and vice versa)" a database guarantee.
CREATE FUNCTION wallet_ledger_agree() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  w_id uuid;
  w wallets%ROWTYPE;
  last_balance numeric(20,2);
  last_version bigint;
BEGIN
  IF TG_TABLE_NAME = 'wallets' THEN w_id := NEW.id; ELSE w_id := NEW.wallet_id; END IF;
  SELECT * INTO w FROM wallets WHERE id = w_id;
  SELECT balance_after, wallet_version INTO last_balance, last_version
    FROM wallet_ledger_entries WHERE wallet_id = w_id ORDER BY wallet_version DESC LIMIT 1;
  IF NOT FOUND THEN
    IF w.balance <> 0 OR w.version <> 1 THEN
      RAISE EXCEPTION 'wallet % has balance % / version % but no ledger entries', w_id, w.balance, w.version
        USING ERRCODE = 'check_violation';
    END IF;
  ELSIF w.balance <> last_balance OR w.version <> last_version THEN
    RAISE EXCEPTION 'wallet % (balance %, version %) disagrees with its ledger (balance %, version %)',
      w_id, w.balance, w.version, last_balance, last_version USING ERRCODE = 'check_violation';
  END IF;
  RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER wallets_ledger_agree AFTER INSERT OR UPDATE ON wallets
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wallet_ledger_agree();
CREATE CONSTRAINT TRIGGER ledger_wallet_agree AFTER INSERT ON wallet_ledger_entries
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wallet_ledger_agree();

-- Wager transactions: the business payload is immutable and terminal states never change.
CREATE FUNCTION wager_tx_guard_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.status IN ('PROCESSED','REJECTED','FAILED') THEN
    RAISE EXCEPTION 'transaction % is already % (terminal)', OLD.id, OLD.status USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  IF NEW.id <> OLD.id OR NEW.provider_id <> OLD.provider_id OR NEW.external_transaction_id <> OLD.external_transaction_id
     OR NEW.idempotency_key <> OLD.idempotency_key OR NEW.payload_hash <> OLD.payload_hash OR NEW.wallet_id <> OLD.wallet_id
     OR NEW.player_id <> OLD.player_id OR NEW.round_id <> OLD.round_id OR NEW.game_id <> OLD.game_id OR NEW.kind <> OLD.kind
     OR NEW.amount <> OLD.amount OR NEW.currency <> OLD.currency
     OR NEW.reference_external_transaction_id IS DISTINCT FROM OLD.reference_external_transaction_id
     OR NEW.created_at <> OLD.created_at THEN
    RAISE EXCEPTION 'transaction business payload is immutable' USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  NEW.updated_at := now();
  RETURN NEW;
END $$;
CREATE TRIGGER wager_tx_guard BEFORE UPDATE ON wager_transactions FOR EACH ROW EXECUTE FUNCTION wager_tx_guard_update();

CREATE FUNCTION wager_tx_forbid_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'wager transactions cannot be deleted' USING ERRCODE = 'integrity_constraint_violation';
END $$;
CREATE TRIGGER wager_tx_no_delete BEFORE DELETE ON wager_transactions FOR EACH ROW EXECUTE FUNCTION wager_tx_forbid_delete();
