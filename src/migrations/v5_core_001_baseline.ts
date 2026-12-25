import type { Knex } from 'knex'

// The whole v5 schema. A v4 database is never upgraded: v5 starts from an empty one.
// Entity tables come in the store's shape: `<name>_v` holds the versions, `<name>_keys` maps a text key to the entry.
// Blocks and transactions are partitioned; the applier creates the partitions.

const DEFAULT_PARTITION_STEP = 1_000_000

// Columns the store adds to an entity that can end
const DELETION = [
  'deleted bool NOT NULL DEFAULT false',
  'deleted_at numeric(21,0)',
  'deleted_height int8',
  'swept_height int8',
  'end_reason text',
  'deleted_tx_hash text',
]

const LIVE = 'valid_to IS NULL AND deleted = false'

async function createEntity(knex: Knex, name: string, columns: string[], keyed = false): Promise<void> {
  const versions = `${name}_v`
  await knex.raw(`
    CREATE TABLE ${versions} (
      entry_id int8 NOT NULL,
      valid_from int8 NOT NULL,
      valid_to int8,
      ${columns.join(',\n      ')},
      PRIMARY KEY (entry_id, valid_from)
    )
  `)
  await knex.raw(`CREATE INDEX ${versions}_cur_idx ON ${versions} (entry_id) WHERE valid_to IS NULL`)
  await knex.raw(`CREATE INDEX ${versions}_from_idx ON ${versions} (valid_from)`)
  if (!keyed) return
  const keys = `${name}_keys`
  await knex.raw(`
    CREATE TABLE ${keys} (
      key text NOT NULL,
      entry_id int8 PRIMARY KEY,
      live bool NOT NULL DEFAULT true,
      created_height int8,
      ended_height int8
    )
  `)
  await knex.raw(`CREATE UNIQUE INDEX ${keys}_live_idx ON ${keys} (key) WHERE live`)
  await knex.raw(`CREATE INDEX ${keys}_key_idx ON ${keys} (key, entry_id)`)
}

async function core(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE segments (
      seq int4 PRIMARY KEY,
      chain_id text NOT NULL,
      kind text NOT NULL CHECK (kind IN ('FIRST', 'EXPORTED')),
      initial_height int8 NOT NULL,
      genesis_time_ns int8 NOT NULL,
      genesis_hash text,
      last_height int8,
      vpr_id text
    )
  `)
  await knex.raw(`
    CREATE TABLE blocks (
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      hash text NOT NULL,
      tx_count int4 NOT NULL,
      segment int4 NOT NULL,
      PRIMARY KEY (height)
    ) PARTITION BY RANGE (height)
  `)
  await knex.raw(`
    CREATE TABLE txs (
      height int8 NOT NULL,
      idx int4 NOT NULL,
      hash text NOT NULL,
      code int4 NOT NULL,
      codespace text NOT NULL DEFAULT '',
      log text NOT NULL DEFAULT '',
      gas_wanted int8 NOT NULL DEFAULT 0,
      gas_used int8 NOT NULL DEFAULT 0,
      fee jsonb NOT NULL DEFAULT '[]'::jsonb,
      fee_payer text,
      fee_granter text NOT NULL DEFAULT '',
      declared_fee_payer text NOT NULL DEFAULT '',
      PRIMARY KEY (height, idx)
    ) PARTITION BY RANGE (height)
  `)
  await knex.raw('CREATE INDEX txs_hash_idx ON txs (hash)')

  await knex.raw(`
    CREATE TABLE activity_items (
      id int8 PRIMARY KEY,
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      origin text NOT NULL CHECK (origin IN ('GENESIS', 'TX', 'PROPOSAL', 'END_BLOCK')),
      tx_hash text,
      msg_index int4,
      proposal_id text,
      msg text,
      msg_type_url text,
      msg_type text,
      message jsonb,
      signer text,
      corporation_id text,
      event_module text,
      event_type text,
      attributes jsonb NOT NULL DEFAULT '{}'::jsonb,
      entity_type text NOT NULL,
      entity_key text NOT NULL,
      changes jsonb NOT NULL DEFAULT '{}'::jsonb,
      previous jsonb NOT NULL DEFAULT '{}'::jsonb,
      vs_ids int8[] NOT NULL DEFAULT '{}',
      corporation_ids int8[] NOT NULL DEFAULT '{}',
      corp_all bool NOT NULL DEFAULT false,
      vid_refs int8[] NOT NULL DEFAULT '{}',
      accounts text[] NOT NULL DEFAULT '{}',
      exchange_id text,
      network bool NOT NULL DEFAULT false
    )
  `)
  await knex.raw('CREATE INDEX activity_items_entity_idx ON activity_items (entity_type, entity_key, id)')
  await knex.raw('CREATE INDEX activity_items_height_idx ON activity_items (height, id)')
  // no pending list: every lookup of a long id list would scan it
  for (const column of ['vs_ids', 'corporation_ids', 'vid_refs', 'accounts']) {
    await knex.raw(
      `CREATE INDEX activity_items_${column}_idx ON activity_items USING gin (${column}) WITH (fastupdate = off)`
    )
  }
  await knex.raw(
    'CREATE INDEX activity_items_exchange_idx ON activity_items (exchange_id, id) WHERE exchange_id IS NOT NULL'
  )
  await knex.raw('CREATE INDEX activity_items_network_idx ON activity_items (id) WHERE network')
  await knex.raw('CREATE INDEX activity_items_tx_idx ON activity_items (tx_hash, id) WHERE tx_hash IS NOT NULL')
  await knex.raw('CREATE INDEX activity_items_corp_all_idx ON activity_items (id) WHERE corp_all')

  await knex.raw(`
    CREATE TABLE entity_metric_changes (
      kind text NOT NULL,
      id int8 NOT NULL,
      metric text NOT NULL,
      height int8 NOT NULL,
      value numeric(78, 0) NOT NULL,
      PRIMARY KEY (kind, id, metric, height)
    )
  `)
  // every key of one metric at a past block: the last row of each id
  await knex.raw('CREATE INDEX entity_metric_changes_scan_idx ON entity_metric_changes (kind, metric, id, height DESC)')
  // the changes of one block, for the bucket writer
  await knex.raw('CREATE INDEX entity_metric_changes_height_idx ON entity_metric_changes (height)')
  // the head read of one value by key answers from the index alone
  await knex.raw(`
    CREATE TABLE entity_metric_current (
      kind text NOT NULL,
      id int8 NOT NULL,
      metric text NOT NULL,
      value numeric(78, 0) NOT NULL,
      PRIMARY KEY (kind, id, metric) INCLUDE (value)
    )
  `)
  // sort=tu of the head and the counter bounds: every key of one metric ordered by value
  await knex.raw('CREATE INDEX entity_metric_current_value_idx ON entity_metric_current (kind, metric, value, id)')

  await knex.raw(`
    CREATE TABLE group_proposal_messages (
      proposal_id text PRIMARY KEY,
      messages jsonb NOT NULL,
      submitted_height int8 NOT NULL,
      group_policy_address text
    )
  `)

  await knex.raw(`
    CREATE TABLE resolver_work (
      id int8 GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
      height int8 NOT NULL,
      kind text NOT NULL,
      entity_type text NOT NULL,
      entity_key text NOT NULL,
      entry_id int8,
      payload jsonb NOT NULL DEFAULT '{}'::jsonb,
      done bool NOT NULL DEFAULT false,
      done_height int8
    )
  `)
  await knex.raw('CREATE INDEX resolver_work_pending_idx ON resolver_work (id) WHERE NOT done')

  // One row. partition_step is the step the tables are laid out with; the applier refuses to run with another one.
  await knex.raw(`
    CREATE TABLE indexer_state (
      id int2 PRIMARY KEY DEFAULT 1 CHECK (id = 1),
      chain_applied_height int8 NOT NULL DEFAULT 0,
      processed_height int8 NOT NULL DEFAULT 0,
      history_complete bool NOT NULL DEFAULT false,
      vpr_id text,
      is_running bool NOT NULL DEFAULT false,
      is_crawling bool NOT NULL DEFAULT false,
      stopped_at int8,
      stopped_reason text,
      last_error jsonb,
      material_from_height int8,
      processed_time_ns int8,
      processed_at_ns int8,
      partition_step int8,
      heartbeat_at_ns int8,
      node_latest_height int8
    )
  `)
  const step = Number(process.env.PARTITION_STEP || DEFAULT_PARTITION_STEP)
  if (!Number.isSafeInteger(step) || step <= 0)
    throw new RangeError(`invalid PARTITION_STEP ${process.env.PARTITION_STEP}`)
  await knex.raw('INSERT INTO indexer_state (id, partition_step) VALUES (1, ?)', [String(step)])

  // Events no handler consumed, for the closed-world audit; kind is LISTED (a module skips it) or OTHER (not a VPR module)
  await knex.raw(`
    CREATE TABLE event_skips (
      event_module text NOT NULL,
      event_type text NOT NULL,
      kind text NOT NULL CHECK (kind IN ('LISTED', 'OTHER')),
      count int8 NOT NULL,
      first_height int8 NOT NULL,
      last_height int8 NOT NULL,
      PRIMARY KEY (event_module, event_type, kind)
    )
  `)

  // One row per group execution attempt of a transaction, in event order
  await knex.raw(`
    CREATE TABLE tx_exec (
      height int8 NOT NULL,
      tx_idx int4 NOT NULL,
      seq int4 NOT NULL,
      proposal_id text NOT NULL,
      executor_result text NOT NULL,
      PRIMARY KEY (height, tx_idx, seq)
    )
  `)

  // Policy address to group, and to the corporation or council the group anchors
  await knex.raw(`
    CREATE TABLE policy_map (
      policy_address text PRIMARY KEY,
      group_id int8 NOT NULL,
      corporation_id int8,
      council bool NOT NULL DEFAULT false,
      created_height int8 NOT NULL,
      anchored_height int8,
      CHECK (NOT (council AND corporation_id IS NOT NULL))
    )
  `)
  await knex.raw('CREATE INDEX policy_map_group_idx ON policy_map (group_id)')
  await knex.raw(
    'CREATE INDEX policy_map_corporation_idx ON policy_map (corporation_id) WHERE corporation_id IS NOT NULL'
  )
}

async function params(knex: Knex): Promise<void> {
  await createEntity(knex, 'module_params_ac', ['accreditation_max_entries_per_participation int4 NOT NULL'], true)
  await createEntity(
    knex,
    'module_params_cs',
    [
      'schema_max_size text NOT NULL',
      'issuer_grantor_accreditation_validity_period_max_days int4 NOT NULL',
      'verifier_grantor_accreditation_validity_period_max_days int4 NOT NULL',
      'issuer_accreditation_validity_period_max_days int4 NOT NULL',
      'verifier_accreditation_validity_period_max_days int4 NOT NULL',
      'holder_accreditation_validity_period_max_days int4 NOT NULL',
      'presentation_validity_period_max_days int4 NOT NULL',
    ],
    true
  )
  await createEntity(
    knex,
    'module_params_ds',
    [
      'validator_node_budget text NOT NULL',
      'validator_target_uptime text NOT NULL',
      'validator_min_uptime text NOT NULL',
      'council_budget text NOT NULL',
      'foundation_budget text NOT NULL',
      'foundation_account text NOT NULL',
      'vna_holder_max_yield_rate text NOT NULL',
      'unbonding_period text NOT NULL',
      'bonding_enabled bool NOT NULL',
    ],
    true
  )
  await createEntity(knex, 'module_params_gf', ['gf_acceptance_grace_min text NOT NULL'], true)
  await createEntity(
    knex,
    'module_params_td',
    [
      'trust_deposit_rate text NOT NULL',
      'main_fiat_currency text NOT NULL',
      'tu_peg_value_genesis text NOT NULL',
      'tu_decay_rate text NOT NULL',
      'epoch_length text NOT NULL',
      'vua_reward_rate text NOT NULL',
      'vna_total_supply text NOT NULL',
      'network_gas_price text NOT NULL',
      'max_gas_per_msg_type jsonb NOT NULL',
      'pending_tu_decay_rate text',
      'epoch_length_ns text',
    ],
    true
  )
  await createEntity(
    knex,
    'module_params_vs',
    [
      'vs_registration_deposit text NOT NULL',
      'ecosystem_creation_deposit text NOT NULL',
      'vid_rotation_max_transition text NOT NULL',
      'vs_account_fee_period text NOT NULL',
    ],
    true
  )
  await createEntity(knex, 'module_params_xr', ['twap_window text NOT NULL'], true)
}

async function co(knex: Knex): Promise<void> {
  await createEntity(knex, 'corporation', [
    'id int8 NOT NULL',
    'policy_address text NOT NULL',
    'created numeric(21,0) NOT NULL',
    'language text NOT NULL',
    'vs_id int8 NOT NULL',
    'active_version int4 NOT NULL',
    'sponsor_corporation_id int8',
    'accepted_ngf_version int4 NOT NULL',
    'acceptance_deadline numeric(21,0)',
    'modified numeric(21,0) NOT NULL',
  ])
  // CO-QRY-2 filters: policy_address, vs_id, modified_after
  await knex.raw('CREATE INDEX corporation_v_policy_idx ON corporation_v (policy_address)')
  await knex.raw('CREATE INDEX corporation_v_vs_idx ON corporation_v (vs_id)')
  await knex.raw('CREATE INDEX corporation_v_modified_idx ON corporation_v (modified)')
}

async function group(knex: Knex): Promise<void> {
  await createEntity(knex, 'group_state', [
    'group_id int8 NOT NULL',
    'version int8 NOT NULL',
    'total_weight text NOT NULL',
    'metadata text NOT NULL',
    'created_at numeric(21,0) NOT NULL',
    'policy_address text NOT NULL',
    'policy_version int8 NOT NULL',
    'decision_policy jsonb NOT NULL',
    'policy_metadata text NOT NULL',
    'policy_created_at numeric(21,0) NOT NULL',
  ])
  await knex.raw('CREATE INDEX group_state_v_policy_idx ON group_state_v (policy_address)')

  await knex.raw(`
    CREATE TABLE group_members (
      id int8 GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
      group_id int8 NOT NULL,
      address text NOT NULL,
      weight text NOT NULL,
      metadata text NOT NULL,
      added_at int8 NOT NULL,
      valid_from int8 NOT NULL,
      valid_to int8
    )
  `)
  // members of a group, groups of an account (GR-QRY-2, GR-QRY-3 pending_voter), the open row of a member
  await knex.raw('CREATE INDEX group_members_group_idx ON group_members (group_id, address, valid_from)')
  await knex.raw('CREATE INDEX group_members_address_idx ON group_members (address, group_id, valid_from)')
  await knex.raw(
    'CREATE UNIQUE INDEX group_members_open_idx ON group_members (group_id, address) WHERE valid_to IS NULL'
  )

  await createEntity(knex, 'group_proposal', [
    'id int8 NOT NULL',
    'group_policy_address text NOT NULL',
    'metadata text NOT NULL',
    'proposers text[] NOT NULL',
    'submit_time numeric(21,0) NOT NULL',
    'group_version int8 NOT NULL',
    'group_policy_version int8 NOT NULL',
    'status text NOT NULL',
    'final_tally_result jsonb NOT NULL',
    'voting_period_end numeric(21,0) NOT NULL',
    'executor_result text NOT NULL',
    'messages jsonb NOT NULL',
    'title text NOT NULL',
    'summary text NOT NULL',
    'executed_height int8',
    'exec_tx_hash text',
    'council_proposal_id int8',
    'modified_at numeric(21,0) NOT NULL',
  ])
  // GR-QRY-3 filters: group_policy_address (corporation_id, council), status, proposer, modified_after,
  // council_proposal_id
  await knex.raw('CREATE INDEX group_proposal_v_policy_idx ON group_proposal_v (group_policy_address)')
  await knex.raw('CREATE INDEX group_proposal_v_status_idx ON group_proposal_v (status)')
  await knex.raw('CREATE INDEX group_proposal_v_proposers_idx ON group_proposal_v USING gin (proposers)')
  await knex.raw('CREATE INDEX group_proposal_v_modified_idx ON group_proposal_v (modified_at)')
  await knex.raw(
    'CREATE INDEX group_proposal_v_council_idx ON group_proposal_v (council_proposal_id) WHERE council_proposal_id IS NOT NULL'
  )

  // Votes survive the pruning of their proposal; `weight` is the weight the closing tally used
  await knex.raw(`
    CREATE TABLE group_votes (
      id int8 GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
      proposal_id int8 NOT NULL,
      voter text NOT NULL,
      option text NOT NULL,
      metadata text NOT NULL,
      submit_time int8 NOT NULL,
      height int8 NOT NULL,
      via_proposal_id int8,
      weight text,
      weight_height int8,
      UNIQUE (proposal_id, voter)
    )
  `)
  // GR-QRY-5: by proposal, by voter
  await knex.raw('CREATE INDEX group_votes_proposal_idx ON group_votes (proposal_id, id)')
  await knex.raw('CREATE INDEX group_votes_voter_idx ON group_votes (voter, id)')
}

async function poa(knex: Knex): Promise<void> {
  await createEntity(
    knex,
    'validator_seat',
    [
      'valoper text NOT NULL',
      'consensus_address text',
      'status text NOT NULL',
      'jailed bool NOT NULL',
      'tokens jsonb NOT NULL',
      'added_at numeric(21,0) NOT NULL',
      'added_height int8 NOT NULL',
      'add_proposal_id int8',
      'removed_at numeric(21,0)',
      'removed_height int8',
      'removal text',
      'remove_proposal_id int8',
      'unbonded_at numeric(21,0)',
      'unbonded_height int8',
      ...DELETION,
    ],
    true
  )
  // COUNCIL-QRY-2 filters: status, jailed; the staking and slashing events find the seat by valoper or consensus address
  await knex.raw('CREATE INDEX validator_seat_v_status_idx ON validator_seat_v (status)')
  await knex.raw('CREATE INDEX validator_seat_v_valoper_idx ON validator_seat_v (valoper)')
  await knex.raw('CREATE INDEX validator_seat_v_consensus_idx ON validator_seat_v (consensus_address)')

  await knex.raw(`
    CREATE TABLE validator_keys (
      consensus_address text PRIMARY KEY,
      account text NOT NULL,
      valoper text NOT NULL,
      created_height int8 NOT NULL
    )
  `)
  await knex.raw('CREATE INDEX validator_keys_account_idx ON validator_keys (account)')
  await knex.raw('CREATE INDEX validator_keys_valoper_idx ON validator_keys (valoper)')

  await knex.raw('CREATE TABLE poa_settings (key text PRIMARY KEY, value text NOT NULL)')
}

async function vs(knex: Knex): Promise<void> {
  await createEntity(knex, 'verifiable_service', [
    'id int8 NOT NULL',
    'corporation_id int8 NOT NULL',
    'vid text NOT NULL',
    'vs_account text NOT NULL',
    'msg_types text[] NOT NULL',
    'period int8',
    'spend_limit jsonb NOT NULL',
    'fee_spend_limit jsonb NOT NULL',
    'created numeric(21,0) NOT NULL',
    'modified numeric(21,0) NOT NULL',
  ])
  // VS-QRY-2 filters: corporation_id, vs_account, vid, vid_prefix, msg_type, modified_after
  await knex.raw('CREATE INDEX verifiable_service_v_corporation_idx ON verifiable_service_v (corporation_id)')
  await knex.raw(
    "CREATE INDEX verifiable_service_v_vs_account_idx ON verifiable_service_v (vs_account) WHERE vs_account <> ''"
  )
  await knex.raw('CREATE INDEX verifiable_service_v_vid_idx ON verifiable_service_v (vid text_pattern_ops)')
  await knex.raw('CREATE INDEX verifiable_service_v_msg_types_idx ON verifiable_service_v USING gin (msg_types)')
  await knex.raw('CREATE INDEX verifiable_service_v_modified_idx ON verifiable_service_v (modified)')

  await knex.raw(`
    CREATE TABLE vid_history (
      id int8 GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
      vs_id int8 NOT NULL,
      vid text NOT NULL,
      acquired_at int8 NOT NULL,
      acquired_height int8 NOT NULL,
      replaced_at int8,
      replaced_height int8,
      transition_until numeric(21,0),
      CHECK ((replaced_at IS NULL) = (replaced_height IS NULL) AND (replaced_at IS NULL) = (transition_until IS NULL))
    )
  `)
  // by entry and block (history, routing), by identifier (DID lookup), the open row of an entry
  await knex.raw('CREATE INDEX vid_history_vs_idx ON vid_history (vs_id, acquired_height, id)')
  await knex.raw('CREATE INDEX vid_history_vid_idx ON vid_history (vid, vs_id)')
  await knex.raw('CREATE UNIQUE INDEX vid_history_open_idx ON vid_history (vs_id) WHERE replaced_at IS NULL')
}

async function cs(knex: Knex): Promise<void> {
  await createEntity(knex, 'credential_schema', [
    'id int8 NOT NULL',
    'ecosystem_id int8 NOT NULL',
    'created numeric(21,0) NOT NULL',
    'archived bool NOT NULL',
    'issuer_grantor_accreditation_validity_period int4 NOT NULL',
    'verifier_grantor_accreditation_validity_period int4 NOT NULL',
    'issuer_accreditation_validity_period int4 NOT NULL',
    'verifier_accreditation_validity_period int4 NOT NULL',
    'holder_accreditation_validity_period int4 NOT NULL',
    'issuer_onboarding_mode text NOT NULL',
    'verifier_onboarding_mode text NOT NULL',
    'verifier_credential_schema_ids int8[] NOT NULL',
    'holder_onboarding_mode text NOT NULL',
    'subject_kind text NOT NULL',
    'presentation_mode text NOT NULL',
    'credential_format text NOT NULL',
    'credential_anchoring text NOT NULL',
    'presentation_validity_period int8 NOT NULL',
    'pricing_asset_type text NOT NULL',
    'pricing_asset text NOT NULL',
    'digest_algorithm text NOT NULL',
    'root_accreditation_ids int8[] NOT NULL',
    'json_schema_id text NOT NULL',
    'title text NOT NULL',
    'description text NOT NULL',
    'json_schema_digest_sri text NOT NULL',
    'ecs_kind text',
    'archived_at numeric(21,0)',
    'modified numeric(21,0) NOT NULL',
  ])
  // CS-QRY-2 filters: ecosystem_id, archived, the enums, verifier_credential_schema_id, digest, ecs_kind, modified_after
  await knex.raw('CREATE INDEX credential_schema_v_ecosystem_idx ON credential_schema_v (ecosystem_id)')
  await knex.raw('CREATE INDEX credential_schema_v_archived_idx ON credential_schema_v (archived)')
  await knex.raw('CREATE INDEX credential_schema_v_digest_idx ON credential_schema_v (json_schema_digest_sri)')
  await knex.raw(
    'CREATE INDEX credential_schema_v_ecs_kind_idx ON credential_schema_v (ecs_kind) WHERE ecs_kind IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX credential_schema_v_verifier_ids_idx ON credential_schema_v USING gin (verifier_credential_schema_ids)'
  )
  await knex.raw('CREATE INDEX credential_schema_v_modified_idx ON credential_schema_v (modified)')

  // json_schema never changes: one row per schema, outside the version rows
  await knex.raw(`
    CREATE TABLE credential_schema_json (
      schema_id int8 PRIMARY KEY,
      json_schema text NOT NULL,
      created_height int8 NOT NULL
    )
  `)
}

async function ec(knex: Knex): Promise<void> {
  await createEntity(knex, 'ecosystem', [
    'id int8 NOT NULL',
    'vs_id int8 NOT NULL',
    'created numeric(21,0) NOT NULL',
    'archived bool NOT NULL',
    'language text NOT NULL',
    'active_version int4 NOT NULL',
    'acceptance_deadline numeric(21,0)',
    'archived_at numeric(21,0)',
    'deposit jsonb',
    'modified numeric(21,0) NOT NULL',
  ])
  // ES-QRY-2 filters: archived, vs_id, corporation_id (through vs_id), modified_after
  await knex.raw('CREATE INDEX ecosystem_v_vs_idx ON ecosystem_v (vs_id)')
  await knex.raw('CREATE INDEX ecosystem_v_archived_idx ON ecosystem_v (archived)')
  await knex.raw('CREATE INDEX ecosystem_v_modified_idx ON ecosystem_v (modified)')

  await knex.raw(`
    CREATE TABLE ecosystem_vs_history (
      id int8 GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
      ecosystem_id int8 NOT NULL,
      vs_id int8 NOT NULL,
      from_at int8 NOT NULL,
      from_height int8 NOT NULL,
      until_at int8,
      until_height int8,
      transition_until numeric(21,0),
      CHECK ((until_at IS NULL) = (until_height IS NULL) AND (until_at IS NULL) = (transition_until IS NULL))
    )
  `)
  // by ecosystem and block (history, routing), by entry (vid lookup with include_former), the open row of an ecosystem
  await knex.raw(
    'CREATE INDEX ecosystem_vs_history_ecosystem_idx ON ecosystem_vs_history (ecosystem_id, from_height, id)'
  )
  await knex.raw('CREATE INDEX ecosystem_vs_history_vs_idx ON ecosystem_vs_history (vs_id, ecosystem_id)')
  await knex.raw(
    'CREATE UNIQUE INDEX ecosystem_vs_history_open_idx ON ecosystem_vs_history (ecosystem_id) WHERE until_at IS NULL'
  )
}

async function xr(knex: Knex): Promise<void> {
  await createEntity(knex, 'exchange_rate', [
    'id int8 NOT NULL',
    'base_asset_type text NOT NULL',
    'base_asset text NOT NULL',
    'quote_asset_type text NOT NULL',
    'quote_asset text NOT NULL',
    'rate numeric NOT NULL',
    'rate_scale int4 NOT NULL',
    'validity_duration int8 NOT NULL',
    'expires numeric(21,0) NOT NULL',
    'state bool NOT NULL',
    'updated numeric(21,0) NOT NULL',
    'last_feeder text',
    'created_at numeric(21,0) NOT NULL',
    'created_height int8 NOT NULL',
    'expired_marked_for numeric(21,0)',
  ])
  // XR-QRY-1/-2 filters: the pair, state, expires; the expiry source reads the earliest unfinished `expires`
  await knex.raw(
    'CREATE INDEX exchange_rate_v_pair_idx ON exchange_rate_v (base_asset_type, base_asset, quote_asset_type, quote_asset)'
  )
  await knex.raw('CREATE INDEX exchange_rate_v_state_idx ON exchange_rate_v (state)')
  await knex.raw('CREATE INDEX exchange_rate_v_due_idx ON exchange_rate_v (expires) WHERE valid_to IS NULL')

  await createEntity(
    knex,
    'exchange_rate_authorization',
    [
      'xr_id int8 NOT NULL',
      'feeder text NOT NULL',
      'expiration numeric(21,0) NOT NULL',
      'min_interval int8 NOT NULL',
      'max_deviation_bps int4 NOT NULL',
      'granted_at numeric(21,0) NOT NULL',
      'granted_height int8 NOT NULL',
      'last_update_at numeric(21,0)',
      'last_update_height int8',
      ...DELETION,
    ],
    true
  )
  // XR-QRY-1 authorizations of a rate, XR-QRY-4 filters: xr_id, feeder, only_active (expiration), include_deleted
  await knex.raw('CREATE INDEX exchange_rate_authorization_v_xr_idx ON exchange_rate_authorization_v (xr_id)')
  await knex.raw('CREATE INDEX exchange_rate_authorization_v_feeder_idx ON exchange_rate_authorization_v (feeder)')
  await knex.raw(
    'CREATE INDEX exchange_rate_authorization_v_expiration_idx ON exchange_rate_authorization_v (expiration)'
  )
}

async function gf(knex: Knex): Promise<void> {
  await createEntity(knex, 'governance_framework_version', [
    'id int8 NOT NULL',
    'ecosystem_id int8',
    'corporation_id int8',
    'created numeric(21,0) NOT NULL',
    'version int4 NOT NULL',
    'active_since numeric(21,0)',
    'acceptance_deadline numeric(21,0)',
  ])
  // Documents are keyed and ordered by the language folded to ASCII lower case, bytewise as the node orders them
  await createEntity(knex, 'governance_framework_document', [
    'id int8 NOT NULL',
    'gfv_id int8 NOT NULL',
    'created numeric(21,0) NOT NULL',
    'language text NOT NULL',
    'url text NOT NULL',
    'digest_sri text NOT NULL',
    'modified numeric(21,0)',
    `language_key text COLLATE "C" GENERATED ALWAYS AS (translate(language, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')) STORED`,
  ])
  // Version of an owner, documents of a version in language order
  await knex.raw(
    'CREATE INDEX governance_framework_version_v_ecosystem_idx ON governance_framework_version_v (ecosystem_id, version) WHERE ecosystem_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX governance_framework_version_v_owner_idx ON governance_framework_version_v (corporation_id, version) WHERE corporation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX governance_framework_document_v_language_idx ON governance_framework_document_v (gfv_id, language_key, entry_id)'
  )

  await createEntity(
    knex,
    'ecosystem_acceptance',
    [
      'ecosystem_id int8 NOT NULL',
      'corporation_id int8 NOT NULL',
      'version int4 NOT NULL',
      'accepted numeric(21,0) NOT NULL',
    ],
    true
  )
  // Acceptances of an ecosystem and of a corporation
  await knex.raw('CREATE INDEX ecosystem_acceptance_v_ecosystem_idx ON ecosystem_acceptance_v (ecosystem_id, version)')
  await knex.raw('CREATE INDEX ecosystem_acceptance_v_corporation_idx ON ecosystem_acceptance_v (corporation_id)')

  await createEntity(
    knex,
    'network_governance',
    ['network_governance_framework_versions int8[] NOT NULL', 'ngf_acceptance_deadline numeric(21,0)'],
    true
  )

  // Acceptance history: items of an ecosystem or corporation part of the key, with the version an item names
  await knex.raw(`
    CREATE INDEX activity_items_acceptance_ecosystem_idx ON activity_items ((split_part(entity_key, '/', 1)), id)
    WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_acceptance_version_idx
    ON activity_items ((split_part(entity_key, '/', 1)), (COALESCE(changes->>'version', attributes->>'version')), id)
    WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_acceptance_corporation_idx ON activity_items ((split_part(entity_key, '/', 2)), id)
    WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_network_acceptance_idx ON activity_items (entity_key, id)
    WHERE entity_type = 'CORPORATION' AND changes \\? 'accepted_ngf_version'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_network_acceptance_id_idx ON activity_items (id)
    WHERE entity_type = 'CORPORATION' AND changes \\? 'accepted_ngf_version'
  `)
}

async function de(knex: Knex): Promise<void> {
  await createEntity(
    knex,
    'delegate_authorization',
    [
      'corporation_id int8 NOT NULL',
      'delegate text NOT NULL',
      'msg_types text[] NOT NULL',
      'spend_limit jsonb NOT NULL',
      'expiration numeric(21,0)',
      'period int8',
      'accepted_cgf_version int4 NOT NULL',
      'granted_at numeric(21,0) NOT NULL',
      'granted_height int8 NOT NULL',
      ...DELETION,
    ],
    true
  )
  // DE-QRY-1 filters: corporation_id, delegate, msg_type; only_active (live, not expired) and cgf_accepted read the
  // live rows of a corporation
  await knex.raw('CREATE INDEX delegate_authorization_v_corp_idx ON delegate_authorization_v (corporation_id)')
  await knex.raw('CREATE INDEX delegate_authorization_v_delegate_idx ON delegate_authorization_v (delegate)')
  await knex.raw(
    'CREATE INDEX delegate_authorization_v_msg_types_idx ON delegate_authorization_v USING gin (msg_types)'
  )
  await knex.raw(
    `CREATE INDEX delegate_authorization_v_live_idx ON delegate_authorization_v (corporation_id, accepted_cgf_version) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX delegate_authorization_v_expiry_idx ON delegate_authorization_v (expiration) WHERE ${LIVE} AND period IS NULL AND expiration IS NOT NULL`
  )
  // GF-QRY-4 history: the acceptance items of a corporation or of a delegate, by the parts of the key
  await knex.raw(`
    CREATE INDEX activity_items_delegate_corporation_idx ON activity_items ((split_part(entity_key, '/', 1)), id)
    WHERE entity_type = 'DELEGATE_AUTHORIZATION'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_delegate_delegate_idx ON activity_items ((split_part(entity_key, '/', 2)), id)
    WHERE entity_type = 'DELEGATE_AUTHORIZATION'
  `)

  await createEntity(
    knex,
    'fee_grant',
    [
      'kind text NOT NULL',
      'grantor_corporation_id int8 NOT NULL',
      'grantee text NOT NULL',
      'msg_types text[] NOT NULL',
      'allowed_msg_type_urls text[]',
      'spend_limit jsonb NOT NULL',
      'expiration numeric(21,0)',
      'period int8',
      'granted_at numeric(21,0) NOT NULL',
      'granted_height int8 NOT NULL',
      ...DELETION,
    ],
    true
  )
  // DE-QRY-3 filters: kind, grantor_corporation_id, grantee, msg_type; only_active and allowance_present read the live
  // rows and their slots
  await knex.raw('CREATE INDEX fee_grant_v_grantor_idx ON fee_grant_v (grantor_corporation_id)')
  await knex.raw('CREATE INDEX fee_grant_v_grantee_idx ON fee_grant_v (grantee)')
  await knex.raw('CREATE INDEX fee_grant_v_kind_idx ON fee_grant_v (kind)')
  await knex.raw('CREATE INDEX fee_grant_v_msg_types_idx ON fee_grant_v USING gin (msg_types)')
  await knex.raw(`CREATE INDEX fee_grant_v_live_idx ON fee_grant_v (grantor_corporation_id, grantee) WHERE ${LIVE}`)
  await knex.raw(
    `CREATE INDEX fee_grant_v_expiry_idx ON fee_grant_v (expiration) WHERE ${LIVE} AND period IS NULL AND expiration IS NOT NULL`
  )

  await createEntity(
    knex,
    'sponsorship',
    [
      'sponsor_corporation_id int8 NOT NULL',
      'sponsored_corporation_id int8 NOT NULL',
      'msg_types text[] NOT NULL',
      'spend_limit jsonb NOT NULL',
      'expiration numeric(21,0)',
      'period int8',
      'covers_fees bool NOT NULL',
      'fee_spend_limit jsonb NOT NULL',
      'created numeric(21,0) NOT NULL',
      'last_raised_at numeric(21,0)',
      'last_raised_height int8',
      ...DELETION,
    ],
    true
  )
  // DE-QRY-5 filters: sponsor, sponsored, covers_fees; active and elected read the live row of the sponsored corporation
  await knex.raw('CREATE INDEX sponsorship_v_sponsor_idx ON sponsorship_v (sponsor_corporation_id)')
  await knex.raw('CREATE INDEX sponsorship_v_sponsored_idx ON sponsorship_v (sponsored_corporation_id)')
  await knex.raw(
    `CREATE INDEX sponsorship_v_live_idx ON sponsorship_v (sponsored_corporation_id, sponsor_corporation_id) WHERE ${LIVE}`
  )
  await knex.raw(`CREATE INDEX sponsorship_v_covers_idx ON sponsorship_v (covers_fees) WHERE ${LIVE}`)

  await createEntity(knex, 'sponsor_failure', [
    'id int8 NOT NULL',
    'sponsor_corporation_id int8 NOT NULL',
    'sponsored_corporation_id int8 NOT NULL',
    'msg_type text NOT NULL',
    'totals jsonb NOT NULL',
    'origin text NOT NULL',
    'height int8 NOT NULL',
    'time_ns numeric(21,0) NOT NULL',
    'tx_hash text',
    'msg_index int4',
    'proposal_id text',
    'msg text',
    'msg_type_url text',
  ])
  // DE-QRY-6 filters: sponsor, sponsored, msg_type, time; the settlement of a message finds its failure by (tx, msg_index)
  await knex.raw('CREATE INDEX sponsor_failure_v_sponsor_idx ON sponsor_failure_v (sponsor_corporation_id)')
  await knex.raw('CREATE INDEX sponsor_failure_v_sponsored_idx ON sponsor_failure_v (sponsored_corporation_id)')
  await knex.raw('CREATE INDEX sponsor_failure_v_msg_type_idx ON sponsor_failure_v (msg_type)')
  await knex.raw('CREATE INDEX sponsor_failure_v_time_idx ON sponsor_failure_v (time_ns)')
  await knex.raw('CREATE INDEX sponsor_failure_v_tx_idx ON sponsor_failure_v (tx_hash, msg_index)')

  // The x/feegrant allowance of a (granter, grantee) slot, a row per span it was present; `valid_to` is the block
  // that removed it. `expires_at` is the instant a prune ends it, null for an allowance that is never pruned.
  await knex.raw(`
    CREATE TABLE feegrant_slot (
      granter text NOT NULL,
      grantee text NOT NULL,
      valid_from int8 NOT NULL,
      valid_to int8,
      expires_at numeric(21,0),
      PRIMARY KEY (granter, grantee, valid_from),
      CHECK (valid_to IS NULL OR valid_to > valid_from)
    )
  `)
  await knex.raw(
    'CREATE UNIQUE INDEX feegrant_slot_open_idx ON feegrant_slot (granter, grantee) WHERE valid_to IS NULL'
  )
  await knex.raw('CREATE INDEX feegrant_slot_grantee_idx ON feegrant_slot (grantee, granter)')
  await knex.raw(
    'CREATE INDEX feegrant_slot_due_idx ON feegrant_slot (expires_at) WHERE valid_to IS NULL AND expires_at IS NOT NULL'
  )

  // One row per transaction that names a fee granter, a failed one included (DE-QRY-7)
  await knex.raw(`
    CREATE TABLE fee_payment (
      id int8 PRIMARY KEY,
      height int8 NOT NULL,
      tx_idx int4 NOT NULL,
      time_ns int8 NOT NULL,
      tx_hash text NOT NULL,
      fee jsonb NOT NULL,
      fee_payer text NOT NULL,
      payer_corporation_id int8,
      fee_granter text NOT NULL,
      granter_corporation_id int8,
      sponsor_corporation_id int8,
      sponsor_paid bool NOT NULL,
      grantee text NOT NULL,
      failed bool NOT NULL,
      UNIQUE (height, tx_idx)
    )
  `)
  await knex.raw('CREATE INDEX fee_payment_time_idx ON fee_payment (time_ns)')
  await knex.raw('CREATE INDEX fee_payment_fee_payer_idx ON fee_payment (fee_payer)')
  await knex.raw('CREATE INDEX fee_payment_grantee_idx ON fee_payment (grantee)')
  await knex.raw(
    'CREATE INDEX fee_payment_payer_corporation_idx ON fee_payment (payer_corporation_id) WHERE payer_corporation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX fee_payment_granter_corporation_idx ON fee_payment (granter_corporation_id) WHERE granter_corporation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX fee_payment_sponsor_corporation_idx ON fee_payment (sponsor_corporation_id) WHERE sponsor_corporation_id IS NOT NULL'
  )
}

async function ac(knex: Knex): Promise<void> {
  await createEntity(knex, 'accreditation', [
    'id int8 NOT NULL',
    'schema_id int8 NOT NULL',
    'role text NOT NULL',
    'vs_id int8 NOT NULL',
    'created numeric(21,0) NOT NULL',
    'effective_from numeric(21,0)',
    'effective_until numeric(21,0)',
    'validation_fees numeric NOT NULL',
    'issuance_fees numeric NOT NULL',
    'verification_fees numeric NOT NULL',
    'validator_accreditation_id int8',
    'onboarding_state text NOT NULL',
    'onboarding_exp numeric(21,0)',
    'onboarding_last_state_change numeric(21,0) NOT NULL',
    'onboarding_fees numeric NOT NULL',
    'onboarding_deposit numeric NOT NULL',
    'onboarding_funding_account text NOT NULL',
    'onboarding_summary_digest text NOT NULL',
    'issuance_fee_discount numeric NOT NULL',
    'verification_fee_discount numeric NOT NULL',
    'vua_reward_rate numeric',
    'modified numeric(21,0) NOT NULL',
    'adjusted numeric(21,0)',
    ...DELETION,
    `CONSTRAINT accreditation_v_end_reason_chk CHECK (end_reason IS NULL OR end_reason IN ('REVOKED', 'SLASHED', 'EXPIRED', 'WITHDRAWN', 'GENESIS_REMOVED'))`,
    `CONSTRAINT accreditation_v_onboarding_state_chk CHECK (onboarding_state IN ('PENDING', 'VALIDATED'))`,
  ])
  // AC-QRY-2 filters: vs_id (and so corporation_id and vid), schema_id (and ecosystem_id), role, onboarding_state,
  // validator_accreditation_id (and validator_corporation_id), the window bounds, created and modified
  await knex.raw('CREATE INDEX accreditation_v_vs_idx ON accreditation_v (vs_id)')
  await knex.raw('CREATE INDEX accreditation_v_schema_role_idx ON accreditation_v (schema_id, role)')
  await knex.raw(
    'CREATE INDEX accreditation_v_validator_idx ON accreditation_v (validator_accreditation_id) WHERE validator_accreditation_id IS NOT NULL'
  )
  await knex.raw(`CREATE INDEX accreditation_v_live_vs_idx ON accreditation_v (vs_id, schema_id, role) WHERE ${LIVE}`)
  await knex.raw(
    `CREATE INDEX accreditation_v_live_schema_idx ON accreditation_v (schema_id, role, entry_id) INCLUDE (vs_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX accreditation_v_live_state_idx ON accreditation_v (onboarding_state, entry_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX accreditation_v_live_validator_idx ON accreditation_v (validator_accreditation_id, role) WHERE ${LIVE} AND validator_accreditation_id IS NOT NULL`
  )
  await knex.raw(
    `CREATE INDEX accreditation_v_live_window_idx ON accreditation_v (effective_from, effective_until) WHERE ${LIVE}`
  )
  // pending_validations: the live pending entries of a validator
  await knex.raw(
    `CREATE INDEX accreditation_v_live_pending_validator_idx ON accreditation_v (validator_accreditation_id)
     WHERE ${LIVE} AND onboarding_state = 'PENDING' AND validator_accreditation_id IS NOT NULL`
  )
  // The expiry tick: VALIDATED entries with an end, oldest end first then id, as the sweep takes them
  await knex.raw(
    `CREATE INDEX accreditation_v_due_idx ON accreditation_v (effective_until, entry_id) WHERE ${LIVE} AND onboarding_state = 'VALIDATED' AND effective_until IS NOT NULL`
  )
  // Ended entries by the block that ended them, for the counters and the sweep backlog
  await knex.raw(
    'CREATE INDEX accreditation_v_deleted_idx ON accreditation_v (deleted_height, entry_id) WHERE valid_to IS NULL AND deleted'
  )
  await knex.raw('CREATE INDEX accreditation_v_created_idx ON accreditation_v (created)')
  await knex.raw('CREATE INDEX accreditation_v_modified_idx ON accreditation_v (modified)')

  // (entry, ancestor, depth) for every accreditation, deleted ancestors included, the entry itself excluded; depth 1 is
  // the validator
  await knex.raw(`
    CREATE TABLE accreditation_ancestors (
      entry_id int8 NOT NULL,
      ancestor_id int8 NOT NULL,
      depth int4 NOT NULL CHECK (depth >= 1),
      PRIMARY KEY (entry_id, ancestor_id)
    )
  `)
  // descendants of an ancestor, and the ancestors of an entry nearest first
  await knex.raw('CREATE INDEX accreditation_ancestors_ancestor_idx ON accreditation_ancestors (ancestor_id, entry_id)')
  await knex.raw('CREATE INDEX accreditation_ancestors_depth_idx ON accreditation_ancestors (entry_id, depth)')

  // The head of the index for every accreditation: placement, window, the barred and excluded inputs and the served
  // state and flags. Head reads use it with the partial indexes below; reads at a past block never do.
  await knex.raw(`
    CREATE TABLE accreditation_shadow (
      entry_id int8 PRIMARY KEY,
      vs_id int8 NOT NULL,
      schema_id int8 NOT NULL,
      role text NOT NULL,
      ecosystem_id int8 NOT NULL,
      corporation_id int8 NOT NULL,
      validator_accreditation_id int8,
      effective_from numeric(21,0),
      effective_until numeric(21,0),
      live bool NOT NULL DEFAULT true,
      renewal_pending bool NOT NULL DEFAULT false,
      participation_barred bool NOT NULL DEFAULT false,
      corporation_barred bool NOT NULL DEFAULT false,
      participation_excluded bool NOT NULL DEFAULT false,
      corporation_excluded bool NOT NULL DEFAULT false,
      counted bool NOT NULL DEFAULT false,
      shadow_state text NOT NULL DEFAULT 'PENDING',
      shadow_active bool NOT NULL DEFAULT false,
      shadow_recognized bool NOT NULL DEFAULT false,
      shadow_excluded_above bool NOT NULL DEFAULT false,
      shadow_barred bool NOT NULL DEFAULT false,
      CONSTRAINT accreditation_shadow_state_chk CHECK (shadow_state IN ('PENDING', 'EXPIRED', 'BARRED', 'FUTURE', 'ACTIVE', 'REVOKED', 'SLASHED', 'EXPIRED', 'WITHDRAWN', 'GENESIS_REMOVED'))
    )
  `)
  // the flips of a participation and of a corporation reach every entry of the key, deleted ones included
  await knex.raw('CREATE INDEX accreditation_shadow_key_idx ON accreditation_shadow (vs_id, schema_id, role)')
  await knex.raw('CREATE INDEX accreditation_shadow_corporation_idx ON accreditation_shadow (corporation_id)')
  await knex.raw(
    'CREATE INDEX accreditation_shadow_validator_idx ON accreditation_shadow (validator_accreditation_id) WHERE validator_accreditation_id IS NOT NULL'
  )
  // one partial index per list filter of the head
  await knex.raw(
    'CREATE INDEX accreditation_shadow_live_state_idx ON accreditation_shadow (shadow_state, entry_id) WHERE live'
  )
  await knex.raw(
    'CREATE INDEX accreditation_shadow_live_active_idx ON accreditation_shadow (entry_id) WHERE live AND shadow_active'
  )
  await knex.raw(
    'CREATE INDEX accreditation_shadow_live_recognized_idx ON accreditation_shadow (entry_id) WHERE live AND shadow_recognized'
  )
  await knex.raw(
    'CREATE INDEX accreditation_shadow_live_excluded_above_idx ON accreditation_shadow (entry_id) WHERE live AND shadow_excluded_above'
  )
  await knex.raw(
    'CREATE INDEX accreditation_shadow_live_barred_idx ON accreditation_shadow (entry_id) WHERE live AND shadow_barred'
  )
  await knex.raw(
    'CREATE INDEX accreditation_shadow_live_renewal_idx ON accreditation_shadow (entry_id) WHERE live AND renewal_pending'
  )
  // the window flips of the tick
  await knex.raw(
    'CREATE INDEX accreditation_shadow_live_from_idx ON accreditation_shadow (effective_from, entry_id) WHERE live AND effective_from IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX accreditation_shadow_live_until_idx ON accreditation_shadow (effective_until, entry_id) WHERE live AND effective_until IS NOT NULL'
  )
  await knex.raw('CREATE INDEX accreditation_shadow_counted_idx ON accreditation_shadow (entry_id) WHERE counted')
  // the rows whose counted flag differs from the served `active`: the counter sync reads nothing else
  await knex.raw(
    'CREATE INDEX accreditation_shadow_counted_diff_idx ON accreditation_shadow (entry_id) WHERE counted IS DISTINCT FROM shadow_active'
  )
}

async function td(knex: Knex): Promise<void> {
  await createEntity(
    knex,
    'participation_trust_deposit',
    [
      'vs_id int8 NOT NULL',
      'schema_id int8 NOT NULL',
      'role text NOT NULL',
      'tu numeric NOT NULL',
      'fiat_cost numeric NOT NULL',
      'unrepaid_slash numeric NOT NULL',
      'unrepaid_fiat numeric NOT NULL',
      'slash_count int4 NOT NULL',
      'excluded bool NOT NULL',
      'accreditation_ids int8[] NOT NULL',
      ...DELETION,
      `CONSTRAINT participation_trust_deposit_v_end_reason_chk CHECK (end_reason IS NULL OR end_reason IN ('EMPTIED', 'GENESIS_REMOVED'))`,
      `CONSTRAINT participation_trust_deposit_v_role_chk CHECK (role IN ('ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER'))`,
    ],
    true
  )
  // TD-QRY-5 filters: vs_id (and so corporation_id and vid), schema_id (and ecosystem_id), role, has_accreditations,
  // excluded, barred, min_tu and max_tu. The key map serves the Get by (vs_id, schema_id, role).
  await knex.raw('CREATE INDEX participation_trust_deposit_v_vs_idx ON participation_trust_deposit_v (vs_id)')
  await knex.raw(
    'CREATE INDEX participation_trust_deposit_v_schema_role_idx ON participation_trust_deposit_v (schema_id, role)'
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_vs_idx ON participation_trust_deposit_v (vs_id, schema_id, role) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_schema_idx ON participation_trust_deposit_v (schema_id, role, entry_id) INCLUDE (vs_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_entryless_idx ON participation_trust_deposit_v (entry_id) WHERE ${LIVE} AND cardinality(accreditation_ids) = 0`
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_tu_idx ON participation_trust_deposit_v (tu, entry_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_barred_idx ON participation_trust_deposit_v (entry_id) WHERE ${LIVE} AND (excluded OR unrepaid_slash > 0)`
  )
  await knex.raw(
    'CREATE INDEX participation_trust_deposit_v_entries_idx ON participation_trust_deposit_v USING gin (accreditation_ids)'
  )

  // The entry id is the corporation id (chain-id key, no key map). A deposit is never deleted, so every row is live while
  // it is the current version.
  await createEntity(knex, 'trust_deposit', [
    'corporation_id int8 NOT NULL',
    'tu numeric NOT NULL',
    'fiat_cost numeric NOT NULL',
    'unrepaid_slash numeric NOT NULL',
    'unrepaid_fiat numeric NOT NULL',
    'slash_count int4 NOT NULL',
    'excluded bool NOT NULL',
  ])
  // CO-QRY-2 `barred` and `excluded` filters, the count of barred deposits
  await knex.raw(
    'CREATE INDEX trust_deposit_v_live_barred_idx ON trust_deposit_v (entry_id) WHERE valid_to IS NULL AND (unrepaid_slash > 0 OR excluded)'
  )
  await knex.raw(
    'CREATE INDEX trust_deposit_v_live_excluded_idx ON trust_deposit_v (entry_id) WHERE valid_to IS NULL AND excluded'
  )
  // sort=tu of corporations at the head; a corporation with no deposit ranks as 0 and is not in it
  await knex.raw('CREATE INDEX trust_deposit_v_live_tu_idx ON trust_deposit_v (tu, entry_id) WHERE valid_to IS NULL')

  await createEntity(
    knex,
    'ecosystem_bar',
    [
      'ecosystem_id int8 NOT NULL',
      'corporation_id int8 NOT NULL',
      'participations jsonb NOT NULL',
      ...DELETION,
      `CONSTRAINT ecosystem_bar_v_end_reason_chk CHECK (end_reason IS NULL OR end_reason IN ('CLEARED', 'GENESIS_REMOVED'))`,
    ],
    true
  )
  // TD-QRY-8 filters (ecosystem, corporation), `ecosystem_bars` of a deposit, `barred_corporations` of an ecosystem,
  // `ecosystem_barred` of a participation and the participants `barred` filter
  await knex.raw('CREATE INDEX ecosystem_bar_v_ecosystem_idx ON ecosystem_bar_v (ecosystem_id, corporation_id)')
  await knex.raw('CREATE INDEX ecosystem_bar_v_corporation_idx ON ecosystem_bar_v (corporation_id, ecosystem_id)')
  await knex.raw(
    `CREATE INDEX ecosystem_bar_v_live_ecosystem_idx ON ecosystem_bar_v (ecosystem_id, entry_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX ecosystem_bar_v_live_corporation_idx ON ecosystem_bar_v (corporation_id, entry_id) WHERE ${LIVE}`
  )
  await knex.raw('CREATE INDEX ecosystem_bar_v_deleted_idx ON ecosystem_bar_v (deleted_height, entry_id) WHERE deleted')

  // TD-QRY-12: one row per mint_trust_units event, ids in processing order. `accreditation_id` and `exchange_id` are set
  // when the closing event of the batch is processed. `vid` is read from the service entry at `height`.
  await knex.raw(`
    CREATE TABLE td_mint (
      id int8 PRIMARY KEY,
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      tx_hash text,
      msg_index int4,
      msg text,
      corporation_id int8 NOT NULL,
      vs_id int8 NOT NULL,
      schema_id int8 NOT NULL,
      role text NOT NULL,
      ecosystem_id int8 NOT NULL,
      amount numeric NOT NULL,
      minted_tu numeric NOT NULL,
      minted_fiat numeric NOT NULL,
      tu_peg_value numeric NOT NULL,
      accreditation_id int8,
      exchange_id text
    )
  `)
  await knex.raw('CREATE INDEX td_mint_corporation_idx ON td_mint (corporation_id, id)')
  await knex.raw('CREATE INDEX td_mint_vs_idx ON td_mint (vs_id, id)')
  await knex.raw('CREATE INDEX td_mint_schema_idx ON td_mint (schema_id, id)')
  await knex.raw('CREATE INDEX td_mint_ecosystem_idx ON td_mint (ecosystem_id, id)')
  await knex.raw('CREATE INDEX td_mint_role_idx ON td_mint (role, id)')
  await knex.raw('CREATE INDEX td_mint_tx_idx ON td_mint (tx_hash, id)')
  await knex.raw('CREATE INDEX td_mint_time_idx ON td_mint (time_ns, id)')
  await knex.raw('CREATE INDEX td_mint_batch_idx ON td_mint (height, tx_hash, msg_index)')
  await knex.raw('CREATE INDEX td_mint_exchange_idx ON td_mint (lower(exchange_id), id) WHERE exchange_id IS NOT NULL')

  // TD-QRY-13: one row per slash, exclusion and repay event, ids in processing order. `ptd_entry_id` is the participation
  // deposit row the event changed: it holds the sums of that row and the latest slash and repayment by key.
  await knex.raw(`
    CREATE TABLE td_sanction (
      id int8 PRIMARY KEY,
      kind text NOT NULL,
      origin text NOT NULL,
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      tx_hash text,
      msg_index int4,
      proposal_id text,
      msg text,
      msg_type_url text,
      msg_type text,
      signer text,
      acting_corporation_id int8,
      corporation_id int8 NOT NULL,
      vs_id int8,
      schema_id int8,
      role text,
      ecosystem_id int8,
      ptd_entry_id int8,
      percent numeric,
      exclude bool,
      excluded bool,
      tu_amount numeric,
      slashed_fiat numeric,
      debt_tu numeric,
      debt_fiat numeric,
      repay_amount numeric,
      funding_account text,
      bar_change text,
      CONSTRAINT td_sanction_kind_chk CHECK (kind IN ('ECOSYSTEM_SLASH', 'PARTICIPATION_EXCLUSION', 'NETWORK_SLASH', 'CORPORATION_EXCLUSION', 'REPAYMENT')),
      CONSTRAINT td_sanction_bar_change_chk CHECK (bar_change IS NULL OR bar_change IN ('added', 'removed'))
    )
  `)
  await knex.raw('CREATE INDEX td_sanction_kind_idx ON td_sanction (kind, id)')
  await knex.raw('CREATE INDEX td_sanction_corporation_idx ON td_sanction (corporation_id, id)')
  await knex.raw('CREATE INDEX td_sanction_ecosystem_idx ON td_sanction (ecosystem_id, id)')
  await knex.raw('CREATE INDEX td_sanction_time_idx ON td_sanction (time_ns, id)')
  await knex.raw(
    'CREATE INDEX td_sanction_participation_idx ON td_sanction (vs_id, schema_id, role, kind, id) WHERE vs_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX td_sanction_deposit_idx ON td_sanction (ptd_entry_id, kind, id) WHERE ptd_entry_id IS NOT NULL'
  )

  // The td part of an epoch, keyed by the epoch number (its entry id). The ds part lives in its own table.
  await createEntity(knex, 'epoch', [
    'epoch int8 NOT NULL',
    'closed_height int8 NOT NULL',
    'closed_at numeric(21,0) NOT NULL',
    'tu_peg_value numeric NOT NULL',
    'tu_decay_rate numeric NOT NULL',
    'applied_tu_decay_rate numeric',
    'network_gas_price_native numeric NOT NULL',
    'network_gas_price_native_target numeric',
    'network_gas_price_error text',
    'payout_error text',
  ])
  await knex.raw('CREATE INDEX epoch_v_closed_height_idx ON epoch_v (closed_height, entry_id)')

  // The td singletons by block (peg, gas price, epoch origin, last closed epoch): a row at the initial height of each
  // segment and at each block that closes epochs
  await knex.raw(`
    CREATE TABLE td_epoch_state (
      height int8 PRIMARY KEY,
      time_ns int8 NOT NULL,
      kind text NOT NULL,
      peg numeric NOT NULL,
      gas numeric NOT NULL,
      epoch_origin int8 NOT NULL,
      last_closed_epoch int8,
      peg_epoch int8,
      peg_height int8 NOT NULL,
      peg_time_ns int8 NOT NULL,
      CONSTRAINT td_epoch_state_kind_chk CHECK (kind IN ('GENESIS', 'CLOSE'))
    )
  `)
  await knex.raw('CREATE INDEX td_epoch_state_time_idx ON td_epoch_state (time_ns, height)')
}

async function stats(knex: Knex): Promise<void> {
  // A stable number for each participation key (vs_id, schema_id, role), the id of its metrics in the log: a deposit that
  // ends and is created again keeps it, so the key's history runs across generations
  await knex.raw(`
    CREATE TABLE participation_metric_keys (
      id int8 PRIMARY KEY,
      vs_id int8 NOT NULL,
      schema_id int8 NOT NULL,
      role text NOT NULL,
      UNIQUE (vs_id, schema_id, role)
    )
  `)

  // One row per bucket of an entity that had a change in it. Counters are integers, trust units integers of 10^-18.
  // The entity id of the network is 0; `key_id` is the participation key an accreditation reads through.
  const metrics = [
    'accreditations',
    'participations',
    'tu',
    'fiat_value',
    'corporations',
    'verifiable_services',
    'active_ecosystems',
    'archived_ecosystems',
    'active_schemas',
    'archived_schemas',
    'issued',
    'verified',
    'ecosystem_slash_events',
    'ecosystem_slashed_tu',
    'ecosystem_repaid_tu',
    'network_slash_events',
    'network_slashed_tu',
    'network_repaid_tu',
  ]
  // c_ is the running total at the end of the bucket, d_ the change within it
  const columns = metrics.flatMap((m) => [
    `c_${m} numeric(78, 0) NOT NULL DEFAULT 0`,
    `d_${m} numeric(78, 0) NOT NULL DEFAULT 0`,
  ])
  await knex.raw(`
    CREATE TABLE stats_row (
      id int8 PRIMARY KEY,
      granularity text NOT NULL,
      bucket_ns int8 NOT NULL,
      entity_type text NOT NULL,
      entity_id int8 NOT NULL,
      key_id int8,
      first_height int8 NOT NULL,
      last_change_height int8 NOT NULL,
      ${columns.join(',\n      ')},
      CONSTRAINT stats_row_granularity_chk CHECK (granularity IN ('HOUR', 'DAY', 'MONTH')),
      CONSTRAINT stats_row_entity_type_chk CHECK (entity_type IN ('GLOBAL', 'ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'ACCREDITATION', 'CORPORATION', 'VERIFIABLE_SERVICE')),
      CONSTRAINT stats_row_heights_chk CHECK (first_height <= last_change_height),
      CONSTRAINT stats_row_natural_key UNIQUE (granularity, entity_type, entity_id, bucket_ns)
    )
  `)
  // the ranking scan of one entity type over a window of buckets
  await knex.raw(
    'CREATE INDEX stats_row_scan_idx ON stats_row (entity_type, granularity, bucket_ns, entity_id) INCLUDE (d_issued, d_verified, first_height, last_change_height)'
  )
}

async function di(knex: Knex): Promise<void> {
  await createEntity(
    knex,
    'digest',
    [
      'digest text NOT NULL',
      'vs_id int8 NOT NULL',
      'schema_id int8',
      'created numeric(21,0) NOT NULL',
      'revoked numeric(21,0)',
      'expires numeric(21,0)',
      'revoked_accreditation_id int8',
      'source text NOT NULL',
      'created_height int8 NOT NULL',
      'anchoring_record_id int8',
      'revoked_height int8',
      'revoked_tx_hash text',
      'revoked_by_corporation_id int8',
      ...DELETION,
      `CONSTRAINT digest_v_end_reason_chk CHECK (end_reason IS NULL OR end_reason IN ('EXPIRED', 'GENESIS_REMOVED'))`,
      `CONSTRAINT digest_v_source_chk CHECK (source IN ('STORE_DIGEST', 'CREDENTIAL_ISSUANCE', 'GENESIS'))`,
    ],
    true
  )
  // DI-QRY-2 filters: vs_id (and so corporation_id and vid), schema_id (and ecosystem_id, notarization), source,
  // revoked, created bounds; include_deleted false reads the live rows
  await knex.raw('CREATE INDEX digest_v_vs_idx ON digest_v (vs_id, entry_id)')
  await knex.raw('CREATE INDEX digest_v_schema_idx ON digest_v (schema_id, entry_id) WHERE schema_id IS NOT NULL')
  await knex.raw('CREATE INDEX digest_v_source_idx ON digest_v (source, entry_id)')
  await knex.raw('CREATE INDEX digest_v_revoked_idx ON digest_v (revoked, entry_id) WHERE revoked IS NOT NULL')
  await knex.raw('CREATE INDEX digest_v_created_idx ON digest_v (created, entry_id)')
  await knex.raw(`CREATE INDEX digest_v_live_vs_idx ON digest_v (vs_id, entry_id) WHERE ${LIVE}`)
  await knex.raw(`CREATE INDEX digest_v_live_idx ON digest_v (entry_id) WHERE ${LIVE}`)
  // DI-QRY-1 and DI-QRY-3 read every row of a digest; the expiry events find the row they name by digest, entry and end
  await knex.raw('CREATE INDEX digest_v_digest_idx ON digest_v (digest, entry_id) WHERE valid_to IS NULL')
  await knex.raw(
    'CREATE INDEX digest_v_expiry_idx ON digest_v (digest, vs_id, expires) WHERE valid_to IS NULL AND expires IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX digest_v_anchoring_idx ON digest_v (anchoring_record_id) WHERE anchoring_record_id IS NOT NULL'
  )
  // The expiry tick: entries with an end that is not reached, oldest end first then id, as the sweep takes them
  await knex.raw(`CREATE INDEX digest_v_due_idx ON digest_v (expires, entry_id) WHERE ${LIVE} AND expires IS NOT NULL`)
  // Ended rows by the block that ended them, for the sweep backlog
  await knex.raw(
    'CREATE INDEX digest_v_deleted_idx ON digest_v (deleted_height, entry_id) WHERE valid_to IS NULL AND deleted'
  )
}

async function ex(knex: Knex): Promise<void> {
  await createEntity(knex, 'exchange_record', [
    'kind text NOT NULL',
    'exchange_id text',
    'tx_hash text NOT NULL',
    'height int8 NOT NULL',
    'time_ns numeric(21,0) NOT NULL',
    'msg_index int4 NOT NULL',
    'schema_id int8 NOT NULL',
    'issuer_accreditation_id int8',
    'issuer_vs_id int8',
    'verifier_accreditation_id int8',
    'verifier_vs_id int8',
    'vua_issuer_accreditation_id int8',
    'credential_digest text',
    'credential_valid_until numeric(21,0)',
    'presentation_digest text',
    'signer text NOT NULL',
    'ecosystem_id int8 NOT NULL',
    'presentation_valid_until numeric(21,0)',
    'payer_vs_id int8 NOT NULL',
    'corporation_id int8 NOT NULL',
    'issuer_entry_id int8 NOT NULL',
    'verifier_entry_id int8',
    'vua_issuer_entry_id int8',
    'party_vs_ids int8[] NOT NULL',
    'party_corporation_ids int8[] NOT NULL',
    'stored_digest bool NOT NULL',
    'duplicate bool',
    'digest_entry_id int8',
    'settlement jsonb',
    `CONSTRAINT exchange_record_v_kind_chk CHECK (kind IN ('ISSUANCE', 'PRESENTATION'))`,
  ])
  // EX-QRY-1 matches the exchange id in any case and several records may share one
  await knex.raw(
    'CREATE INDEX exchange_record_v_exchange_idx ON exchange_record_v (lower(exchange_id), entry_id) WHERE exchange_id IS NOT NULL'
  )
  // EX-QRY-2 filters
  await knex.raw('CREATE INDEX exchange_record_v_kind_idx ON exchange_record_v (kind, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_tx_idx ON exchange_record_v (tx_hash, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_schema_idx ON exchange_record_v (schema_id, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_ecosystem_idx ON exchange_record_v (ecosystem_id, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_payer_idx ON exchange_record_v (payer_vs_id, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_corporation_idx ON exchange_record_v (corporation_id, entry_id)')
  await knex.raw(
    'CREATE INDEX exchange_record_v_issuer_acc_idx ON exchange_record_v (issuer_accreditation_id, entry_id) WHERE issuer_accreditation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_verifier_acc_idx ON exchange_record_v (verifier_accreditation_id, entry_id) WHERE verifier_accreditation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_vua_acc_idx ON exchange_record_v (vua_issuer_accreditation_id, entry_id) WHERE vua_issuer_accreditation_id IS NOT NULL'
  )
  // the issuer and verifier entries whichever form the record used; distinct groups by them within a schema
  await knex.raw(
    'CREATE INDEX exchange_record_v_issuer_entry_idx ON exchange_record_v (issuer_entry_id, schema_id, entry_id)'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_verifier_entry_idx ON exchange_record_v (verifier_entry_id, schema_id, entry_id) WHERE verifier_entry_id IS NOT NULL'
  )
  await knex.raw('CREATE INDEX exchange_record_v_party_vs_idx ON exchange_record_v USING gin (party_vs_ids)')
  await knex.raw(
    'CREATE INDEX exchange_record_v_party_corporation_idx ON exchange_record_v USING gin (party_corporation_ids)'
  )
  await knex.raw('CREATE INDEX exchange_record_v_time_idx ON exchange_record_v (time_ns, entry_id)')
  // DI-QRY-3 anchorings and the duplicate test: the credential digest, then the payer and schema
  await knex.raw(
    'CREATE INDEX exchange_record_v_credential_digest_idx ON exchange_record_v (credential_digest, schema_id, payer_vs_id, entry_id) WHERE credential_digest IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_presentation_digest_idx ON exchange_record_v (presentation_digest, entry_id) WHERE presentation_digest IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_digest_entry_idx ON exchange_record_v (digest_entry_id) WHERE digest_entry_id IS NOT NULL'
  )
  // INDEXER-QRY-6 `exchange_ids` matches the routing column in any case
  await knex.raw(
    'CREATE INDEX activity_items_exchange_lower_idx ON activity_items (lower(exchange_id), id) WHERE exchange_id IS NOT NULL'
  )
}

async function ds(knex: Knex): Promise<void> {
  // The ds part of an epoch, keyed by the epoch number (its entry id); DS-QRY-2 joins it to the td row at read time
  await createEntity(knex, 'epoch_payout', [
    'epoch int8 NOT NULL',
    'skipped bool NOT NULL',
    'epoch_blocks int8',
    'council_payout numeric',
    'foundation_payout numeric',
    'burned numeric',
    'council_payout_error text',
    'foundation_payout_error text',
    'burn_error text',
  ])

  // One row per pay_validator event, ids in processing order (DS-QRY-3). Amounts are bare uvna integers.
  await knex.raw(`
    CREATE TABLE validator_payout (
      id int8 PRIMARY KEY,
      epoch int8 NOT NULL,
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      validator text NOT NULL,
      signed_blocks int8 NOT NULL,
      member_blocks int8 NOT NULL,
      seat_delay_blocks int8 NOT NULL DEFAULT 0,
      validator_payout numeric NOT NULL,
      payout_error text
    )
  `)
  await knex.raw('CREATE INDEX validator_payout_epoch_idx ON validator_payout (epoch, id)')
  await knex.raw('CREATE INDEX validator_payout_validator_idx ON validator_payout (validator, id)')
  await knex.raw('CREATE INDEX validator_payout_height_idx ON validator_payout (height)')
}

const SECTIONS = [core, params, co, group, poa, vs, cs, ec, xr, gf, de, ac, td, stats, di, ex, ds]

const TABLES = [
  // core
  'segments',
  'blocks',
  'txs',
  'activity_items',
  'entity_metric_changes',
  'entity_metric_current',
  'group_proposal_messages',
  'resolver_work',
  'indexer_state',
  'event_skips',
  'tx_exec',
  'policy_map',
  // module params
  ...['ac', 'cs', 'ds', 'gf', 'td', 'vs', 'xr'].flatMap((m) => [`module_params_${m}_v`, `module_params_${m}_keys`]),
  // co, group, poa, vs, cs, ec
  'corporation_v',
  'group_state_v',
  'group_members',
  'group_proposal_v',
  'group_votes',
  'validator_seat_v',
  'validator_seat_keys',
  'validator_keys',
  'poa_settings',
  'verifiable_service_v',
  'vid_history',
  'credential_schema_v',
  'credential_schema_json',
  'ecosystem_v',
  'ecosystem_vs_history',
  // xr, gf
  'exchange_rate_v',
  'exchange_rate_authorization_v',
  'exchange_rate_authorization_keys',
  'governance_framework_version_v',
  'governance_framework_document_v',
  'ecosystem_acceptance_v',
  'ecosystem_acceptance_keys',
  'network_governance_v',
  'network_governance_keys',
  // de
  'delegate_authorization_v',
  'delegate_authorization_keys',
  'fee_grant_v',
  'fee_grant_keys',
  'sponsorship_v',
  'sponsorship_keys',
  'sponsor_failure_v',
  'feegrant_slot',
  'fee_payment',
  // ac
  'accreditation_v',
  'accreditation_ancestors',
  'accreditation_shadow',
  // td
  'participation_trust_deposit_v',
  'participation_trust_deposit_keys',
  'trust_deposit_v',
  'ecosystem_bar_v',
  'ecosystem_bar_keys',
  'td_mint',
  'td_sanction',
  'epoch_v',
  'td_epoch_state',
  // stats, di, ex, ds
  'participation_metric_keys',
  'stats_row',
  'digest_v',
  'digest_keys',
  'exchange_record_v',
  'epoch_payout_v',
  'validator_payout',
]

export async function up(knex: Knex): Promise<void> {
  for (const section of SECTIONS) await section(knex)
}

export async function down(knex: Knex): Promise<void> {
  for (const table of [...TABLES].reverse()) await knex.raw(`DROP TABLE IF EXISTS ${table}`)
}
