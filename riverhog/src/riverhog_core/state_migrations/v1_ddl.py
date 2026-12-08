"""Immutable DDL snapshot for the Riverhog catalog v1 baseline."""

# ruff: noqa: E501

# This module is migration authority. Runtime model metadata must never be imported here.

SQLITE_DDL: tuple[str, ...] = (
    """
CREATE TABLE app_keys (
	id VARCHAR NOT NULL,
	app VARCHAR NOT NULL,
	token_sha256 VARCHAR(64) NOT NULL,
	access_generation VARCHAR(64) NOT NULL,
	monthly_download_quota_bytes BIGINT,
	created_at VARCHAR NOT NULL,
	expires_at VARCHAR,
	revoked_at VARCHAR,
	last_used_at VARCHAR,
	search_text VARCHAR NOT NULL GENERATED ALWAYS AS (lower(app || ' ' || id)),
	PRIMARY KEY (id),
	CONSTRAINT ck_app_keys_download_quota CHECK (monthly_download_quota_bytes IS NULL OR monthly_download_quota_bytes >= 0),
	CONSTRAINT ck_app_keys_token_sha256 CHECK (length(token_sha256) = 64),
	CONSTRAINT ck_app_keys_token_sha256_hex CHECK (length(token_sha256) = 64 AND lower(token_sha256) = token_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(token_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_app_keys_access_generation_hex CHECK (length(access_generation) = 64 AND lower(access_generation) = access_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(access_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_app_keys_active ON app_keys (revoked_at, expires_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app ON app_keys (app, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_active ON app_keys (app, revoked_at, expires_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_created ON app_keys (app, created_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_expires ON app_keys (app, expires_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_last_used ON app_keys (app, last_used_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_trgm ON app_keys (app)
    """.strip(),
    """
CREATE INDEX ix_app_keys_id_trgm ON app_keys (id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_search_trgm ON app_keys (search_text)
    """.strip(),
    """
CREATE UNIQUE INDEX ux_app_keys_token_sha256 ON app_keys (token_sha256)
    """.strip(),
    """
CREATE TABLE archive_download_usage (
	store VARCHAR NOT NULL,
	month_started_at VARCHAR NOT NULL,
	accounted_bytes BIGINT NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (store),
	CONSTRAINT ck_archive_download_usage_bytes CHECK (accounted_bytes >= 0)
)
    """.strip(),
    """
CREATE TABLE catalog_events (
	sequence INTEGER NOT NULL,
	revision BIGINT,
	change VARCHAR NOT NULL,
	collection_id INTEGER NOT NULL,
	occurred_at VARCHAR NOT NULL,
	inventory_identity VARCHAR(64) NOT NULL,
	archive_root_sha256 VARCHAR(64) NOT NULL,
	artifact_set_identity VARCHAR(64) NOT NULL,
	provenance_identity VARCHAR(64) NOT NULL,
	description TEXT,
	description_revision BIGINT NOT NULL,
	description_identity VARCHAR(64) NOT NULL,
	tag_revision BIGINT NOT NULL,
	tag_set_identity VARCHAR(64) NOT NULL,
	before_tag_revision BIGINT,
	after_tag_revision BIGINT,
	committed_at VARCHAR,
	published BOOLEAN DEFAULT true NOT NULL,
	PRIMARY KEY (sequence),
	CONSTRAINT ck_catalog_events_revision CHECK (revision IS NULL OR revision > 0),
	CONSTRAINT ck_catalog_events_description_bytes CHECK (description IS NULL OR octet_length(description) <= 32768),
	CONSTRAINT ck_catalog_events_description_revision CHECK (description_revision >= 0 AND description_revision <= 9007199254740991),
	CONSTRAINT ck_catalog_events_tag_revision CHECK (tag_revision >= 1 AND tag_revision <= 9007199254740991),
	CONSTRAINT ck_catalog_events_before_tag_revision CHECK (before_tag_revision IS NULL OR before_tag_revision >= 1 AND before_tag_revision <= 9007199254740991),
	CONSTRAINT ck_catalog_events_after_tag_revision CHECK (after_tag_revision IS NULL OR after_tag_revision >= 1 AND after_tag_revision <= 9007199254740991),
	CONSTRAINT ck_catalog_events_tag_set_identity CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	UNIQUE (revision),
	CONSTRAINT ck_catalog_events_inventory_identity_hex CHECK (length(inventory_identity) = 64 AND lower(inventory_identity) = inventory_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(inventory_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_archive_root_sha256_hex CHECK (length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_artifact_set_identity_hex CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_provenance_identity_hex CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_description_identity_hex CHECK (length(description_identity) = 64 AND lower(description_identity) = description_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_tag_set_identity_hex CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_after_tag_revision ON catalog_events (collection_id, after_tag_revision)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_before_tag_revision ON catalog_events (collection_id, before_tag_revision)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_tag_revision ON catalog_events (collection_id, tag_revision)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_collection ON catalog_events (collection_id, sequence)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_committed ON catalog_events (committed_at, revision)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_published ON catalog_events (published, sequence)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_revision ON catalog_events (revision)
    """.strip(),
    """
CREATE TABLE catalog_sync_state (
	singleton INTEGER NOT NULL,
	source_identity VARCHAR(64) NOT NULL,
	committed_revision BIGINT DEFAULT 0 NOT NULL,
	retained_revision BIGINT DEFAULT 0 NOT NULL,
	PRIMARY KEY (singleton),
	CONSTRAINT ck_catalog_sync_state_singleton CHECK (singleton = 1),
	CONSTRAINT ck_catalog_sync_state_committed_revision CHECK (committed_revision >= 0),
	CONSTRAINT ck_catalog_sync_state_retained_revision CHECK (retained_revision >= 0 AND retained_revision <= committed_revision),
	CONSTRAINT ck_catalog_sync_state_source_identity_hex CHECK (length(source_identity) = 64 AND lower(source_identity) = source_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
INSERT INTO catalog_sync_state (singleton, source_identity, committed_revision, retained_revision)
VALUES (1, lower(hex(randomblob(32))), 0, 0)
    """.strip(),
    """
CREATE TABLE collection_deletions (
	collection_id INTEGER NOT NULL,
	challenge VARCHAR NOT NULL,
	plan_json TEXT NOT NULL,
	started_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id)
)
    """.strip(),
    """
CREATE TABLE collection_tag_node_reclamations (
	node_digest VARCHAR(64) NOT NULL,
	claimed_at VARCHAR NOT NULL,
	PRIMARY KEY (node_digest),
	CONSTRAINT ck_collection_tag_node_reclamations_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_reclamations_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_tag_nodes (
	digest VARCHAR(64) NOT NULL,
	encoded BLOB NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (digest),
	CONSTRAINT ck_collection_tag_nodes_digest CHECK (length(digest) = 64 AND lower(digest) = digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_nodes_bytes CHECK (length(encoded) > 0 AND length(encoded) <= 131072),
	CONSTRAINT ck_collection_tag_nodes_digest_hex CHECK (length(digest) = 64 AND lower(digest) = digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_tag_visibility (
	collection_id INTEGER NOT NULL,
	tag_sha256 VARCHAR(64) NOT NULL,
	start_revision BIGINT NOT NULL,
	end_revision BIGINT,
	PRIMARY KEY (collection_id, tag_sha256, start_revision),
	CONSTRAINT ck_collection_tag_visibility_sha256 CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_visibility_start CHECK (start_revision >= 1 AND start_revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_visibility_end CHECK (end_revision IS NULL OR end_revision > start_revision AND end_revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_visibility_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_visibility_lookup ON collection_tag_visibility (collection_id, tag_sha256, start_revision, end_revision)
    """.strip(),
    """
CREATE TABLE collection_tags (
	tag_sha256 VARCHAR(64) NOT NULL,
	tag TEXT NOT NULL,
	search_text TEXT NOT NULL,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	collection_count BIGINT DEFAULT 0 NOT NULL,
	PRIMARY KEY (tag_sha256),
	CONSTRAINT ck_collection_tags_collection_count CHECK (collection_count >= 0),
	CONSTRAINT ck_collection_tags_bytes CHECK (octet_length(tag) > 0 AND octet_length(tag) <= 65536),
	CONSTRAINT ck_collection_tags_sha256 CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	UNIQUE (tag),
	CONSTRAINT ck_collection_tags_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tags_count ON collection_tags (collection_count, tag_sha256)
    """.strip(),
    """
CREATE INDEX ix_collection_tags_created_at ON collection_tags (created_at, tag_sha256)
    """.strip(),
    """
CREATE INDEX ix_collection_tags_search_trgm ON collection_tags (search_text)
    """.strip(),
    """
CREATE INDEX ix_collection_tags_updated_at ON collection_tags (updated_at, tag_sha256)
    """.strip(),
    """
CREATE TABLE collections (
	id INTEGER NOT NULL,
	search_text VARCHAR NOT NULL GENERATED ALWAYS AS (CAST(id AS TEXT)),
	creation_idempotency_key VARCHAR NOT NULL,
	creation_identity_sha256 VARCHAR(64) NOT NULL,
	creation_custody_mode VARCHAR NOT NULL,
	creation_archive_store VARCHAR NOT NULL,
	creation_use_cache BOOLEAN NOT NULL,
	creation_copy_to_json TEXT NOT NULL,
	completion_receipt_json TEXT,
	archive_generation VARCHAR(64) NOT NULL,
	delivery_context_id VARCHAR NOT NULL,
	artifact_set_identity VARCHAR(64) NOT NULL,
	encryption_format VARCHAR NOT NULL,
	passphrase_id VARCHAR NOT NULL,
	provenance_identity VARCHAR(64) NOT NULL,
	inventory_identity VARCHAR(64) NOT NULL,
	archive_root_sha256 VARCHAR(64),
	catalog_revision BIGINT,
	ingest_source VARCHAR,
	description TEXT,
	description_search TEXT DEFAULT '' NOT NULL,
	description_revision BIGINT DEFAULT 0 NOT NULL,
	description_identity VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	description_mutation_state VARCHAR DEFAULT 'idle' NOT NULL,
	pending_description TEXT,
	pending_description_revision BIGINT,
	pending_description_identity VARCHAR(64),
	description_attempt_count INTEGER DEFAULT 0 NOT NULL,
	description_next_attempt_at VARCHAR,
	description_last_attempt_at VARCHAR,
	description_failure TEXT,
	tag_revision BIGINT DEFAULT 1 NOT NULL,
	tag_root_sha256 VARCHAR(64),
	tag_set_identity VARCHAR(64) DEFAULT 'd99a47346b904680a2b3182b3950c159b297a427edfd0c8a23124b7bfb296ed9' NOT NULL,
	tag_head_identity VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	tag_mutation_operation_id VARCHAR,
	created_by_principal_id VARCHAR NOT NULL,
	created_by_key_id VARCHAR,
	created_at VARCHAR NOT NULL,
	is_published BOOLEAN DEFAULT true NOT NULL,
	artifact_count BIGINT DEFAULT 0 NOT NULL,
	artifact_bytes BIGINT DEFAULT 0 NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_collections_application_idempotency_key UNIQUE (created_by_principal_id, creation_idempotency_key),
	CONSTRAINT ck_collections_artifact_count CHECK (artifact_count >= 0),
	CONSTRAINT ck_collections_artifact_bytes CHECK (artifact_bytes >= 0),
	CONSTRAINT ck_collections_provenance_identity CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_artifact_set_identity CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_inventory_identity CHECK (length(inventory_identity) = 64),
	CONSTRAINT ck_collections_archive_root_sha256 CHECK (archive_root_sha256 IS NULL OR length(archive_root_sha256) = 64),
	CONSTRAINT ck_collections_catalog_revision CHECK (catalog_revision IS NULL OR catalog_revision > 0),
	CONSTRAINT ck_collections_description_bytes CHECK (description IS NULL OR octet_length(description) <= 32768),
	CONSTRAINT ck_collections_description_search CHECK (description IS NULL AND description_search = '' OR description IS NOT NULL AND length(description_search) > 0),
	CONSTRAINT ck_collections_description_revision CHECK (description_revision >= 0 AND description_revision <= 9007199254740991),
	CONSTRAINT ck_collections_description_identity CHECK (length(description_identity) = 64 AND lower(description_identity) = description_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_initial_description CHECK (description_revision > 0 OR description IS NULL),
	CONSTRAINT ck_collections_description_mutation_state CHECK (description_mutation_state IN ('idle','pending','publishing','retry_wait')),
	CONSTRAINT ck_collections_description_pending CHECK (description_mutation_state = 'idle' AND pending_description_revision IS NULL AND pending_description_identity IS NULL AND description_next_attempt_at IS NULL OR description_mutation_state != 'idle' AND pending_description_revision IS NOT NULL AND pending_description_revision = description_revision + 1 AND pending_description_identity IS NOT NULL AND description_next_attempt_at IS NOT NULL),
	CONSTRAINT ck_collections_pending_description_revision CHECK (pending_description_revision IS NULL OR pending_description_revision <= 9007199254740991),
	CONSTRAINT ck_collections_pending_description_bytes CHECK (pending_description IS NULL OR octet_length(pending_description) <= 32768),
	CONSTRAINT ck_collections_pending_description_identity CHECK (pending_description_identity IS NULL OR length(pending_description_identity) = 64 AND lower(pending_description_identity) = pending_description_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(pending_description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_description_attempt_count CHECK (description_attempt_count >= 0),
	CONSTRAINT ck_collections_tag_revision CHECK (tag_revision >= 1 AND tag_revision <= 9007199254740991),
	CONSTRAINT ck_collections_tag_root_sha256 CHECK (tag_root_sha256 IS NULL OR length(tag_root_sha256) = 64 AND lower(tag_root_sha256) = tag_root_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_tag_set_identity CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_tag_head_identity CHECK (length(tag_head_identity) = 64 AND lower(tag_head_identity) = tag_head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_creation_identity_sha256_hex CHECK (length(creation_identity_sha256) = 64 AND lower(creation_identity_sha256) = creation_identity_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(creation_identity_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_archive_generation_hex CHECK (length(archive_generation) = 64 AND lower(archive_generation) = archive_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_artifact_set_identity_hex CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_provenance_identity_hex CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_inventory_identity_hex CHECK (length(inventory_identity) = 64 AND lower(inventory_identity) = inventory_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(inventory_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_archive_root_sha256_hex CHECK (archive_root_sha256 IS NULL OR length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_description_identity_hex CHECK (length(description_identity) = 64 AND lower(description_identity) = description_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_pending_description_identity_hex CHECK (pending_description_identity IS NULL OR length(pending_description_identity) = 64 AND lower(pending_description_identity) = pending_description_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(pending_description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_tag_root_sha256_hex CHECK (tag_root_sha256 IS NULL OR length(tag_root_sha256) = 64 AND lower(tag_root_sha256) = tag_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_tag_set_identity_hex CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_tag_head_identity_hex CHECK (length(tag_head_identity) = 64 AND lower(tag_head_identity) = tag_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collections_artifact_bytes_id ON collections (artifact_bytes, id)
    """.strip(),
    """
CREATE INDEX ix_collections_artifact_count_id ON collections (artifact_count, id)
    """.strip(),
    """
CREATE INDEX ix_collections_created_at_id ON collections (created_at, id)
    """.strip(),
    """
CREATE INDEX ix_collections_description_search_trgm ON collections (description_search)
    """.strip(),
    """
CREATE INDEX ix_collections_encryption_format ON collections (encryption_format, id)
    """.strip(),
    """
CREATE INDEX ix_collections_passphrase_id ON collections (passphrase_id, id)
    """.strip(),
    """
CREATE INDEX ix_collections_search_trgm ON collections (search_text)
    """.strip(),
    """
CREATE TABLE lifecycle_events (
	sequence INTEGER NOT NULL,
	event_id VARCHAR NOT NULL,
	owner_principal_id VARCHAR NOT NULL,
	subject VARCHAR,
	event_json TEXT NOT NULL,
	context_json TEXT,
	context_expires_at VARCHAR,
	PRIMARY KEY (sequence),
	UNIQUE (event_id)
)
    """.strip(),
    """
CREATE INDEX ix_lifecycle_events_context_expiry ON lifecycle_events (context_expires_at, sequence)
    """.strip(),
    """
CREATE INDEX ix_lifecycle_events_owner_sequence ON lifecycle_events (owner_principal_id, sequence)
    """.strip(),
    """
CREATE INDEX ix_lifecycle_events_owner_subject_context ON lifecycle_events (owner_principal_id, subject, context_expires_at)
    """.strip(),
    """
CREATE TABLE retrieval_plans (
	id VARCHAR NOT NULL,
	principal_id VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	idempotency_key VARCHAR NOT NULL,
	creation_identity_sha256 VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	request_json TEXT NOT NULL,
	lease_seconds BIGINT NOT NULL,
	restore_policy VARCHAR NOT NULL,
	source_store VARCHAR,
	created_at VARCHAR NOT NULL,
	ready_at VARCHAR,
	expires_at VARCHAR NOT NULL,
	failure TEXT,
	next_artifact_order INTEGER NOT NULL,
	next_placement_sequence VARCHAR(64) NOT NULL,
	object_count VARCHAR(64) NOT NULL,
	retrieval_bytes VARCHAR(64) NOT NULL,
	requires_restore BOOLEAN NOT NULL,
	artifact_commitment_sha256 VARCHAR(64) NOT NULL,
	segment_commitment_sha256 VARCHAR(64) NOT NULL,
	etag VARCHAR(64),
	PRIMARY KEY (id),
	CONSTRAINT uq_retrieval_plans_key_idempotency UNIQUE (principal_id, initiated_by_key_id, idempotency_key),
	CONSTRAINT ck_retrieval_plans_state CHECK (state IN ('planning','ready','consumed','expired','failed')),
	CONSTRAINT ck_retrieval_plans_lease CHECK (lease_seconds > 0),
	CONSTRAINT ck_retrieval_plans_restore_policy CHECK (restore_policy IN ('allow','never')),
	CONSTRAINT ck_retrieval_plans_artifact_order CHECK (next_artifact_order >= 0),
	CONSTRAINT ck_retrieval_plans_creation_identity_sha256_hex CHECK (length(creation_identity_sha256) = 64 AND lower(creation_identity_sha256) = creation_identity_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(creation_identity_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_plans_artifact_commitment_sha256_hex CHECK (length(artifact_commitment_sha256) = 64 AND lower(artifact_commitment_sha256) = artifact_commitment_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_commitment_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_plans_segment_commitment_sha256_hex CHECK (length(segment_commitment_sha256) = 64 AND lower(segment_commitment_sha256) = segment_commitment_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(segment_commitment_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_plans_etag_hex CHECK (etag IS NULL OR length(etag) = 64 AND lower(etag) = etag AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(etag, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plans_owner ON retrieval_plans (principal_id, initiated_by_key_id, id)
    """.strip(),
    """
CREATE TABLE storage_incarnations (
	id VARCHAR(36) NOT NULL,
	kind VARCHAR NOT NULL,
	name VARCHAR NOT NULL,
	state VARCHAR NOT NULL,
	binding_generation BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	last_bound_at VARCHAR,
	last_read_mode VARCHAR,
	PRIMARY KEY (kind, name),
	CONSTRAINT uq_storage_incarnations_id_name UNIQUE (id, name),
	CONSTRAINT ck_storage_incarnations_kind CHECK (kind IN ('archive','cache')),
	CONSTRAINT ck_storage_incarnations_state CHECK (state IN ('bound','disabled','retired')),
	CONSTRAINT ck_storage_incarnations_generation CHECK (binding_generation >= 1),
	CONSTRAINT ck_storage_incarnations_read_mode CHECK (last_read_mode IS NULL OR last_read_mode IN ('immediate','restore_required')),
	CONSTRAINT ck_storage_incarnations_uuid4 CHECK (length(id) = 36 AND substr(id, 9, 1) = '-' AND substr(id, 14, 1) = '-' AND substr(id, 19, 1) = '-' AND substr(id, 24, 1) = '-' AND substr(id, 15, 1) = '4' AND substr(id, 20, 1) >= '8' AND substr(id, 20, 1) <= 'b' AND length(replace(id, '-', '')) = 32 AND lower(replace(id, '-', '')) = replace(id, '-', '') AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '-', ''), '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0)
)
    """.strip(),
    """
CREATE INDEX ix_storage_incarnations_state ON storage_incarnations (kind, state, name)
    """.strip(),
    """
CREATE TABLE app_key_access_grants (
	key_id VARCHAR NOT NULL,
	permission VARCHAR NOT NULL,
	resource VARCHAR NOT NULL,
	created_at VARCHAR NOT NULL,
	search_text VARCHAR NOT NULL GENERATED ALWAYS AS (lower(permission || ' ' || resource)),
	PRIMARY KEY (key_id, permission, resource),
	FOREIGN KEY(key_id) REFERENCES app_keys (id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_app_key_access_grants_created ON app_key_access_grants (created_at, key_id, permission, resource)
    """.strip(),
    """
CREATE INDEX ix_app_key_access_grants_permission ON app_key_access_grants (permission, resource, key_id)
    """.strip(),
    """
CREATE INDEX ix_app_key_access_grants_resource ON app_key_access_grants (resource, permission, key_id)
    """.strip(),
    """
CREATE INDEX ix_app_key_access_grants_search_trgm ON app_key_access_grants (search_text)
    """.strip(),
    """
CREATE TABLE archive_download_reservations (
	id VARCHAR NOT NULL,
	store VARCHAR NOT NULL,
	month_started_at VARCHAR NOT NULL,
	reserved_bytes BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	expires_at VARCHAR NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(store) REFERENCES archive_download_usage (store) ON DELETE CASCADE,
	CONSTRAINT ck_archive_download_reservations_bytes CHECK (reserved_bytes >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_archive_download_reservations_expiry ON archive_download_reservations (store, expires_at)
    """.strip(),
    """
CREATE TABLE collection_archive_copies (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	state VARCHAR NOT NULL,
	archive_storage_prefix VARCHAR,
	last_uploaded_at VARCHAR,
	last_verified_at VARCHAR,
	failure VARCHAR,
	PRIMARY KEY (collection_id, store),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_collection_archive_copies_state CHECK (state IN ('pending','uploading','uploaded','retrying','failed'))
)
    """.strip(),
    """
CREATE TABLE collection_artifacts (
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	custody_receipt_json TEXT,
	PRIMARY KEY (collection_id, artifact_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_artifacts_bytes CHECK (bytes >= 0 AND bytes < 9223372036854775808),
	CONSTRAINT ck_collection_artifacts_id CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_artifacts_sha256 CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_artifacts_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_artifacts_collection_bytes ON collection_artifacts (collection_id, bytes, artifact_id)
    """.strip(),
    """
CREATE INDEX ix_collection_artifacts_digest ON collection_artifacts (collection_id, sha256, artifact_id)
    """.strip(),
    """
CREATE TABLE collection_mutable_document_reclamations (
	receipt_identity VARCHAR(64) NOT NULL,
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	document_kind VARCHAR NOT NULL,
	object_path VARCHAR NOT NULL,
	provider_revision VARCHAR NOT NULL,
	stored_bytes BIGINT NOT NULL,
	stored_sha256 VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	next_attempt_at VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (receipt_identity),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_mutable_document_reclamations_identity CHECK (length(receipt_identity) = 64 AND lower(receipt_identity) = receipt_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(receipt_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_mutable_document_reclamations_kind CHECK (document_kind IN ('description','tag_head')),
	CONSTRAINT ck_mutable_document_reclamations_bytes CHECK (stored_bytes > 0),
	CONSTRAINT ck_mutable_document_reclamations_stored_sha256 CHECK (length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_mutable_document_reclamations_state CHECK (state IN ('pending','deleting','retry_wait')),
	CONSTRAINT ck_sha256_22e6e1bdfada4730 CHECK (length(receipt_identity) = 64 AND lower(receipt_identity) = receipt_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(receipt_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_c2ced24a99b9db78 CHECK (length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_mutable_document_reclamations_due ON collection_mutable_document_reclamations (state, next_attempt_at, receipt_identity)
    """.strip(),
    """
CREATE INDEX ix_collection_mutable_document_reclamations_owner ON collection_mutable_document_reclamations (collection_id, store, document_kind)
    """.strip(),
    """
CREATE TABLE collection_processing_claims (
	id VARCHAR(64) NOT NULL,
	work_id VARCHAR(64) NOT NULL,
	consumer_app VARCHAR NOT NULL,
	consumer_key_id VARCHAR,
	purpose VARCHAR NOT NULL,
	work_document_json TEXT NOT NULL,
	work_document_sha256 VARCHAR(64) NOT NULL,
	execution_id VARCHAR(64),
	controller_evidence_json TEXT,
	controller_evidence_sha256 VARCHAR(64),
	operation_id VARCHAR,
	operation_sha256 VARCHAR(64),
	result_kind VARCHAR,
	operation_contract_json TEXT,
	output_policy_json TEXT,
	source_collection_retirement_permitted BOOLEAN NOT NULL,
	settlement_outcome_binding_json TEXT,
	effect_settlement_sha256 VARCHAR(64),
	no_output_settlement_sha256 VARCHAR(64),
	input_count BIGINT NOT NULL,
	input_hash_state TEXT,
	input_set_sha256 VARCHAR(64),
	inputs_sealed_at VARCHAR,
	artifact_count BIGINT NOT NULL,
	artifact_bytes BIGINT NOT NULL,
	artifact_hash_state TEXT,
	artifact_set_sha256 VARCHAR(64),
	artifacts_sealed_at VARCHAR,
	outcome_count BIGINT NOT NULL,
	outcome_state VARCHAR NOT NULL,
	outcome_hash_state TEXT,
	outcome_validation_cursor VARCHAR,
	outcome_validation_count BIGINT NOT NULL,
	outcome_set_sha256 VARCHAR(64),
	outcome_expected_count BIGINT,
	outcome_expected_sha256 VARCHAR(64),
	outcome_failure TEXT,
	outcomes_sealed_at VARCHAR,
	source_collection_retirement_policy VARCHAR,
	source_collection_retirement_grace_seconds BIGINT NOT NULL,
	plan_sealed_at VARCHAR,
	state VARCHAR NOT NULL,
	fence BIGINT NOT NULL,
	expires_at VARCHAR NOT NULL,
	output_collection_id INTEGER,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	settled_at VARCHAR,
	abandoned_at VARCHAR,
	abandonment_reason TEXT,
	released_at VARCHAR,
	PRIMARY KEY (id),
	CONSTRAINT uq_collection_processing_claims_owner_work UNIQUE (consumer_app, purpose, work_id),
	CONSTRAINT ck_collection_processing_claims_state CHECK (state IN ('active','settled','retiring','abandoned','released')),
	CONSTRAINT ck_collection_processing_claims_outcome_state CHECK (outcome_state IN ('receiving','sealing','sealed','failed')),
	CONSTRAINT ck_collection_processing_claims_fence CHECK (fence >= 1),
	CONSTRAINT ck_processing_claim_result_kind CHECK (result_kind IS NULL OR result_kind IN ('collection','external-effect','no-output')),
	CONSTRAINT ck_processing_claim_expected_outcomes CHECK (outcome_expected_count IS NULL OR outcome_expected_count >= 1),
	CONSTRAINT ck_collection_processing_claims_grace CHECK (source_collection_retirement_grace_seconds >= 0),
	CONSTRAINT ck_collection_processing_claims_artifact_count CHECK (input_count >= 0 AND artifact_count >= 0 AND artifact_bytes >= 0 AND outcome_count >= 0 AND outcome_validation_count >= 0),
	CONSTRAINT ck_collection_processing_claims_id CHECK (length(id) = 64),
	CONSTRAINT ck_collection_processing_claims_work_id CHECK (length(work_id) = 64),
	CONSTRAINT ck_collection_processing_claims_document_sha256 CHECK (length(work_document_sha256) = 64),
	UNIQUE (execution_id),
	FOREIGN KEY(output_collection_id) REFERENCES collections (id) ON DELETE SET NULL,
	CONSTRAINT ck_collection_processing_claims_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_work_id_hex CHECK (length(work_id) = 64 AND lower(work_id) = work_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(work_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_work_document_sha256_hex CHECK (length(work_document_sha256) = 64 AND lower(work_document_sha256) = work_document_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(work_document_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_execution_id_hex CHECK (execution_id IS NULL OR length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_c09acb3cbfceaefd CHECK (controller_evidence_sha256 IS NULL OR length(controller_evidence_sha256) = 64 AND lower(controller_evidence_sha256) = controller_evidence_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(controller_evidence_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_operation_sha256_hex CHECK (operation_sha256 IS NULL OR length(operation_sha256) = 64 AND lower(operation_sha256) = operation_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(operation_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_effect_settlement_sha256_hex CHECK (effect_settlement_sha256 IS NULL OR length(effect_settlement_sha256) = 64 AND lower(effect_settlement_sha256) = effect_settlement_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(effect_settlement_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_3cc415e3f015ee6e CHECK (no_output_settlement_sha256 IS NULL OR length(no_output_settlement_sha256) = 64 AND lower(no_output_settlement_sha256) = no_output_settlement_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(no_output_settlement_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_input_set_sha256_hex CHECK (input_set_sha256 IS NULL OR length(input_set_sha256) = 64 AND lower(input_set_sha256) = input_set_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(input_set_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_artifact_set_sha256_hex CHECK (artifact_set_sha256 IS NULL OR length(artifact_set_sha256) = 64 AND lower(artifact_set_sha256) = artifact_set_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_outcome_set_sha256_hex CHECK (outcome_set_sha256 IS NULL OR length(outcome_set_sha256) = 64 AND lower(outcome_set_sha256) = outcome_set_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(outcome_set_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_outcome_expected_sha256_hex CHECK (outcome_expected_sha256 IS NULL OR length(outcome_expected_sha256) = 64 AND lower(outcome_expected_sha256) = outcome_expected_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(outcome_expected_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_expiry ON collection_processing_claims (state, expires_at)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_created ON collection_processing_claims (consumer_app, created_at, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_execution ON collection_processing_claims (consumer_app, execution_id, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_expires ON collection_processing_claims (consumer_app, expires_at, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_state ON collection_processing_claims (consumer_app, state, updated_at)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_state_id ON collection_processing_claims (consumer_app, state, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_updated ON collection_processing_claims (consumer_app, updated_at, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_work_id ON collection_processing_claims (consumer_app, work_id, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_work ON collection_processing_claims (work_id, consumer_app)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_generations (
	build_id VARCHAR(36) NOT NULL,
	collection_id INTEGER NOT NULL,
	archive_generation VARCHAR(64) NOT NULL,
	archive_root_sha256 VARCHAR(64) NOT NULL,
	provenance_identity VARCHAR(64) NOT NULL,
	core_contract_sha256 VARCHAR(64) NOT NULL,
	extraction_contract_sha256 VARCHAR(64) NOT NULL,
	dataset_sha256 VARCHAR(64),
	generation_id VARCHAR(64),
	complete BOOLEAN NOT NULL,
	expected_epoch BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	completed_at VARCHAR,
	PRIMARY KEY (build_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_generation_epoch CHECK (expected_epoch >= 1),
	CONSTRAINT ck_provenance_index_generation_complete CHECK (complete = false OR dataset_sha256 IS NOT NULL AND generation_id IS NOT NULL),
	CONSTRAINT ck_sha256_a31549d68f2cf907 CHECK (length(archive_generation) = 64 AND lower(archive_generation) = archive_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_38d95a1c5333b85a CHECK (length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2186884c8f926f01 CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_28b6df56427a7530 CHECK (length(core_contract_sha256) = 64 AND lower(core_contract_sha256) = core_contract_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(core_contract_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_9057b9dbd8d2d5aa CHECK (length(extraction_contract_sha256) = 64 AND lower(extraction_contract_sha256) = extraction_contract_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(extraction_contract_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_05a8fa01de862d85 CHECK (dataset_sha256 IS NULL OR length(dataset_sha256) = 64 AND lower(dataset_sha256) = dataset_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dataset_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_generations_generation_id_hex CHECK (generation_id IS NULL OR length(generation_id) = 64 AND lower(generation_id) = generation_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(generation_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_generations_collection ON collection_provenance_index_generations (collection_id, complete)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_state (
	collection_id INTEGER NOT NULL,
	epoch BIGINT NOT NULL,
	active_build_id VARCHAR(36),
	pending_build_id VARCHAR(36),
	phase VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (collection_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_state_epoch CHECK (epoch >= 1),
	CONSTRAINT ck_provenance_index_state_phase CHECK (phase IN ('indexing','ready','failed'))
)
    """.strip(),
    """
CREATE TABLE collection_provenance_journals (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	entries BIGINT NOT NULL,
	terminal_entry_id VARCHAR NOT NULL,
	terminal_sequence BIGINT NOT NULL,
	terminal_json_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, journal_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_journals_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_provenance_journals_entries CHECK (entries >= 0),
	CONSTRAINT ck_provenance_journals_terminal_sequence CHECK (terminal_sequence >= 0),
	CONSTRAINT ck_provenance_journals_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_provenance_journals_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_journals_terminal_json_sha256_hex CHECK (length(terminal_json_sha256) = 64 AND lower(terminal_json_sha256) = terminal_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_journals_sha256 ON collection_provenance_journals (sha256, collection_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_verifications (
	collection_id INTEGER NOT NULL,
	state VARCHAR NOT NULL,
	requested_by_principal_id VARCHAR NOT NULL,
	requested_by_key_id VARCHAR,
	requested_at VARCHAR NOT NULL,
	started_at VARCHAR,
	finished_at VARCHAR,
	next_attempt_at VARCHAR NOT NULL,
	attempts INTEGER NOT NULL,
	cancel_requested BOOLEAN NOT NULL,
	result_json TEXT,
	failure TEXT,
	phase VARCHAR DEFAULT 'metadata' NOT NULL,
	checkpoint_json TEXT DEFAULT '{}' NOT NULL,
	PRIMARY KEY (collection_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_provenance_verifications_state CHECK (state IN ('queued','running','canceling','succeeded','failed','canceled')),
	CONSTRAINT ck_collection_provenance_verifications_attempts CHECK (attempts >= 0),
	CONSTRAINT ck_collection_provenance_verifications_phase CHECK (phase IN ('metadata','identity-tree','identity-bindings','identity-journals','journal-entries','references','reachability','cleanup','complete'))
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_verifications_due ON collection_provenance_verifications (state, next_attempt_at)
    """.strip(),
    """
CREATE TABLE collection_tag_memberships (
	collection_id INTEGER NOT NULL,
	tag_sha256 VARCHAR(64) NOT NULL,
	added_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, tag_sha256),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	FOREIGN KEY(tag_sha256) REFERENCES collection_tags (tag_sha256) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_memberships_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_memberships_tag ON collection_tag_memberships (tag_sha256, collection_id)
    """.strip(),
    """
CREATE TABLE collection_tag_mutations (
	collection_id INTEGER NOT NULL,
	operation_id VARCHAR NOT NULL,
	action VARCHAR NOT NULL,
	tag TEXT NOT NULL,
	tag_sha256 VARCHAR(64) NOT NULL,
	expected_revision BIGINT NOT NULL,
	expected_tag_set_identity VARCHAR(64) NOT NULL,
	result_revision BIGINT NOT NULL,
	result_root_sha256 VARCHAR(64),
	result_tag_set_identity VARCHAR(64) NOT NULL,
	result_head_identity VARCHAR(64) NOT NULL,
	changed BOOLEAN NOT NULL,
	state VARCHAR NOT NULL,
	initiated_by_app VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (collection_id, operation_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_mutations_action CHECK (action IN ('add','remove')),
	CONSTRAINT ck_collection_tag_mutations_state CHECK (state IN ('pending','retry_wait','succeeded')),
	CONSTRAINT ck_collection_tag_mutations_tag_bytes CHECK (octet_length(tag) > 0 AND octet_length(tag) <= 65536),
	CONSTRAINT ck_collection_tag_mutations_expected_revision CHECK (expected_revision >= 1 AND expected_revision < 9007199254740991),
	CONSTRAINT ck_collection_tag_mutations_result_revision CHECK (changed AND result_revision = expected_revision + 1 OR NOT changed AND result_revision = expected_revision),
	CONSTRAINT ck_collection_tag_mutations_tag_sha256 CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutations_expected_identity CHECK (length(expected_tag_set_identity) = 64 AND lower(expected_tag_set_identity) = expected_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(expected_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutations_result_identity CHECK (length(result_tag_set_identity) = 64 AND lower(result_tag_set_identity) = result_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutations_head_identity CHECK (length(result_head_identity) = 64 AND lower(result_head_identity) = result_head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutations_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_mutations_expected_tag_set_identity_hex CHECK (length(expected_tag_set_identity) = 64 AND lower(expected_tag_set_identity) = expected_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(expected_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_mutations_result_root_sha256_hex CHECK (result_root_sha256 IS NULL OR length(result_root_sha256) = 64 AND lower(result_root_sha256) = result_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_mutations_result_tag_set_identity_hex CHECK (length(result_tag_set_identity) = 64 AND lower(result_tag_set_identity) = result_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_mutations_result_head_identity_hex CHECK (length(result_head_identity) = 64 AND lower(result_head_identity) = result_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_mutations_work ON collection_tag_mutations (state, updated_at, collection_id)
    """.strip(),
    """
CREATE TABLE collection_tag_node_edges (
	parent_digest VARCHAR(64) NOT NULL,
	child_digest VARCHAR(64) NOT NULL,
	PRIMARY KEY (parent_digest, child_digest),
	FOREIGN KEY(parent_digest) REFERENCES collection_tag_nodes (digest),
	FOREIGN KEY(child_digest) REFERENCES collection_tag_nodes (digest),
	CONSTRAINT ck_collection_tag_node_edges_parent_digest CHECK (length(parent_digest) = 64 AND lower(parent_digest) = parent_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(parent_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_edges_child_digest CHECK (length(child_digest) = 64 AND lower(child_digest) = child_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(child_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_edges_parent_digest_hex CHECK (length(parent_digest) = 64 AND lower(parent_digest) = parent_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(parent_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_node_edges_child_digest_hex CHECK (length(child_digest) = 64 AND lower(child_digest) = child_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(child_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_node_edges_child ON collection_tag_node_edges (child_digest, parent_digest)
    """.strip(),
    """
CREATE TABLE collection_tag_revisions (
	collection_id INTEGER NOT NULL,
	revision BIGINT NOT NULL,
	root_sha256 VARCHAR(64),
	tag_set_identity VARCHAR(64) NOT NULL,
	head_identity VARCHAR(64) NOT NULL,
	created_at VARCHAR NOT NULL,
	cleanup_started_at VARCHAR,
	PRIMARY KEY (collection_id, revision),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_revisions_revision CHECK (revision >= 1 AND revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_revisions_root CHECK (root_sha256 IS NULL OR length(root_sha256) = 64 AND lower(root_sha256) = root_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_revisions_set_identity CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_revisions_head_identity CHECK (length(head_identity) = 64 AND lower(head_identity) = head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_revisions_root_sha256_hex CHECK (root_sha256 IS NULL OR length(root_sha256) = 64 AND lower(root_sha256) = root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_revisions_tag_set_identity_hex CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_revisions_head_identity_hex CHECK (length(head_identity) = 64 AND lower(head_identity) = head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_revisions_cleanup ON collection_tag_revisions (cleanup_started_at, collection_id, revision)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_revisions_root ON collection_tag_revisions (root_sha256)
    """.strip(),
    """
CREATE TABLE collection_upload_copy_intents (
	collection_id INTEGER NOT NULL,
	destination_store VARCHAR NOT NULL,
	destination_incarnation_id VARCHAR(36) NOT NULL,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	initiated_by_app VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR NOT NULL,
	event_context_json TEXT,
	use_cache BOOLEAN NOT NULL,
	state VARCHAR NOT NULL,
	accepted_at VARCHAR NOT NULL,
	next_attempt_at VARCHAR,
	attempts INTEGER NOT NULL,
	handed_off_at VARCHAR,
	job_created BOOLEAN,
	failure_code VARCHAR,
	PRIMARY KEY (collection_id, destination_store),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(destination_incarnation_id, destination_store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_collection_upload_copy_intents_state CHECK (state IN ('accepted','pending','handed_off','failed','canceled')),
	CONSTRAINT ck_collection_upload_copy_intents_attempts CHECK (attempts >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_collection_upload_copy_intents_due ON collection_upload_copy_intents (state, next_attempt_at)
    """.strip(),
    """
CREATE TABLE collection_uploads (
	collection_id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
	idempotency_key VARCHAR NOT NULL,
	creation_identity_sha256 VARCHAR(64) NOT NULL,
	initial_tag_set_identity VARCHAR(64) NOT NULL,
	archive_generation VARCHAR(64) NOT NULL,
	ingest_source VARCHAR,
	description TEXT,
	description_revision BIGINT,
	description_identity VARCHAR(64),
	description_publication_receipt_json TEXT,
	tag_revision BIGINT,
	tag_staging_root_sha256 VARCHAR(64),
	tag_staging_set_identity VARCHAR(64) DEFAULT 'd99a47346b904680a2b3182b3950c159b297a427edfd0c8a23124b7bfb296ed9' NOT NULL,
	tag_root_sha256 VARCHAR(64),
	tag_set_identity VARCHAR(64),
	tag_head_identity VARCHAR(64),
	tag_publication_receipt_json TEXT,
	provenance_identity VARCHAR(64),
	completion_requirement_json TEXT,
	completion_journal_id VARCHAR(45),
	completion_recorded_at VARCHAR,
	completion_records_sha256 VARCHAR(64),
	completion_receipt_json TEXT,
	encryption_format VARCHAR NOT NULL,
	passphrase_id VARCHAR NOT NULL,
	initiated_by_principal_id VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	event_context_json TEXT,
	state VARCHAR NOT NULL,
	custody_mode VARCHAR NOT NULL,
	lease_expires_at VARCHAR,
	orphaned_at VARCHAR,
	archive_store VARCHAR NOT NULL,
	archive_incarnation_id VARCHAR(36) NOT NULL,
	use_cache BOOLEAN NOT NULL,
	copy_to_json TEXT NOT NULL,
	opened_at VARCHAR NOT NULL,
	last_activity_at VARCHAR NOT NULL,
	closed_at VARCHAR,
	archive_phase VARCHAR NOT NULL,
	archive_phase_updated_at VARCHAR NOT NULL,
	archive_attempt_count INTEGER NOT NULL,
	archive_next_attempt_at VARCHAR,
	archive_last_attempt_at VARCHAR,
	archive_claim_id VARCHAR(64),
	archive_failure VARCHAR,
	archive_storage_prefix VARCHAR NOT NULL,
	delivery_context_id VARCHAR NOT NULL,
	planner_checkpoint_json TEXT NOT NULL,
	planner_next_sequence VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	registration_revision BIGINT DEFAULT 0 NOT NULL,
	active_registration_id VARCHAR(64),
	archive_tree_next_artifact_order BIGINT DEFAULT 0 NOT NULL,
	archive_tree_after_artifact_id VARCHAR(64),
	archive_tree_hash_state TEXT,
	archive_tree_sha256 VARCHAR(64),
	archive_volume_next_sequence VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	archive_volume_hash_state TEXT,
	archive_ordered_volume_sha256 VARCHAR(64),
	archive_terminal_receipt_json TEXT,
	provenance_validation_next_artifact_order BIGINT DEFAULT 0 NOT NULL,
	provenance_validation_after_artifact_id VARCHAR(64),
	provenance_closure_validated BOOLEAN DEFAULT false NOT NULL,
	provenance_history_after_artifact_id VARCHAR(64),
	provenance_histories_sealed BOOLEAN DEFAULT false NOT NULL,
	provenance_archive_next_artifact_order BIGINT DEFAULT 0 NOT NULL,
	provenance_archive_after_artifact_id VARCHAR(64),
	provenance_archive_last_journal_id VARCHAR,
	provenance_archive_current_journal_id VARCHAR,
	provenance_archive_current_journal_offset BIGINT DEFAULT 0 NOT NULL,
	provenance_archive_next_sequence VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	provenance_archive_hash_state TEXT,
	provenance_archive_binding_tree_state TEXT,
	provenance_archive_journal_count VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	provenance_archive_ordered_sha256 VARCHAR(64),
	provenance_archive_terminal_receipt_json TEXT,
	provenance_archive_root_receipt_json TEXT,
	archive_root_receipt_json TEXT,
	final_authority_json TEXT,
	catalog_phase VARCHAR DEFAULT 'artifact-set-identity' NOT NULL,
	catalog_cursor_json TEXT DEFAULT '{}' NOT NULL,
	catalog_hash_state TEXT,
	catalog_artifact_set_identity VARCHAR(64),
	catalog_inventory_identity VARCHAR(64),
	artifact_count BIGINT DEFAULT 0 NOT NULL,
	artifact_bytes BIGINT DEFAULT 0 NOT NULL,
	payload_sealed_artifact_count BIGINT DEFAULT 0 NOT NULL,
	payload_sealed_artifact_bytes BIGINT DEFAULT 0 NOT NULL,
	safe_release_artifact_count BIGINT DEFAULT 0 NOT NULL,
	safe_release_artifact_bytes BIGINT DEFAULT 0 NOT NULL,
	uploaded_payload_bytes BIGINT DEFAULT 0 NOT NULL,
	search_text VARCHAR NOT NULL,
	FOREIGN KEY(archive_incarnation_id, archive_store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_collection_uploads_artifact_count CHECK (artifact_count >= 0),
	CONSTRAINT ck_collection_uploads_tree_progress CHECK (archive_tree_next_artifact_order >= 0),
	CONSTRAINT ck_collection_uploads_volume_progress CHECK (length(archive_volume_next_sequence) = 64 AND lower(archive_volume_next_sequence) = archive_volume_next_sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_volume_next_sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_provenance_progress CHECK (provenance_validation_next_artifact_order >= 0 AND provenance_archive_next_artifact_order >= 0 AND provenance_archive_current_journal_offset >= 0 AND length(provenance_archive_next_sequence) = 64 AND lower(provenance_archive_next_sequence) = provenance_archive_next_sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_archive_next_sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0 AND length(provenance_archive_journal_count) = 64 AND lower(provenance_archive_journal_count) = provenance_archive_journal_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_archive_journal_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_catalog_phase CHECK (catalog_phase IN ('artifact-set-identity','inventory-identity','collection','tags','artifacts','journals','bindings','provenance-segments','archive-objects','artifact-objects','index','terminal','complete')),
	CONSTRAINT ck_collection_uploads_artifact_bytes CHECK (artifact_bytes >= 0),
	CONSTRAINT ck_collection_uploads_payload_sealed_artifact_count CHECK (payload_sealed_artifact_count >= 0 AND payload_sealed_artifact_count <= artifact_count),
	CONSTRAINT ck_collection_uploads_payload_sealed_artifact_bytes CHECK (payload_sealed_artifact_bytes >= 0 AND payload_sealed_artifact_bytes <= artifact_bytes),
	CONSTRAINT ck_collection_uploads_empty_payload_seal CHECK (payload_sealed_artifact_count > 0 OR payload_sealed_artifact_bytes = 0),
	CONSTRAINT ck_collection_uploads_safe_release_progress CHECK (safe_release_artifact_count >= 0 AND safe_release_artifact_count <= payload_sealed_artifact_count AND safe_release_artifact_bytes >= 0 AND safe_release_artifact_bytes <= payload_sealed_artifact_bytes),
	CONSTRAINT ck_collection_uploads_uploaded_payload_bytes CHECK (uploaded_payload_bytes >= 0),
	CONSTRAINT ck_collection_uploads_state CHECK (state IN ('open','closing','uploading','finalizing','orphaned','discarding')),
	CONSTRAINT ck_collection_uploads_custody_mode CHECK (custody_mode IN ('producer-retained','custody-transfer')),
	CONSTRAINT ck_collection_uploads_archive_phase CHECK (archive_phase IN ('planning','uploading','finalization_queued','finalizing','retry_wait','orphaned','discarding')),
	CONSTRAINT ck_collection_uploads_description_bytes CHECK (description IS NULL OR octet_length(description) <= 32768),
	CONSTRAINT ck_collection_uploads_description_state CHECK (description_revision IS NULL AND description_identity IS NULL OR description_revision >= 0 AND description_revision <= 9007199254740991 AND description_identity IS NOT NULL),
	CONSTRAINT ck_collection_uploads_tag_state CHECK (tag_revision IS NULL AND tag_set_identity IS NULL AND tag_head_identity IS NULL OR tag_revision >= 1 AND tag_revision <= 9007199254740991 AND tag_set_identity IS NOT NULL AND tag_head_identity IS NOT NULL),
	CONSTRAINT ck_collection_uploads_tag_root CHECK (tag_root_sha256 IS NULL OR length(tag_root_sha256) = 64 AND lower(tag_root_sha256) = tag_root_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_tag_staging_root CHECK (tag_staging_root_sha256 IS NULL OR length(tag_staging_root_sha256) = 64 AND lower(tag_staging_root_sha256) = tag_staging_root_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_staging_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_tag_staging_identity CHECK (length(tag_staging_set_identity) = 64 AND lower(tag_staging_set_identity) = tag_staging_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_staging_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_initial_tag_set_identity CHECK (length(initial_tag_set_identity) = 64 AND lower(initial_tag_set_identity) = initial_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(initial_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_attempt_count CHECK (archive_attempt_count >= 0),
	CONSTRAINT ck_collection_uploads_creation_identity_sha256_hex CHECK (length(creation_identity_sha256) = 64 AND lower(creation_identity_sha256) = creation_identity_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(creation_identity_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_initial_tag_set_identity_hex CHECK (length(initial_tag_set_identity) = 64 AND lower(initial_tag_set_identity) = initial_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(initial_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_generation_hex CHECK (length(archive_generation) = 64 AND lower(archive_generation) = archive_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_description_identity_hex CHECK (description_identity IS NULL OR length(description_identity) = 64 AND lower(description_identity) = description_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_staging_root_sha256_hex CHECK (tag_staging_root_sha256 IS NULL OR length(tag_staging_root_sha256) = 64 AND lower(tag_staging_root_sha256) = tag_staging_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_staging_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_staging_set_identity_hex CHECK (length(tag_staging_set_identity) = 64 AND lower(tag_staging_set_identity) = tag_staging_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_staging_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_root_sha256_hex CHECK (tag_root_sha256 IS NULL OR length(tag_root_sha256) = 64 AND lower(tag_root_sha256) = tag_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_set_identity_hex CHECK (tag_set_identity IS NULL OR length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_head_identity_hex CHECK (tag_head_identity IS NULL OR length(tag_head_identity) = 64 AND lower(tag_head_identity) = tag_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_provenance_identity_hex CHECK (provenance_identity IS NULL OR length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_completion_records_sha256_hex CHECK (completion_records_sha256 IS NULL OR length(completion_records_sha256) = 64 AND lower(completion_records_sha256) = completion_records_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(completion_records_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_tree_after_artifact_id_hex CHECK (archive_tree_after_artifact_id IS NULL OR length(archive_tree_after_artifact_id) = 64 AND lower(archive_tree_after_artifact_id) = archive_tree_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_tree_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_tree_sha256_hex CHECK (archive_tree_sha256 IS NULL OR length(archive_tree_sha256) = 64 AND lower(archive_tree_sha256) = archive_tree_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_tree_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_ordered_volume_sha256_hex CHECK (archive_ordered_volume_sha256 IS NULL OR length(archive_ordered_volume_sha256) = 64 AND lower(archive_ordered_volume_sha256) = archive_ordered_volume_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_ordered_volume_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_200bf9812aaa6966 CHECK (provenance_validation_after_artifact_id IS NULL OR length(provenance_validation_after_artifact_id) = 64 AND lower(provenance_validation_after_artifact_id) = provenance_validation_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_validation_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_c2034de0eaa04c44 CHECK (provenance_history_after_artifact_id IS NULL OR length(provenance_history_after_artifact_id) = 64 AND lower(provenance_history_after_artifact_id) = provenance_history_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_history_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_c13ae3d276f577ae CHECK (provenance_archive_after_artifact_id IS NULL OR length(provenance_archive_after_artifact_id) = 64 AND lower(provenance_archive_after_artifact_id) = provenance_archive_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_archive_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_provenance_archive_ordered_sha256_hex CHECK (provenance_archive_ordered_sha256 IS NULL OR length(provenance_archive_ordered_sha256) = 64 AND lower(provenance_archive_ordered_sha256) = provenance_archive_ordered_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_archive_ordered_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_catalog_artifact_set_identity_hex CHECK (catalog_artifact_set_identity IS NULL OR length(catalog_artifact_set_identity) = 64 AND lower(catalog_artifact_set_identity) = catalog_artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(catalog_artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_catalog_inventory_identity_hex CHECK (catalog_inventory_identity IS NULL OR length(catalog_inventory_identity) = 64 AND lower(catalog_inventory_identity) = catalog_inventory_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(catalog_inventory_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_active_registration CHECK (length(active_registration_id) = 64 AND lower(active_registration_id) = active_registration_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(active_registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_active_registration_id_hex CHECK (active_registration_id IS NULL OR length(active_registration_id) = 64 AND lower(active_registration_id) = active_registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(active_registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_claim_id_hex CHECK (archive_claim_id IS NULL OR length(archive_claim_id) = 64 AND lower(archive_claim_id) = archive_claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_planner_sequence CHECK (length(planner_next_sequence) = 64 AND lower(planner_next_sequence) = planner_next_sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(planner_next_sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_registration_revision CHECK (registration_revision >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_artifact_bytes ON collection_uploads (artifact_bytes, collection_id)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_artifact_count ON collection_uploads (artifact_count, collection_id)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_opened_at ON collection_uploads (opened_at, collection_id)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_search_trgm ON collection_uploads (search_text)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_state ON collection_uploads (state, collection_id)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_finalization_due ON collection_uploads (state, archive_next_attempt_at, collection_id) WHERE state = 'finalizing' AND archive_phase IN ('finalization_queued', 'retry_wait') AND archive_next_attempt_at IS NOT NULL
    """.strip(),
    """
CREATE UNIQUE INDEX ux_collection_uploads_principal_idempotency_key ON collection_uploads (initiated_by_principal_id, idempotency_key)
    """.strip(),
    """
CREATE TABLE key_download_reservations (
	id VARCHAR NOT NULL,
	key_id VARCHAR NOT NULL,
	job_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	month_started_at VARCHAR NOT NULL,
	reserved_bytes BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	expires_at VARCHAR NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(key_id) REFERENCES app_keys (id) ON DELETE CASCADE,
	CONSTRAINT ck_key_download_reservations_kind CHECK (kind IN ('job','stream')),
	CONSTRAINT ck_key_download_reservations_bytes CHECK (reserved_bytes >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_key_download_reservations_expiry ON key_download_reservations (expires_at, key_id)
    """.strip(),
    """
CREATE INDEX ix_key_download_reservations_job ON key_download_reservations (job_id, kind)
    """.strip(),
    """
CREATE INDEX ix_key_download_reservations_key_month ON key_download_reservations (key_id, month_started_at)
    """.strip(),
    """
CREATE TABLE key_download_usage (
	key_id VARCHAR NOT NULL,
	month_started_at VARCHAR NOT NULL,
	accounted_bytes BIGINT NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (key_id),
	FOREIGN KEY(key_id) REFERENCES app_keys (id) ON DELETE CASCADE,
	CONSTRAINT ck_key_download_usage_bytes CHECK (accounted_bytes >= 0)
)
    """.strip(),
    """
CREATE TABLE retrieval_cache_populations (
	generation VARCHAR(64) NOT NULL,
	begin_call_id VARCHAR(64),
	closed_receipt_json TEXT,
	abandonment_receipt_json TEXT,
	publication_json TEXT,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	collection_id INTEGER NOT NULL,
	object_id VARCHAR NOT NULL,
	cache_store VARCHAR,
	cache_incarnation_id VARCHAR(36),
	object_path VARCHAR,
	write_token VARCHAR,
	expected_bytes BIGINT NOT NULL,
	state VARCHAR NOT NULL,
	initiated_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (source_store, collection_id, object_id),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_retrieval_cache_populations_expected_bytes CHECK (expected_bytes >= 1),
	CONSTRAINT ck_retrieval_cache_populations_state CHECK (state IN ('waiting','admitting','admitted','writing','sealed','published','abandoning')),
	CONSTRAINT ck_retrieval_cache_populations_session CHECK (cache_store IS NULL AND object_path IS NULL AND write_token IS NULL AND state IN ('waiting','abandoning') OR cache_store IS NOT NULL AND object_path IS NOT NULL AND (write_token IS NULL AND state = 'admitting' OR write_token IS NOT NULL AND state IN ('admitted','writing','sealed','published') OR state = 'abandoning')),
	CONSTRAINT ck_retrieval_cache_populations_closed_receipt CHECK (state NOT IN ('sealed','published') OR begin_call_id IS NOT NULL AND closed_receipt_json IS NOT NULL),
	CONSTRAINT ck_retrieval_cache_populations_publication CHECK (publication_json IS NULL OR state = 'published' AND closed_receipt_json IS NOT NULL),
	CONSTRAINT ck_retrieval_cache_populations_abandonment CHECK (abandonment_receipt_json IS NULL OR state = 'abandoning' AND begin_call_id IS NOT NULL AND closed_receipt_json IS NULL AND publication_json IS NULL),
	CONSTRAINT ck_retrieval_cache_populations_generation_hex CHECK (length(generation) = 64 AND lower(generation) = generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_cache_populations_begin_call_id_hex CHECK (begin_call_id IS NULL OR length(begin_call_id) = 64 AND lower(begin_call_id) = begin_call_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(begin_call_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_populations_store_state ON retrieval_cache_populations (cache_store, state, updated_at, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE TABLE retrieval_cache_store_accounting (
	cache_store VARCHAR NOT NULL,
	cache_incarnation_id VARCHAR(36) NOT NULL,
	reserved_bytes BIGINT DEFAULT 0 NOT NULL,
	committed_bytes BIGINT DEFAULT 0 NOT NULL,
	generation BIGINT DEFAULT 0 NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (cache_store),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_retrieval_cache_store_accounting_reserved CHECK (reserved_bytes >= 0),
	CONSTRAINT ck_retrieval_cache_store_accounting_committed CHECK (committed_bytes >= 0),
	CONSTRAINT ck_retrieval_cache_store_accounting_generation CHECK (generation >= 0)
)
    """.strip(),
    """
CREATE TABLE retrieval_jobs (
	id VARCHAR NOT NULL,
	plan_id VARCHAR NOT NULL,
	principal_id VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	event_context_json TEXT,
	state VARCHAR NOT NULL,
	plan_etag VARCHAR(64) NOT NULL,
	lease_seconds BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	requested_at VARCHAR,
	restore_requested_at VARCHAR,
	ready_at VARCHAR,
	expires_at VARCHAR,
	next_poll_at VARCHAR,
	completed_at VARCHAR,
	canceled_at VARCHAR,
	failure TEXT,
	PRIMARY KEY (id),
	FOREIGN KEY(plan_id) REFERENCES retrieval_plans (id),
	UNIQUE (id, plan_id),
	CONSTRAINT ck_retrieval_jobs_state CHECK (state IN ('requested','ready','completed','canceled','expired','failed')),
	CONSTRAINT ck_retrieval_jobs_plan_etag CHECK (length(plan_etag) = 64),
	CONSTRAINT ck_retrieval_jobs_lease CHECK (lease_seconds > 0),
	UNIQUE (plan_id),
	CONSTRAINT ck_retrieval_jobs_plan_etag_hex CHECK (length(plan_etag) = 64 AND lower(plan_etag) = plan_etag AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plan_etag, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_jobs_due ON retrieval_jobs (state, next_poll_at, id)
    """.strip(),
    """
CREATE TABLE archive_copy_jobs (
	collection_id INTEGER NOT NULL,
	destination_store VARCHAR NOT NULL,
	destination_incarnation_id VARCHAR(36) NOT NULL,
	destination_storage_prefix VARCHAR NOT NULL,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	use_cache BOOLEAN NOT NULL,
	initiated_by_app VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	event_context_json TEXT,
	state VARCHAR NOT NULL,
	requested_at VARCHAR NOT NULL,
	read_requested_at VARCHAR,
	ready_at VARCHAR,
	expires_at VARCHAR,
	batch_start_order VARCHAR(65),
	batch_end_order VARCHAR(65),
	destination_discarded_at VARCHAR,
	next_attempt_at VARCHAR,
	finished_at VARCHAR,
	failure VARCHAR,
	search_text VARCHAR NOT NULL GENERATED ALWAYS AS (lower(CAST(collection_id AS TEXT) || ' ' || source_store || ' ' || destination_store || ' ' || state)),
	PRIMARY KEY (collection_id, destination_store),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(destination_incarnation_id, destination_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, source_store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_archive_copy_jobs_state CHECK (state IN ('requested','waiting','checking','copying','canceling','completed','failed','canceled')),
	CONSTRAINT ck_archive_copy_jobs_batch CHECK (batch_start_order IS NULL AND batch_end_order IS NULL OR batch_start_order IS NOT NULL AND batch_end_order >= batch_start_order),
	CONSTRAINT ck_archive_copy_jobs_batch_start_order CHECK (batch_start_order IS NULL OR length(batch_start_order) = 65 AND lower(batch_start_order) = batch_start_order AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(batch_start_order, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_archive_copy_jobs_batch_end_order CHECK (batch_end_order IS NULL OR length(batch_end_order) = 65 AND lower(batch_end_order) = batch_end_order AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(batch_end_order, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0)
)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_destination ON archive_copy_jobs (destination_store, collection_id)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_due ON archive_copy_jobs (state, next_attempt_at, requested_at)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_requested ON archive_copy_jobs (requested_at, collection_id)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_search_trgm ON archive_copy_jobs (search_text)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_source ON archive_copy_jobs (source_store, collection_id)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_state ON archive_copy_jobs (state, collection_id)
    """.strip(),
    """
CREATE TABLE archive_copy_retirements (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	challenge VARCHAR NOT NULL,
	plan_json TEXT NOT NULL,
	started_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, store),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE TABLE collection_archive_object_uploads (
	collection_id INTEGER NOT NULL,
	object_id VARCHAR NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	relative_path VARCHAR NOT NULL,
	object_path VARCHAR NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	source_bytes BIGINT NOT NULL,
	source_artifact_id VARCHAR(64),
	source_first_part BIGINT,
	source_part_count BIGINT,
	source_last_part BIGINT GENERATED ALWAYS AS (source_first_part + source_part_count) STORED,
	unit_plaintext_bytes BIGINT NOT NULL,
	plan_json TEXT NOT NULL,
	plan_sha256 VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	work_ready BOOLEAN DEFAULT false NOT NULL,
	checkpoint_json TEXT,
	sealed_receipt_json TEXT,
	metadata_receipt_json TEXT,
	cache_receipt_json TEXT,
	cache_abandonment_json TEXT,
	cache_publication_json TEXT,
	failure TEXT,
	uploaded_bytes BIGINT NOT NULL,
	uploaded_units INTEGER NOT NULL,
	next_unit INTEGER DEFAULT 0 NOT NULL,
	total_units INTEGER NOT NULL,
	updated_at VARCHAR NOT NULL,
	sealed_at VARCHAR,
	registration_id VARCHAR(64),
	PRIMARY KEY (collection_id, object_id),
	CONSTRAINT ck_archive_object_uploads_cache_abandonment CHECK (cache_abandonment_json IS NULL OR cache_receipt_json IS NULL),
	CONSTRAINT ck_upload_plans_registration CHECK (length(registration_id) = 64 AND lower(registration_id) = registration_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_archive_object_uploads_sequence CHECK (length(sequence) = 64 AND lower(sequence) = sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_archive_object_uploads_cache_publication CHECK (cache_publication_json IS NULL OR cache_receipt_json IS NOT NULL),
	CONSTRAINT ck_archive_object_uploads_plaintext CHECK (plaintext_bytes >= 0),
	CONSTRAINT ck_archive_object_uploads_source CHECK (source_bytes >= 0),
	CONSTRAINT ck_archive_object_uploads_source_parts CHECK (kind = 'pack' AND source_artifact_id IS NULL AND source_first_part IS NULL AND source_part_count IS NULL OR kind = 'segment' AND source_artifact_id IS NOT NULL AND source_first_part >= 0 AND source_part_count > 0),
	CONSTRAINT ck_archive_object_uploads_unit CHECK (unit_plaintext_bytes > 0),
	CONSTRAINT ck_archive_object_uploads_state CHECK (state IN ('planned','uploading','sealed')),
	CONSTRAINT ck_archive_object_uploads_uploaded_bytes CHECK (uploaded_bytes >= 0),
	CONSTRAINT ck_archive_object_uploads_uploaded_units CHECK (uploaded_units >= 0),
	CONSTRAINT ck_archive_object_uploads_total_units CHECK (total_units >= 0),
	CONSTRAINT ck_archive_object_uploads_next_unit CHECK (next_unit >= 0 AND next_unit <= uploaded_units),
	CONSTRAINT ck_archive_object_uploads_unit_progress CHECK (uploaded_units <= total_units),
	CONSTRAINT ck_collection_archive_object_uploads_source_artifact_id_hex CHECK (source_artifact_id IS NULL OR length(source_artifact_id) = 64 AND lower(source_artifact_id) = source_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_object_uploads_plan_sha256_hex CHECK (length(plan_sha256) = 64 AND lower(plan_sha256) = plan_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plan_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_object_uploads_registration_id_hex CHECK (registration_id IS NULL OR length(registration_id) = 64 AND lower(registration_id) = registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_upload_plans_registration ON collection_archive_object_uploads (collection_id, registration_id, sequence)
    """.strip(),
    """
CREATE UNIQUE INDEX ux_collection_archive_object_uploads_sequence ON collection_archive_object_uploads (collection_id, sequence)
    """.strip(),
    """
CREATE INDEX ix_collection_archive_object_uploads_ready_sequence ON collection_archive_object_uploads (collection_id, sequence) WHERE state != 'sealed' AND work_ready IS 1
    """.strip(),
    """
CREATE INDEX ix_collection_archive_object_uploads_raw_boundary ON collection_archive_object_uploads (collection_id, source_artifact_id, source_last_part)
    """.strip(),
    """
CREATE INDEX ix_collection_archive_object_uploads_pending_source ON collection_archive_object_uploads (collection_id, source_artifact_id) WHERE state != 'sealed' OR sealed_receipt_json IS NULL
    """.strip(),
    """
CREATE TABLE collection_archive_objects (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	object_id VARCHAR NOT NULL,
	object_order VARCHAR(65) NOT NULL,
	kind VARCHAR NOT NULL,
	object_path VARCHAR NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	stored_bytes BIGINT NOT NULL,
	sha256 VARCHAR(64),
	stored_sha256 VARCHAR(64),
	revision VARCHAR,
	age_state_json TEXT,
	archive_parts_json TEXT,
	plan_sha256 VARCHAR(64),
	index_sha256 VARCHAR(64),
	uploaded_at VARCHAR NOT NULL,
	verified_at VARCHAR,
	PRIMARY KEY (collection_id, store, object_id),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_collection_archive_objects_order CHECK (length(object_order) = 65 AND lower(object_order) = object_order AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(object_order, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_archive_objects_plaintext CHECK (plaintext_bytes >= 0),
	CONSTRAINT ck_collection_archive_objects_stored CHECK (stored_bytes >= 0),
	CONSTRAINT ck_collection_archive_objects_sha256_hex CHECK (sha256 IS NULL OR length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_objects_stored_sha256_hex CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_objects_plan_sha256_hex CHECK (plan_sha256 IS NULL OR length(plan_sha256) = 64 AND lower(plan_sha256) = plan_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plan_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_objects_index_sha256_hex CHECK (index_sha256 IS NULL OR length(index_sha256) = 64 AND lower(index_sha256) = index_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(index_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX idx_collection_archive_objects_order ON collection_archive_objects (collection_id, store, object_order)
    """.strip(),
    """
CREATE TABLE collection_artifact_provenance (
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	journal_id VARCHAR NOT NULL,
	through_entry_id VARCHAR NOT NULL,
	through_sequence BIGINT NOT NULL,
	through_json_sha256 VARCHAR(64) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	prefix_bytes BIGINT NOT NULL,
	delivery_association_id VARCHAR NOT NULL,
	history_sha256 VARCHAR(64) NOT NULL,
	history_bytes BIGINT NOT NULL,
	PRIMARY KEY (collection_id, artifact_id),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_artifact_provenance_anchor_extent CHECK (through_sequence >= 0 AND prefix_bytes > 0),
	CONSTRAINT ck_collection_artifact_provenance_hashes CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0 AND length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0 AND length(history_sha256) = 64 AND lower(history_sha256) = history_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(history_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_member_history_bytes CHECK (history_bytes > 0 AND history_bytes <= 65536),
	CONSTRAINT ck_collection_artifact_provenance_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_artifact_provenance_through_json_sha256_hex CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_artifact_provenance_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_artifact_provenance_history_sha256_hex CHECK (length(history_sha256) = 64 AND lower(history_sha256) = history_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(history_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_artifact_provenance_journal ON collection_artifact_provenance (collection_id, journal_id)
    """.strip(),
    """
CREATE TABLE collection_derivations (
	collection_id INTEGER NOT NULL,
	execution_id VARCHAR(64) NOT NULL,
	claim_id VARCHAR(64) NOT NULL,
	fence BIGINT NOT NULL,
	document_json TEXT NOT NULL,
	document_sha256 VARCHAR(64) NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE RESTRICT,
	CONSTRAINT ck_collection_derivations_fence CHECK (fence >= 1),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	UNIQUE (execution_id),
	CONSTRAINT ck_collection_derivations_execution_id_hex CHECK (length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_derivations_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_derivations_document_sha256_hex CHECK (length(document_sha256) = 64 AND lower(document_sha256) = document_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_derivations_claim ON collection_derivations (claim_id, collection_id)
    """.strip(),
    """
CREATE TABLE collection_description_publications (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	desired_revision BIGINT NOT NULL,
	desired_identity VARCHAR(64) NOT NULL,
	published_revision BIGINT NOT NULL,
	published_identity VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	attempt_count INTEGER DEFAULT 0 NOT NULL,
	next_attempt_at VARCHAR,
	last_attempt_at VARCHAR,
	failure TEXT,
	object_path VARCHAR,
	provider_revision VARCHAR,
	stored_bytes BIGINT,
	stored_sha256 VARCHAR(64),
	published_at VARCHAR,
	PRIMARY KEY (collection_id, store),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_description_publications_desired_revision CHECK (desired_revision >= 0 AND desired_revision <= 9007199254740991),
	CONSTRAINT ck_description_publications_published_revision CHECK (published_revision >= 0 AND published_revision <= 9007199254740991),
	CONSTRAINT ck_description_publications_desired_identity CHECK (length(desired_identity) = 64 AND lower(desired_identity) = desired_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_description_publications_published_identity CHECK (length(published_identity) = 64 AND lower(published_identity) = published_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_description_publications_attempt_count CHECK (attempt_count >= 0),
	CONSTRAINT ck_description_publications_state CHECK (state IN ('pending','publishing','published','retry_wait')),
	CONSTRAINT ck_description_publications_next_attempt CHECK (state = 'published' AND next_attempt_at IS NULL OR state != 'published' AND next_attempt_at IS NOT NULL),
	CONSTRAINT ck_description_publications_receipt CHECK (published_revision = 0 AND object_path IS NULL AND stored_bytes IS NULL AND stored_sha256 IS NULL OR published_revision > 0 AND object_path IS NOT NULL AND stored_bytes IS NOT NULL AND stored_sha256 IS NOT NULL),
	CONSTRAINT ck_collection_description_publications_desired_identity_hex CHECK (length(desired_identity) = 64 AND lower(desired_identity) = desired_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_5f9e0ec935743970 CHECK (length(published_identity) = 64 AND lower(published_identity) = published_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_description_publications_stored_sha256_hex CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_description_publications_due ON collection_description_publications (state, next_attempt_at, collection_id, store)
    """.strip(),
    """
CREATE TABLE collection_mutable_document_publication_attempts (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	document_kind VARCHAR NOT NULL,
	attempt_identity VARCHAR(64) NOT NULL,
	document_revision BIGINT NOT NULL,
	document_identity VARCHAR(64) NOT NULL,
	document_bytes BLOB NOT NULL,
	archive_storage_prefix VARCHAR NOT NULL,
	passphrase_id VARCHAR NOT NULL,
	prior_object_path VARCHAR,
	prior_provider_revision VARCHAR,
	prior_stored_bytes BIGINT,
	prior_stored_sha256 VARCHAR(64),
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, store, document_kind),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_mutable_document_publication_attempts_kind CHECK (document_kind IN ('description','tag_head')),
	CONSTRAINT ck_mutable_document_publication_attempts_identity CHECK (length(attempt_identity) = 64 AND lower(attempt_identity) = attempt_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(attempt_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_mutable_document_publication_attempts_revision CHECK (document_revision >= 1 AND document_revision <= 9007199254740991),
	CONSTRAINT ck_mutable_document_publication_attempts_document_identity CHECK (length(document_identity) = 64 AND lower(document_identity) = document_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_mutable_document_publication_attempts_bytes CHECK (octet_length(document_bytes) > 0 AND octet_length(document_bytes) <= 65807),
	CONSTRAINT ck_mutable_document_publication_attempts_prior_receipt CHECK (prior_object_path IS NULL AND prior_provider_revision IS NULL AND prior_stored_bytes IS NULL AND prior_stored_sha256 IS NULL OR prior_object_path IS NOT NULL AND prior_stored_bytes IS NOT NULL AND prior_stored_bytes > 0 AND prior_stored_sha256 IS NOT NULL),
	CONSTRAINT ck_mutable_document_publication_attempts_prior_sha256 CHECK (prior_stored_sha256 IS NULL OR length(prior_stored_sha256) = 64 AND lower(prior_stored_sha256) = prior_stored_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prior_stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	UNIQUE (attempt_identity),
	CONSTRAINT ck_sha256_0f9f415e5b2f4112 CHECK (length(attempt_identity) = 64 AND lower(attempt_identity) = attempt_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(attempt_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2b9f56df047af7b5 CHECK (length(document_identity) = 64 AND lower(document_identity) = document_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_a1e9d33ca9fd7958 CHECK (prior_stored_sha256 IS NULL OR length(prior_stored_sha256) = 64 AND lower(prior_stored_sha256) = prior_stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prior_stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_mutable_document_publication_attempts_created ON collection_mutable_document_publication_attempts (created_at, collection_id, store, document_kind)
    """.strip(),
    "\nCREATE TABLE collection_processing_capabilities (\n\tid VARCHAR(32) NOT NULL, \n\tclaim_id VARCHAR(64) NOT NULL, \n\tfence BIGINT NOT NULL, \n\taudience VARCHAR(300) NOT NULL, \n\ttoken_sha256 VARCHAR(64) NOT NULL, \n\tactions_json TEXT NOT NULL, \n\tartifact_scope_capability_id VARCHAR(32), \n\tartifact_count BIGINT NOT NULL, \n\tartifact_bytes BIGINT NOT NULL, \n\tartifact_hash_state TEXT, \n\tartifact_set_sha256 VARCHAR(64), \n\tartifacts_sealed_at VARCHAR, \n\tstate VARCHAR NOT NULL, \n\texpires_at VARCHAR NOT NULL, \n\tcreated_at VARCHAR NOT NULL, \n\trevoked_at VARCHAR, \n\tPRIMARY KEY (id), \n\tCONSTRAINT ck_collection_processing_capabilities_state CHECK (state IN ('receiving','active','revoked')), \n\tCONSTRAINT ck_collection_processing_capabilities_fence CHECK (fence >= 1), \n\tCONSTRAINT ck_collection_processing_capabilities_artifact_totals CHECK (artifact_count >= 0 AND artifact_bytes >= 0), \n\tFOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE, \n\tUNIQUE (token_sha256), \n\tFOREIGN KEY(artifact_scope_capability_id) REFERENCES collection_processing_capabilities (id) ON DELETE CASCADE, \n\tCONSTRAINT ck_collection_processing_capabilities_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''), \n\tCONSTRAINT ck_collection_processing_capabilities_token_sha256_hex CHECK (length(token_sha256) = 64 AND lower(token_sha256) = token_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(token_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''), \n\tCONSTRAINT ck_sha256_f421ad4e24e487cb CHECK (artifact_set_sha256 IS NULL OR length(artifact_set_sha256) = 64 AND lower(artifact_set_sha256) = artifact_set_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)\n\n".strip(),
    """
CREATE INDEX ix_collection_processing_capabilities_claim_state ON collection_processing_capabilities (claim_id, state, expires_at)
    """.strip(),
    """
CREATE TABLE collection_processing_claim_inputs (
	claim_id VARCHAR(64) NOT NULL,
	collection_id INTEGER NOT NULL,
	collection_order INTEGER NOT NULL,
	archive_root_sha256 VARCHAR(64) NOT NULL,
	artifact_set_identity VARCHAR(64) NOT NULL,
	PRIMARY KEY (claim_id, collection_id),
	CONSTRAINT uq_collection_processing_claim_inputs_order UNIQUE (claim_id, collection_order),
	CONSTRAINT ck_processing_claim_inputs_order CHECK (collection_order >= 0),
	CONSTRAINT ck_claim_inputs_archive_root CHECK (length(archive_root_sha256) = 64),
	CONSTRAINT ck_claim_inputs_artifact_set_identity CHECK (length(artifact_set_identity) = 64),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_processing_claim_inputs_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_0bcbb66e83231f7f CHECK (length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2b905a06e7189bb7 CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claim_inputs_collection ON collection_processing_claim_inputs (collection_id, claim_id)
    """.strip(),
    """
CREATE TABLE collection_processing_consideration_evidence (
	claim_id VARCHAR(64) NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	document_json TEXT NOT NULL,
	observer_contract_id VARCHAR NOT NULL,
	observer_contract_sha256 VARCHAR(64) NOT NULL,
	profile_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (claim_id, sha256),
	CONSTRAINT ck_processing_consideration_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_processing_consideration_contract_sha256 CHECK (length(observer_contract_sha256) = 64),
	CONSTRAINT ck_processing_consideration_profile_sha256 CHECK (length(profile_sha256) = 64),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_processing_consideration_evidence_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_consideration_evidence_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_eaf7b3cb4b95f7e0 CHECK (length(observer_contract_sha256) = 64 AND lower(observer_contract_sha256) = observer_contract_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(observer_contract_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_304ec13c78be9105 CHECK (length(profile_sha256) = 64 AND lower(profile_sha256) = profile_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(profile_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_processing_disposition_sets (
	claim_id VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	disposition_count BIGINT NOT NULL,
	output_edge_count BIGINT NOT NULL,
	output_artifact_count BIGINT NOT NULL,
	successor_required_count BIGINT NOT NULL,
	successor_bound_count BIGINT NOT NULL,
	validation_phase VARCHAR,
	validation_collection_id INTEGER,
	validation_input_artifact_id VARCHAR,
	validation_output_artifact_id VARCHAR,
	validation_output_collection_id INTEGER,
	validation_output_input_artifact_id VARCHAR,
	disposition_hash_state TEXT,
	output_hash_state TEXT,
	disposition_sha256 VARCHAR(64),
	output_sha256 VARCHAR(64),
	identity_sha256 VARCHAR(64),
	failure TEXT,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	sealed_at VARCHAR,
	PRIMARY KEY (claim_id),
	CONSTRAINT ck_processing_disposition_sets_state CHECK (state IN ('receiving','sealing','sealed','failed')),
	CONSTRAINT ck_processing_disposition_sets_phase CHECK (validation_phase IS NULL OR validation_phase IN ('dispositions','outputs')),
	CONSTRAINT ck_processing_disposition_sets_counts CHECK (disposition_count >= 0 AND output_edge_count >= 0 AND output_artifact_count >= 0 AND successor_required_count >= 0 AND successor_bound_count >= 0),
	CONSTRAINT ck_processing_disposition_sets_output_counts CHECK (output_artifact_count <= output_edge_count),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_processing_disposition_sets_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_66cafd8d5821f368 CHECK (disposition_sha256 IS NULL OR length(disposition_sha256) = 64 AND lower(disposition_sha256) = disposition_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(disposition_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_disposition_sets_output_sha256_hex CHECK (output_sha256 IS NULL OR length(output_sha256) = 64 AND lower(output_sha256) = output_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(output_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_11dda87dcbdbf203 CHECK (identity_sha256 IS NULL OR length(identity_sha256) = 64 AND lower(identity_sha256) = identity_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(identity_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_processing_disposition_sets_state ON collection_processing_disposition_sets (state, updated_at, claim_id)
    """.strip(),
    """
CREATE TABLE collection_processing_effect_settlements (
	claim_id VARCHAR(64) NOT NULL,
	fence BIGINT NOT NULL,
	execution_id VARCHAR(64) NOT NULL,
	document_json TEXT NOT NULL,
	document_sha256 VARCHAR(64) NOT NULL,
	receipt_sha256 VARCHAR(64) NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (claim_id),
	CONSTRAINT ck_effect_settlement_fence CHECK (fence >= 1),
	CONSTRAINT ck_effect_settlement_digest CHECK (length(document_sha256) = 64 AND length(receipt_sha256) = 64),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE RESTRICT,
	UNIQUE (execution_id),
	UNIQUE (document_sha256),
	UNIQUE (receipt_sha256),
	CONSTRAINT ck_collection_processing_effect_settlements_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_effect_settlements_execution_id_hex CHECK (length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_b8d7c869121aa1db CHECK (length(document_sha256) = 64 AND lower(document_sha256) = document_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_a5db6e9ad22a9196 CHECK (length(receipt_sha256) = 64 AND lower(receipt_sha256) = receipt_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(receipt_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_processing_no_output_settlements (
	claim_id VARCHAR(64) NOT NULL,
	fence BIGINT NOT NULL,
	execution_id VARCHAR(64) NOT NULL,
	document_json TEXT NOT NULL,
	document_sha256 VARCHAR(64) NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (claim_id),
	CONSTRAINT ck_no_output_settlement_fence CHECK (fence >= 1),
	CONSTRAINT ck_no_output_settlement_digest CHECK (length(document_sha256) = 64),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE RESTRICT,
	UNIQUE (execution_id),
	UNIQUE (document_sha256),
	CONSTRAINT ck_collection_processing_no_output_settlements_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_cae379d62e6b6234 CHECK (length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_a0b49cc18366ecca CHECK (length(document_sha256) = 64 AND lower(document_sha256) = document_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_processing_outcomes (
	claim_id VARCHAR(64) NOT NULL,
	outcome_id VARCHAR(160) NOT NULL,
	source_claim_id VARCHAR(64) NOT NULL,
	source_fence BIGINT NOT NULL,
	execution_id VARCHAR(64) NOT NULL,
	result_kind VARCHAR NOT NULL,
	effect_receipt_sha256 VARCHAR(64),
	effect_settlement_sha256 VARCHAR(64),
	no_output_settlement_sha256 VARCHAR(64),
	collection_id INTEGER,
	archive_root_sha256 VARCHAR(64),
	artifact_set_identity VARCHAR(64),
	derivation_sha256 VARCHAR(64),
	outcome_order BIGINT,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (claim_id, outcome_id),
	CONSTRAINT ck_processing_outcome_fence CHECK (source_fence >= 1),
	CONSTRAINT ck_processing_outcome_result CHECK (result_kind = 'collection' AND collection_id IS NOT NULL AND archive_root_sha256 IS NOT NULL AND artifact_set_identity IS NOT NULL AND derivation_sha256 IS NOT NULL AND effect_receipt_sha256 IS NULL AND effect_settlement_sha256 IS NULL AND no_output_settlement_sha256 IS NULL OR result_kind = 'external-effect' AND collection_id IS NULL AND archive_root_sha256 IS NULL AND artifact_set_identity IS NULL AND derivation_sha256 IS NULL AND effect_receipt_sha256 IS NOT NULL AND effect_settlement_sha256 IS NOT NULL AND no_output_settlement_sha256 IS NULL OR result_kind = 'no-output' AND collection_id IS NULL AND archive_root_sha256 IS NULL AND artifact_set_identity IS NULL AND derivation_sha256 IS NULL AND effect_receipt_sha256 IS NULL AND effect_settlement_sha256 IS NULL AND no_output_settlement_sha256 IS NOT NULL),
	CONSTRAINT uq_collection_processing_outcomes_source_claim UNIQUE (claim_id, source_claim_id),
	CONSTRAINT uq_collection_processing_outcomes_output UNIQUE (claim_id, collection_id),
	CONSTRAINT ck_collection_processing_outcomes_order CHECK (outcome_order IS NULL OR outcome_order >= 0),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE,
	FOREIGN KEY(source_claim_id) REFERENCES collection_processing_claims (id) ON DELETE RESTRICT,
	CONSTRAINT ck_collection_processing_outcomes_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_source_claim_id_hex CHECK (length(source_claim_id) = 64 AND lower(source_claim_id) = source_claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_execution_id_hex CHECK (length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_effect_receipt_sha256_hex CHECK (effect_receipt_sha256 IS NULL OR length(effect_receipt_sha256) = 64 AND lower(effect_receipt_sha256) = effect_receipt_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(effect_receipt_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_96479c182bf1b6f0 CHECK (effect_settlement_sha256 IS NULL OR length(effect_settlement_sha256) = 64 AND lower(effect_settlement_sha256) = effect_settlement_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(effect_settlement_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2568db5df24dffd6 CHECK (no_output_settlement_sha256 IS NULL OR length(no_output_settlement_sha256) = 64 AND lower(no_output_settlement_sha256) = no_output_settlement_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(no_output_settlement_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_archive_root_sha256_hex CHECK (archive_root_sha256 IS NULL OR length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_artifact_set_identity_hex CHECK (artifact_set_identity IS NULL OR length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_derivation_sha256_hex CHECK (derivation_sha256 IS NULL OR length(derivation_sha256) = 64 AND lower(derivation_sha256) = derivation_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(derivation_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_outcomes_collection ON collection_processing_outcomes (collection_id, claim_id)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_collection_processing_outcomes_order ON collection_processing_outcomes (claim_id, outcome_order)
    """.strip(),
    """
CREATE TABLE collection_provenance_entities (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	entity_type VARCHAR NOT NULL,
	entity_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	document_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, journal_id, entity_type, entity_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_entities_type ON collection_provenance_entities (collection_id, entity_type, entity_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_external_state_references (
	collection_id INTEGER NOT NULL,
	from_journal_id VARCHAR NOT NULL,
	to_journal_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	state_id VARCHAR NOT NULL,
	entry_json_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, from_journal_id, to_journal_id, entry_id, state_id),
	FOREIGN KEY(collection_id, from_journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, to_journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_sha256_f8b89f54b8ad6ccb CHECK (length(entry_json_sha256) = 64 AND lower(entry_json_sha256) = entry_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(entry_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_external_state_references_target ON collection_provenance_external_state_references (collection_id, to_journal_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_members (
	build_id VARCHAR(36) NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	journal_id VARCHAR(45) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	delivery_association_id VARCHAR(45) NOT NULL,
	PRIMARY KEY (build_id, artifact_id),
	FOREIGN KEY(build_id) REFERENCES collection_provenance_index_generations (build_id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_member_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_collection_provenance_index_members_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_members_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_members_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_member_digest ON collection_provenance_index_members (build_id, sha256)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_snapshots (
	build_id VARCHAR(36) NOT NULL,
	journal_id VARCHAR(45) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	prefix_bytes BIGINT NOT NULL,
	through_entry_id VARCHAR(45) NOT NULL,
	through_sequence BIGINT NOT NULL,
	through_json_sha256 VARCHAR(64) NOT NULL,
	assertion_count BIGINT NOT NULL,
	PRIMARY KEY (build_id, journal_id, prefix_sha256),
	FOREIGN KEY(build_id) REFERENCES collection_provenance_index_generations (build_id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_snapshot_bytes CHECK (prefix_bytes > 0),
	CONSTRAINT ck_provenance_index_snapshot_assertions CHECK (assertion_count >= 0),
	CONSTRAINT ck_collection_provenance_index_snapshots_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_773ccd413216bc02 CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_snapshots_journal ON collection_provenance_index_snapshots (journal_id, prefix_sha256)
    """.strip(),
    """
CREATE TABLE collection_provenance_journal_agents (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	agent_id VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, agent_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_journal_agents_agent ON collection_provenance_journal_agents (agent_id, collection_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_journal_segments (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	object_id VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, sequence),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_journal_segments_sequence CHECK (length(sequence) = 64 AND lower(sequence) = sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_provenance_journal_segments_offset CHECK (byte_offset >= 0),
	CONSTRAINT ck_provenance_journal_segments_bytes CHECK (bytes > 0),
	CONSTRAINT ck_provenance_journal_segments_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT uq_provenance_journal_segment_offset UNIQUE (collection_id, journal_id, byte_offset),
	CONSTRAINT ck_collection_provenance_journal_segments_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_agents (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	agent_id VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, agent_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_entities (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	entity_type VARCHAR NOT NULL,
	entity_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	document_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, journal_id, entity_type, entity_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_provenance_verification_entities_entry ON collection_provenance_verification_entities (collection_id, journal_id, entry_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_entries (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	json_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, journal_id, entry_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_sha256_10ab1519eb5bc179 CHECK (length(json_sha256) = 64 AND lower(json_sha256) = json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_external_states (
	collection_id INTEGER NOT NULL,
	from_journal_id VARCHAR NOT NULL,
	to_journal_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	state_id VARCHAR NOT NULL,
	entry_json_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, from_journal_id, to_journal_id, entry_id, state_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_sha256_5bae1ac3001e4f72 CHECK (length(entry_json_sha256) = 64 AND lower(entry_json_sha256) = entry_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(entry_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_verification_external_states_target ON collection_provenance_verification_external_states (collection_id, to_journal_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_reachability (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	expanded BOOLEAN DEFAULT false NOT NULL,
	after_to_journal_id VARCHAR,
	after_entry_id VARCHAR,
	after_state_id VARCHAR,
	PRIMARY KEY (collection_id, journal_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_provenance_verification_reachability_work ON collection_provenance_verification_reachability (collection_id, expanded, journal_id)
    """.strip(),
    """
CREATE TABLE collection_tag_mutation_node_references (
	collection_id INTEGER NOT NULL,
	operation_id VARCHAR NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, operation_id, node_digest),
	FOREIGN KEY(collection_id, operation_id) REFERENCES collection_tag_mutations (collection_id, operation_id) ON DELETE CASCADE,
	FOREIGN KEY(node_digest) REFERENCES collection_tag_nodes (digest),
	CONSTRAINT ck_collection_tag_mutation_node_references_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutation_node_references_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_mutation_node_references_digest ON collection_tag_mutation_node_references (node_digest, collection_id, operation_id)
    """.strip(),
    """
CREATE TABLE collection_tag_publications (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	desired_revision BIGINT NOT NULL,
	desired_tag_set_identity VARCHAR(64) NOT NULL,
	desired_head_identity VARCHAR(64) NOT NULL,
	published_revision BIGINT NOT NULL,
	published_tag_set_identity VARCHAR(64) NOT NULL,
	published_head_identity VARCHAR(64),
	state VARCHAR NOT NULL,
	next_attempt_at VARCHAR,
	failure TEXT,
	head_object_path VARCHAR,
	head_provider_revision VARCHAR,
	head_stored_bytes BIGINT,
	head_stored_sha256 VARCHAR(64),
	published_at VARCHAR,
	PRIMARY KEY (collection_id, store),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_publications_desired_revision CHECK (desired_revision >= 1 AND desired_revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_publications_published_revision CHECK (published_revision >= 0 AND published_revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_publications_state CHECK (state IN ('pending','publishing_nodes','publishing_head','published','retry_wait')),
	CONSTRAINT ck_collection_tag_publications_desired_set_identity CHECK (length(desired_tag_set_identity) = 64 AND lower(desired_tag_set_identity) = desired_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publications_desired_head_identity CHECK (length(desired_head_identity) = 64 AND lower(desired_head_identity) = desired_head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publications_published_set_identity CHECK (length(published_tag_set_identity) = 64 AND lower(published_tag_set_identity) = published_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publications_desired_tag_set_identity_hex CHECK (length(desired_tag_set_identity) = 64 AND lower(desired_tag_set_identity) = desired_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_publications_desired_head_identity_hex CHECK (length(desired_head_identity) = 64 AND lower(desired_head_identity) = desired_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_9da01d6c5fd7290f CHECK (length(published_tag_set_identity) = 64 AND lower(published_tag_set_identity) = published_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_publications_published_head_identity_hex CHECK (published_head_identity IS NULL OR length(published_head_identity) = 64 AND lower(published_head_identity) = published_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_publications_head_stored_sha256_hex CHECK (head_stored_sha256 IS NULL OR length(head_stored_sha256) = 64 AND lower(head_stored_sha256) = head_stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_publications_due ON collection_tag_publications (state, next_attempt_at, collection_id, store)
    """.strip(),
    """
CREATE TABLE collection_tag_published_nodes (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	object_path VARCHAR NOT NULL,
	provider_revision VARCHAR,
	stored_bytes BIGINT NOT NULL,
	stored_sha256 VARCHAR(64) NOT NULL,
	published_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, store, node_digest),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_published_nodes_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_published_nodes_bytes CHECK (stored_bytes > 0),
	CONSTRAINT ck_collection_tag_published_nodes_stored_sha256 CHECK (length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_published_nodes_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_published_nodes_stored_sha256_hex CHECK (length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_published_nodes_digest ON collection_tag_published_nodes (node_digest)
    """.strip(),
    """
CREATE TABLE collection_upload_artifacts (
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	artifact_order BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	raw_part_plaintext_bytes BIGINT,
	raw_part_count BIGINT,
	raw_part_ordered_sha256 VARCHAR(64),
	raw_parts_accepted BIGINT DEFAULT 0 NOT NULL,
	raw_part_commitment_sha256 VARCHAR(64),
	payload_sealed_at VARCHAR,
	custody_receipt_json TEXT,
	custody_schedule_stage INTEGER DEFAULT 0 NOT NULL,
	registration_id VARCHAR(64),
	PRIMARY KEY (collection_id, artifact_id),
	CONSTRAINT ck_upload_members_custody_schedule CHECK (custody_schedule_stage IN (0,1,2)),
	CONSTRAINT ck_upload_members_registration CHECK (length(registration_id) = 64 AND lower(registration_id) = registration_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_upload_artifacts_order CHECK (artifact_order >= 0),
	CONSTRAINT ck_collection_upload_artifacts_bytes CHECK (bytes >= 0 AND bytes < 9223372036854775808),
	CONSTRAINT ck_collection_upload_artifacts_raw_parts CHECK (raw_parts_accepted >= 0),
	CONSTRAINT ck_collection_upload_artifacts_id CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_artifacts_sha256 CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_artifacts_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_artifacts_raw_part_ordered_sha256_hex CHECK (raw_part_ordered_sha256 IS NULL OR length(raw_part_ordered_sha256) = 64 AND lower(raw_part_ordered_sha256) = raw_part_ordered_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(raw_part_ordered_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_ca35dbfa303620e0 CHECK (raw_part_commitment_sha256 IS NULL OR length(raw_part_commitment_sha256) = 64 AND lower(raw_part_commitment_sha256) = raw_part_commitment_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(raw_part_commitment_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_artifacts_registration_id_hex CHECK (registration_id IS NULL OR length(registration_id) = 64 AND lower(registration_id) = registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_upload_members_registration ON collection_upload_artifacts (collection_id, registration_id, artifact_order)
    """.strip(),
    """
CREATE INDEX idx_collection_upload_artifacts_collection_id ON collection_upload_artifacts (collection_id, artifact_id)
    """.strip(),
    """
CREATE UNIQUE INDEX ux_collection_upload_artifacts_order ON collection_upload_artifacts (collection_id, artifact_order)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_archive_volumes (
	collection_id INTEGER NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	document_json TEXT NOT NULL,
	payload_receipt_json TEXT NOT NULL,
	metadata_receipt_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, sequence),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_provenance_archive_volumes_sequence CHECK (length(sequence) = 64 AND lower(sequence) = sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_archive_volumes_kind CHECK (kind IN ('bindings','journal'))
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_journals (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	history_dependency BOOLEAN DEFAULT false NOT NULL,
	accepted_bytes BIGINT DEFAULT 0 NOT NULL,
	next_chunk_ordinal VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	content_hash_state TEXT NOT NULL,
	validation_byte_offset BIGINT DEFAULT 0 NOT NULL,
	validation_sequence BIGINT DEFAULT 0 NOT NULL,
	capture_attempt_id VARCHAR,
	capture_directory_id VARCHAR,
	capture_algorithm VARCHAR,
	capture_source_sha256 VARCHAR(64),
	capture_source_bytes BIGINT,
	capture_version VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	capture_phase VARCHAR DEFAULT 'pending' NOT NULL,
	capture_byte_offset BIGINT DEFAULT 0 NOT NULL,
	capture_frame_start BIGINT,
	capture_frame_count VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	capture_failure TEXT,
	validation_previous_entry_id VARCHAR,
	validation_previous_json_sha256 VARCHAR(64),
	primary_lineage_id VARCHAR,
	entity_counts_json TEXT DEFAULT '{}' NOT NULL,
	failure TEXT,
	terminal_entry_id VARCHAR,
	terminal_sequence BIGINT,
	terminal_json_sha256 VARCHAR(64),
	PRIMARY KEY (collection_id, journal_id),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_provenance_journals_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_upload_provenance_journals_capture_phase CHECK (capture_phase IN ('pending','extending','scanning','complete','deferred')),
	CONSTRAINT ck_upload_provenance_journals_capture_offset CHECK (capture_byte_offset >= 0 AND capture_byte_offset <= accepted_bytes),
	CONSTRAINT ck_upload_provenance_journals_capture_start CHECK (capture_frame_start IS NULL OR capture_frame_start >= 0 AND capture_frame_start < capture_byte_offset),
	CONSTRAINT ck_upload_provenance_journals_capture_source_bytes CHECK (capture_source_bytes IS NULL OR capture_source_bytes >= 0),
	CONSTRAINT ck_upload_provenance_journals_capture_version CHECK (length(capture_version) = 64 AND lower(capture_version) = capture_version AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(capture_version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_journals_capture_count CHECK (length(capture_frame_count) = 64 AND lower(capture_frame_count) = capture_frame_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(capture_frame_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_journals_accepted_bytes CHECK (accepted_bytes >= 0 AND accepted_bytes <= bytes),
	CONSTRAINT ck_upload_provenance_journals_next_chunk_ordinal CHECK (length(next_chunk_ordinal) = 64 AND lower(next_chunk_ordinal) = next_chunk_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(next_chunk_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_journals_validation_offset CHECK (validation_byte_offset >= 0 AND validation_byte_offset <= accepted_bytes),
	CONSTRAINT ck_upload_provenance_journals_validation_sequence CHECK (validation_sequence >= 0),
	CONSTRAINT ck_upload_provenance_journals_state CHECK (state IN ('accepting','generating','validating','sealed','failed')),
	CONSTRAINT ck_upload_provenance_journals_terminal_sequence CHECK (terminal_sequence IS NULL OR terminal_sequence >= 0),
	CONSTRAINT ck_upload_provenance_journals_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_upload_provenance_journals_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_35103bcbafcadf05 CHECK (capture_source_sha256 IS NULL OR length(capture_source_sha256) = 64 AND lower(capture_source_sha256) = capture_source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(capture_source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_164241c9bc3b84b3 CHECK (validation_previous_json_sha256 IS NULL OR length(validation_previous_json_sha256) = 64 AND lower(validation_previous_json_sha256) = validation_previous_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(validation_previous_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_079f7a2aeed5fb0d CHECK (terminal_json_sha256 IS NULL OR length(terminal_json_sha256) = 64 AND lower(terminal_json_sha256) = terminal_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_frames (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	directory_id VARCHAR NOT NULL,
	ordinal VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	json_bytes BIGINT NOT NULL,
	epoch_attempt_id VARCHAR,
	epoch_ordinal VARCHAR(64),
	epoch_entry_kind VARCHAR,
	epoch_json_sha256 VARCHAR(64),
	PRIMARY KEY (collection_id, journal_id, directory_id, ordinal),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_provenance_frames_ordinal CHECK (length(ordinal) = 64 AND lower(ordinal) = ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_frames_offset CHECK (byte_offset >= 0),
	CONSTRAINT ck_upload_provenance_frames_epoch CHECK (length(epoch_ordinal) = 64 AND lower(epoch_ordinal) = epoch_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_frames_epoch_binding CHECK (epoch_attempt_id IS NULL AND epoch_ordinal IS NULL AND epoch_entry_kind IS NULL AND epoch_json_sha256 IS NULL OR epoch_attempt_id IS NOT NULL AND epoch_ordinal IS NOT NULL AND epoch_json_sha256 IS NOT NULL AND epoch_entry_kind IS NOT NULL AND epoch_entry_kind IN ('journal_init','assertion','correction','checkpoint')),
	CONSTRAINT ck_upload_provenance_frames_json_bytes CHECK (json_bytes >= 0 AND json_bytes <= 8388608),
	CONSTRAINT ck_collection_upload_provenance_frames_epoch_json_sha256_hex CHECK (epoch_json_sha256 IS NULL OR length(epoch_json_sha256) = 64 AND lower(epoch_json_sha256) = epoch_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_upload_provenance_journals_validation ON collection_upload_provenance_journals (state, collection_id, journal_id)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_structure (
	collection_id INTEGER NOT NULL,
	object_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	relative_path VARCHAR NOT NULL,
	content BLOB NOT NULL,
	receipt_json TEXT,
	PRIMARY KEY (collection_id, object_id),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT uq_upload_provenance_structure_path UNIQUE (collection_id, relative_path),
	CONSTRAINT ck_upload_structure_kind CHECK (kind IN ('history','record-page','source-proof')),
	CONSTRAINT ck_upload_structure_bytes CHECK (length(content) > 0 AND length(content) <= 4194304)
)
    """.strip(),
    """
CREATE INDEX ix_upload_structure_publication ON collection_upload_provenance_structure (collection_id, object_id) WHERE receipt_json IS NULL
    """.strip(),
    """
CREATE TABLE collection_upload_tag_node_references (
	collection_id INTEGER NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, node_digest),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	FOREIGN KEY(node_digest) REFERENCES collection_tag_nodes (digest) ON DELETE RESTRICT,
	CONSTRAINT ck_collection_upload_tag_node_references_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_tag_node_references_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_upload_tag_node_references_digest ON collection_upload_tag_node_references (node_digest, collection_id)
    """.strip(),
    """
CREATE TABLE collection_upload_tag_publication_frontier (
	collection_id INTEGER NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	expanded BOOLEAN DEFAULT false NOT NULL,
	published BOOLEAN DEFAULT false NOT NULL,
	object_path VARCHAR,
	provider_revision VARCHAR,
	stored_bytes BIGINT,
	stored_sha256 VARCHAR(64),
	published_at VARCHAR,
	PRIMARY KEY (collection_id, node_digest),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_upload_tag_frontier_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_tag_frontier_receipt CHECK (published = false AND object_path IS NULL AND stored_bytes IS NULL AND stored_sha256 IS NULL AND published_at IS NULL OR published = true AND object_path IS NOT NULL AND stored_bytes > 0 AND stored_sha256 IS NOT NULL AND published_at IS NOT NULL),
	CONSTRAINT ck_sha256_a9a6767f54e4c1ef CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_6acac9b414fb5e15 CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_upload_tag_frontier_receipts ON collection_upload_tag_publication_frontier (collection_id, node_digest) WHERE published IS 1
    """.strip(),
    """
CREATE INDEX ix_upload_tag_frontier_expand_pending ON collection_upload_tag_publication_frontier (collection_id, node_digest) WHERE expanded IS 0
    """.strip(),
    """
CREATE INDEX ix_upload_tag_frontier_publish_pending ON collection_upload_tag_publication_frontier (collection_id, node_digest) WHERE published IS 0
    """.strip(),
    """
CREATE TABLE collection_upload_tags (
	collection_id INTEGER NOT NULL,
	tag_sha256 VARCHAR(64) NOT NULL,
	tag TEXT NOT NULL,
	added_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, tag_sha256),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_upload_tags_bytes CHECK (octet_length(tag) > 0 AND octet_length(tag) <= 65536),
	CONSTRAINT ck_collection_upload_tags_sha256 CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT uq_collection_upload_tags_value UNIQUE (collection_id, tag),
	CONSTRAINT ck_collection_upload_tags_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE retrieval_cache_accounting_reconciliations (
	cache_store VARCHAR NOT NULL,
	generation BIGINT NOT NULL,
	after_source_store VARCHAR,
	after_collection_id INTEGER,
	after_object_id VARCHAR,
	accumulated_bytes BIGINT DEFAULT 0 NOT NULL,
	started_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (cache_store),
	FOREIGN KEY(cache_store) REFERENCES retrieval_cache_store_accounting (cache_store) ON DELETE CASCADE,
	CONSTRAINT ck_cache_accounting_reconciliations_generation CHECK (generation >= 0),
	CONSTRAINT ck_cache_accounting_reconciliations_bytes CHECK (accumulated_bytes >= 0)
)
    """.strip(),
    """
CREATE TABLE retrieval_cache_population_claims (
	owner VARCHAR NOT NULL,
	source_store VARCHAR NOT NULL,
	collection_id INTEGER NOT NULL,
	object_id VARCHAR NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (owner, source_store, collection_id, object_id),
	FOREIGN KEY(source_store, collection_id, object_id) REFERENCES retrieval_cache_populations (source_store, collection_id, object_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_population_claims_object ON retrieval_cache_population_claims (source_store, collection_id, object_id, owner)
    """.strip(),
    """
CREATE TABLE retrieval_plan_artifacts (
	plan_id VARCHAR NOT NULL,
	artifact_order INTEGER NOT NULL,
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	requires_restore BOOLEAN NOT NULL,
	PRIMARY KEY (plan_id, artifact_order),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(plan_id) REFERENCES retrieval_plans (id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_artifacts (collection_id, artifact_id),
	UNIQUE (plan_id, collection_id, artifact_id),
	CONSTRAINT ck_retrieval_plan_artifacts_order CHECK (artifact_order >= 0),
	CONSTRAINT ck_retrieval_plan_artifacts_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_retrieval_plan_artifacts_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_plan_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_artifacts_collection ON retrieval_plan_artifacts (collection_id, plan_id)
    """.strip(),
    """
CREATE TABLE archive_copy_object_uploads (
	collection_id INTEGER NOT NULL,
	destination_store VARCHAR NOT NULL,
	object_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	object_path VARCHAR NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	sha256 VARCHAR(64),
	write_token VARCHAR,
	expected_stored_bytes BIGINT,
	uploaded_bytes BIGINT NOT NULL,
	uploaded_segments BIGINT NOT NULL,
	total_segments BIGINT NOT NULL,
	PRIMARY KEY (collection_id, destination_store, object_id),
	FOREIGN KEY(collection_id, destination_store) REFERENCES archive_copy_jobs (collection_id, destination_store) ON DELETE CASCADE,
	CONSTRAINT ck_archive_copy_uploads_plaintext CHECK (plaintext_bytes >= 0),
	CONSTRAINT ck_archive_copy_uploads_uploaded_bytes CHECK (uploaded_bytes >= 0),
	CONSTRAINT ck_archive_copy_uploads_uploaded_segments CHECK (uploaded_segments >= 0),
	CONSTRAINT ck_archive_copy_uploads_total_segments CHECK (total_segments >= 0),
	CONSTRAINT ck_archive_copy_uploads_segment_progress CHECK (uploaded_segments <= total_segments),
	CONSTRAINT ck_archive_copy_object_uploads_sha256_hex CHECK (sha256 IS NULL OR length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_archive_artifact_objects (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	sequence INTEGER NOT NULL,
	object_id VARCHAR NOT NULL,
	artifact_offset BIGINT NOT NULL,
	object_offset BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	member VARCHAR,
	PRIMARY KEY (collection_id, store, artifact_id, sequence),
	FOREIGN KEY(collection_id, store, object_id) REFERENCES collection_archive_objects (collection_id, store, object_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_archive_artifact_objects_sequence CHECK (sequence >= 0),
	CONSTRAINT ck_archive_artifact_objects_offset CHECK (artifact_offset >= 0),
	CONSTRAINT ck_archive_artifact_objects_object_offset CHECK (object_offset >= 0),
	CONSTRAINT ck_archive_artifact_objects_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_collection_archive_artifact_objects_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX idx_collection_archive_artifact_objects_object ON collection_archive_artifact_objects (collection_id, store, object_id)
    """.strip(),
    """
CREATE TABLE collection_processing_capability_artifacts (
	capability_id VARCHAR(32) NOT NULL,
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR NOT NULL,
	artifact_order BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (capability_id, collection_id, artifact_id),
	CONSTRAINT ck_capability_artifacts_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_capability_artifacts_order CHECK (artifact_order >= 0),
	CONSTRAINT ck_capability_artifacts_sha256 CHECK (length(sha256) = 64),
	FOREIGN KEY(capability_id) REFERENCES collection_processing_capabilities (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_processing_capability_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_capability_artifacts_collection ON collection_processing_capability_artifacts (collection_id, artifact_id, capability_id)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_collection_processing_capability_artifacts_order ON collection_processing_capability_artifacts (capability_id, artifact_order)
    """.strip(),
    """
CREATE TABLE collection_processing_claim_artifacts (
	claim_id VARCHAR(64) NOT NULL,
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR NOT NULL,
	artifact_order BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (claim_id, collection_id, artifact_id),
	FOREIGN KEY(claim_id, collection_id) REFERENCES collection_processing_claim_inputs (claim_id, collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_processing_claim_artifacts_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_processing_claim_artifacts_order CHECK (artifact_order >= 0),
	CONSTRAINT ck_processing_claim_artifacts_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_processing_claim_artifacts_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claim_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claim_artifacts_collection ON collection_processing_claim_artifacts (collection_id, artifact_id, claim_id)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_collection_processing_claim_artifacts_order ON collection_processing_claim_artifacts (claim_id, artifact_order)
    """.strip(),
    """
CREATE TABLE collection_processing_consideration_subjects (
	claim_id VARCHAR(64) NOT NULL,
	evidence_sha256 VARCHAR(64) NOT NULL,
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (claim_id, evidence_sha256, collection_id, artifact_id),
	FOREIGN KEY(claim_id, evidence_sha256) REFERENCES collection_processing_consideration_evidence (claim_id, sha256) ON DELETE CASCADE,
	CONSTRAINT ck_processing_consideration_subject_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_processing_consideration_subject_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_processing_consideration_subjects_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_d466a5fbcfa1bb32 CHECK (length(evidence_sha256) = 64 AND lower(evidence_sha256) = evidence_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(evidence_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_consideration_subjects_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_entries (
	build_id VARCHAR(36) NOT NULL,
	journal_id VARCHAR(45) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	sequence BIGINT NOT NULL,
	entry_id VARCHAR(45) NOT NULL,
	json_sha256 VARCHAR(64) NOT NULL,
	entry_kind VARCHAR NOT NULL,
	PRIMARY KEY (build_id, journal_id, prefix_sha256, sequence),
	FOREIGN KEY(build_id, journal_id, prefix_sha256) REFERENCES collection_provenance_index_snapshots (build_id, journal_id, prefix_sha256) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_entry_sequence CHECK (sequence >= 0),
	CONSTRAINT ck_collection_provenance_index_entries_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_entries_json_sha256_hex CHECK (length(json_sha256) = 64 AND lower(json_sha256) = json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_entries_identity ON collection_provenance_index_entries (build_id, entry_id)
    """.strip(),
    """
CREATE TABLE collection_tag_node_gc (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	expected_head_identity VARCHAR(64) NOT NULL,
	object_path VARCHAR NOT NULL,
	provider_revision VARCHAR,
	state VARCHAR NOT NULL,
	next_attempt_at VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (collection_id, store, node_digest),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store, node_digest) REFERENCES collection_tag_published_nodes (collection_id, store, node_digest) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_node_gc_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_gc_head CHECK (length(expected_head_identity) = 64 AND lower(expected_head_identity) = expected_head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(expected_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_gc_state CHECK (state IN ('pending','deleting','retry_wait')),
	CONSTRAINT ck_collection_tag_node_gc_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_node_gc_expected_head_identity_hex CHECK (length(expected_head_identity) = 64 AND lower(expected_head_identity) = expected_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(expected_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_node_gc_due ON collection_tag_node_gc (state, next_attempt_at, collection_id, store, node_digest)
    """.strip(),
    """
CREATE TABLE collection_tag_publication_frontier (
	collection_id INTEGER NOT NULL,
	store VARCHAR NOT NULL,
	head_identity VARCHAR(64) NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	expanded BOOLEAN DEFAULT false NOT NULL,
	published BOOLEAN DEFAULT false NOT NULL,
	PRIMARY KEY (collection_id, store, head_identity, node_digest),
	FOREIGN KEY(collection_id, store) REFERENCES collection_tag_publications (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_publication_frontier_head CHECK (length(head_identity) = 64 AND lower(head_identity) = head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publication_frontier_node CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publication_frontier_head_identity_hex CHECK (length(head_identity) = 64 AND lower(head_identity) = head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_publication_frontier_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_publication_frontier_head ON collection_tag_publication_frontier (head_identity, expanded, collection_id, store)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_publication_frontier_node ON collection_tag_publication_frontier (node_digest)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_publication_frontier_work ON collection_tag_publication_frontier (collection_id, store, head_identity, published, expanded, node_digest)
    """.strip(),
    """
CREATE TABLE collection_upload_artifact_materialization_decisions (
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	hint_json TEXT,
	allow_missing_materialization_hint BOOLEAN NOT NULL,
	PRIMARY KEY (collection_id, artifact_id),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_artifact_materialization_decision_choice CHECK (hint_json IS NULL AND allow_missing_materialization_hint OR hint_json IS NOT NULL AND NOT allow_missing_materialization_hint),
	CONSTRAINT ck_sha256_fb5e4ae93fbc40f2 CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_upload_artifact_provenance_bindings (
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	journal_id VARCHAR NOT NULL,
	through_entry_id VARCHAR NOT NULL,
	through_sequence BIGINT NOT NULL,
	through_json_sha256 VARCHAR(64) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	prefix_bytes BIGINT NOT NULL,
	delivery_association_id VARCHAR NOT NULL,
	completion_output_id VARCHAR,
	history_imports_ref_json TEXT,
	PRIMARY KEY (collection_id, artifact_id),
	CONSTRAINT uq_upload_completion_output UNIQUE (collection_id, completion_output_id),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_artifact_provenance_anchor_extent CHECK (through_sequence >= 0 AND prefix_bytes > 0),
	CONSTRAINT ck_upload_artifact_provenance_hashes CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0 AND length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_sha256_6692855b38445992 CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2886f44bcd161a5d CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_5fdbd728eab0df69 CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_upload_artifact_provenance_journal ON collection_upload_artifact_provenance_bindings (collection_id, journal_id)
    """.strip(),
    """
CREATE TABLE collection_upload_artifact_volumes (
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	object_id VARCHAR NOT NULL,
	registration_id VARCHAR(64),
	PRIMARY KEY (collection_id, artifact_id, object_id),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, object_id) REFERENCES collection_archive_object_uploads (collection_id, object_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_upload_artifact_volumes_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_artifact_volumes_registration_id_hex CHECK (registration_id IS NULL OR length(registration_id) = 64 AND lower(registration_id) = registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_upload_coverage_registration CHECK (length(registration_id) = 64 AND lower(registration_id) = registration_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0)
)
    """.strip(),
    """
CREATE INDEX ix_upload_coverage_registration ON collection_upload_artifact_volumes (collection_id, registration_id, artifact_id, object_id)
    """.strip(),
    """
CREATE INDEX ix_collection_upload_artifact_volumes_object ON collection_upload_artifact_volumes (collection_id, object_id, artifact_id)
    """.strip(),
    """
CREATE TABLE collection_upload_member_histories (
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	history_sha256 VARCHAR(64) NOT NULL,
	history_bytes BIGINT NOT NULL,
	binding_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, artifact_id),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_history_bytes CHECK (history_bytes > 0 AND history_bytes <= 65536),
	CONSTRAINT ck_upload_history_sha256 CHECK (length(history_sha256) = 64 AND lower(history_sha256) = history_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(history_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_member_histories_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_member_histories_history_sha256_hex CHECK (length(history_sha256) = 64 AND lower(history_sha256) = history_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(history_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_custody_objects (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	byte_offset BIGINT NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	plaintext_sha256 VARCHAR(64) NOT NULL,
	relative_path VARCHAR NOT NULL,
	receipt_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, journal_id, byte_offset, plaintext_sha256),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_custody_segment_extent CHECK (byte_offset >= 0 AND plaintext_bytes > 0 AND plaintext_bytes <= 8388608),
	CONSTRAINT ck_sha256_f6120500945d5d90 CHECK (length(plaintext_sha256) = 64 AND lower(plaintext_sha256) = plaintext_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plaintext_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_custody_objects_path ON collection_upload_provenance_custody_objects (collection_id, relative_path)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_journal_chunks (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	ordinal VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	content BLOB NOT NULL,
	PRIMARY KEY (collection_id, journal_id, ordinal),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_provenance_journal_chunks_ordinal CHECK (length(ordinal) = 64 AND lower(ordinal) = ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_journal_chunks_offset CHECK (byte_offset >= 0),
	CONSTRAINT ck_upload_provenance_journal_chunks_content CHECK (length(content) > 0)
)
    """.strip(),
    """
CREATE UNIQUE INDEX ux_upload_provenance_journal_chunk_offsets ON collection_upload_provenance_journal_chunks (collection_id, journal_id, byte_offset)
    """.strip(),
    """
CREATE TABLE collection_upload_raw_part_digests (
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	part_number BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, artifact_id, part_number),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_raw_part_digest_number CHECK (part_number >= 0),
	CONSTRAINT ck_upload_raw_part_digest_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_upload_raw_part_digests_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_raw_part_digests_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE retrieval_cache_objects (
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	collection_id INTEGER NOT NULL,
	object_id VARCHAR NOT NULL,
	cache_store VARCHAR NOT NULL,
	cache_incarnation_id VARCHAR(36) NOT NULL,
	object_path VARCHAR NOT NULL,
	revision VARCHAR,
	stored_bytes BIGINT NOT NULL,
	stored_sha256 VARCHAR(64),
	cached_at VARCHAR NOT NULL,
	verified_at VARCHAR NOT NULL,
	state VARCHAR NOT NULL,
	search_text VARCHAR NOT NULL GENERATED ALWAYS AS (lower(source_store || ' ' || cache_store || ' ' || object_id)),
	PRIMARY KEY (source_store, collection_id, object_id),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, source_store, object_id) REFERENCES collection_archive_objects (collection_id, store, object_id) ON DELETE RESTRICT,
	CONSTRAINT ck_retrieval_cache_objects_bytes CHECK (stored_bytes >= 0),
	CONSTRAINT ck_retrieval_cache_objects_sha256 CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64),
	CONSTRAINT ck_retrieval_cache_objects_state CHECK (state IN ('ready','delete_pending','deleting')),
	CONSTRAINT ck_retrieval_cache_objects_stored_sha256_hex CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_bytes ON retrieval_cache_objects (stored_bytes, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_cached ON retrieval_cache_objects (cached_at, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_cleanup ON retrieval_cache_objects (state, cached_at)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_collection ON retrieval_cache_objects (collection_id, source_store, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_object ON retrieval_cache_objects (object_id, collection_id, source_store)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_search_trgm ON retrieval_cache_objects (search_text)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_store_cleanup ON retrieval_cache_objects (cache_store, state, cached_at, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_verified ON retrieval_cache_objects (verified_at, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE TABLE retrieval_plan_objects (
	plan_id VARCHAR NOT NULL,
	object_order VARCHAR(64) NOT NULL,
	collection_id INTEGER NOT NULL,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	object_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	stored_bytes BIGINT NOT NULL,
	sha256 VARCHAR(64),
	read_mode VARCHAR NOT NULL,
	cache_store VARCHAR,
	cache_incarnation_id VARCHAR(36),
	cache_source_store VARCHAR,
	cache_source_incarnation_id VARCHAR(36),
	retrieval_bytes VARCHAR(64) NOT NULL,
	PRIMARY KEY (plan_id, object_order),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(cache_source_incarnation_id, cache_source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(plan_id) REFERENCES retrieval_plans (id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, source_store, object_id) REFERENCES collection_archive_objects (collection_id, store, object_id),
	UNIQUE (plan_id, collection_id, source_store, object_id),
	CONSTRAINT ck_retrieval_plan_objects_kind CHECK (kind IN ('pack','segment')),
	CONSTRAINT ck_retrieval_plan_objects_read_mode CHECK (read_mode IN ('immediate','restore_required','cache')),
	CONSTRAINT ck_retrieval_plan_objects_plaintext CHECK (plaintext_bytes >= 0),
	CONSTRAINT ck_retrieval_plan_objects_stored CHECK (stored_bytes > 0),
	CONSTRAINT ck_retrieval_plan_objects_cache_identity CHECK (read_mode = 'cache' AND cache_store IS NOT NULL AND cache_incarnation_id IS NOT NULL AND cache_source_store IS NOT NULL AND cache_source_incarnation_id IS NOT NULL OR read_mode <> 'cache' AND cache_store IS NULL AND cache_incarnation_id IS NULL AND cache_source_store IS NULL AND cache_source_incarnation_id IS NULL),
	CONSTRAINT ck_retrieval_plan_objects_sha256_hex CHECK (sha256 IS NULL OR length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_objects_cache_source ON retrieval_plan_objects (collection_id, cache_source_store, plan_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_objects_object ON retrieval_plan_objects (collection_id, object_id, plan_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_objects_copy ON retrieval_plan_objects (collection_id, source_store, plan_id)
    """.strip(),
    """
CREATE TABLE collection_processing_dispositions (
	claim_id VARCHAR(64) NOT NULL,
	collection_id INTEGER NOT NULL,
	artifact_id VARCHAR NOT NULL,
	disposition_order BIGINT,
	status VARCHAR NOT NULL,
	reason_code VARCHAR,
	reason_message TEXT,
	effect_receipt_sha256 VARCHAR(64),
	discard_approval_json TEXT,
	retain_required BOOLEAN NOT NULL,
	PRIMARY KEY (claim_id, collection_id, artifact_id),
	FOREIGN KEY(claim_id, collection_id, artifact_id) REFERENCES collection_processing_claim_artifacts (claim_id, collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_processing_dispositions_status CHECK (status IN ('transformed','preserved','effect-applied','not-carried-forward','omitted','rejected')),
	CONSTRAINT ck_processing_dispositions_effect_receipt_required CHECK (status <> 'effect-applied' OR effect_receipt_sha256 IS NOT NULL),
	CONSTRAINT ck_processing_dispositions_effect_receipt_forbidden CHECK (status = 'effect-applied' OR effect_receipt_sha256 IS NULL),
	CONSTRAINT ck_processing_dispositions_discard_approval_status CHECK (discard_approval_json IS NULL OR status = 'not-carried-forward'),
	CONSTRAINT ck_processing_dispositions_discard_approval_retention CHECK (discard_approval_json IS NULL OR NOT retain_required),
	CONSTRAINT ck_processing_dispositions_order_nonnegative CHECK (disposition_order IS NULL OR disposition_order >= 0),
	CONSTRAINT ck_collection_processing_dispositions_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_0361d4857d1ebd6b CHECK (effect_receipt_sha256 IS NULL OR length(effect_receipt_sha256) = 64 AND lower(effect_receipt_sha256) = effect_receipt_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(effect_receipt_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_processing_dispositions_order ON collection_processing_dispositions (claim_id, disposition_order)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_assertions (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	journal_id VARCHAR(45) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	sequence BIGINT NOT NULL,
	entry_id VARCHAR(45) NOT NULL,
	assertion_id VARCHAR(45) NOT NULL,
	referent_id VARCHAR(45) NOT NULL,
	kind VARCHAR(160) NOT NULL,
	assertion_state VARCHAR NOT NULL,
	assertion_sha256 VARCHAR(64) NOT NULL,
	canonical_json BLOB NOT NULL,
	PRIMARY KEY (build_id, row_key),
	FOREIGN KEY(build_id, journal_id, prefix_sha256, sequence) REFERENCES collection_provenance_index_entries (build_id, journal_id, prefix_sha256, sequence) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_assertion_state CHECK (assertion_state IN ('effective','retracted')),
	CONSTRAINT ck_collection_provenance_index_assertions_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_assertions_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_a8279d5d6a0dd0a0 CHECK (length(assertion_sha256) = 64 AND lower(assertion_sha256) = assertion_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(assertion_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_assertion_identity ON collection_provenance_index_assertions (build_id, assertion_id)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_assertion_kind ON collection_provenance_index_assertions (build_id, kind, assertion_state, row_key)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_assertion_referent ON collection_provenance_index_assertions (build_id, referent_id)
    """.strip(),
    """
CREATE TABLE retrieval_cache_leases (
	owner VARCHAR NOT NULL,
	source_store VARCHAR NOT NULL,
	collection_id INTEGER NOT NULL,
	object_id VARCHAR NOT NULL,
	expires_at VARCHAR NOT NULL,
	PRIMARY KEY (owner, source_store, collection_id, object_id),
	FOREIGN KEY(source_store, collection_id, object_id) REFERENCES retrieval_cache_objects (source_store, collection_id, object_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_leases_expiry ON retrieval_cache_leases (expires_at, owner)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_leases_object_expiry ON retrieval_cache_leases (source_store, collection_id, object_id, expires_at, owner)
    """.strip(),
    """
CREATE TABLE retrieval_job_object_progress (
	job_id VARCHAR NOT NULL,
	object_order VARCHAR(64) NOT NULL,
	plan_id VARCHAR NOT NULL,
	state VARCHAR NOT NULL,
	prepare_requested_at VARCHAR,
	next_poll_at VARCHAR NOT NULL,
	cache_store VARCHAR,
	cache_incarnation_id VARCHAR(36),
	PRIMARY KEY (job_id, object_order),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(job_id, plan_id) REFERENCES retrieval_jobs (id, plan_id) ON DELETE CASCADE,
	FOREIGN KEY(plan_id, object_order) REFERENCES retrieval_plan_objects (plan_id, object_order),
	CONSTRAINT ck_retrieval_job_object_progress_state CHECK (state IN ('preparing','requested','ready'))
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_job_object_progress_due ON retrieval_job_object_progress (state, next_poll_at, job_id)
    """.strip(),
    """
CREATE TABLE retrieval_plan_placements (
	plan_id VARCHAR NOT NULL,
	artifact_order INTEGER NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	object_order VARCHAR(64) NOT NULL,
	artifact_offset BIGINT NOT NULL,
	object_offset BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	member VARCHAR,
	PRIMARY KEY (plan_id, artifact_order, sequence),
	FOREIGN KEY(plan_id, artifact_order) REFERENCES retrieval_plan_artifacts (plan_id, artifact_order) ON DELETE CASCADE,
	FOREIGN KEY(plan_id, object_order) REFERENCES retrieval_plan_objects (plan_id, object_order),
	CONSTRAINT ck_retrieval_plan_placements_artifact_offset CHECK (artifact_offset >= 0),
	CONSTRAINT ck_retrieval_plan_placements_object_offset CHECK (object_offset >= 0),
	CONSTRAINT ck_retrieval_plan_placements_bytes CHECK (bytes >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_placements_object ON retrieval_plan_placements (plan_id, object_order)
    """.strip(),
    """
CREATE TABLE collection_processing_disposition_outputs (
	claim_id VARCHAR(64) NOT NULL,
	output_artifact_id VARCHAR NOT NULL,
	input_collection_id INTEGER NOT NULL,
	input_artifact_id VARCHAR NOT NULL,
	output_order BIGINT,
	PRIMARY KEY (claim_id, output_artifact_id, input_collection_id, input_artifact_id),
	FOREIGN KEY(claim_id, input_collection_id, input_artifact_id) REFERENCES collection_processing_dispositions (claim_id, collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_processing_disposition_outputs_order_nonnegative CHECK (output_order IS NULL OR output_order >= 0),
	CONSTRAINT ck_collection_processing_disposition_outputs_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_processing_disposition_outputs_order ON collection_processing_disposition_outputs (claim_id, output_order)
    """.strip(),
    """
CREATE INDEX ix_processing_disposition_outputs_source ON collection_processing_disposition_outputs (claim_id, input_collection_id, input_artifact_id, output_artifact_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_edges (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	ordinal INTEGER NOT NULL,
	role VARCHAR(80) NOT NULL,
	target_id VARCHAR(45) NOT NULL,
	target_type VARCHAR(80) NOT NULL,
	target_scope VARCHAR(16) NOT NULL,
	exact_foreign_reference_json BLOB,
	PRIMARY KEY (build_id, row_key, ordinal),
	FOREIGN KEY(build_id, row_key) REFERENCES collection_provenance_index_assertions (build_id, row_key) ON DELETE CASCADE,
	CONSTRAINT ck_collection_provenance_index_edges_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_edge_target ON collection_provenance_index_edges (build_id, target_id, role)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_memberships (
	build_id VARCHAR(36) NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	scope VARCHAR(24) NOT NULL,
	PRIMARY KEY (build_id, artifact_id, row_key, scope),
	FOREIGN KEY(build_id, artifact_id) REFERENCES collection_provenance_index_members (build_id, artifact_id) ON DELETE CASCADE,
	FOREIGN KEY(build_id, row_key) REFERENCES collection_provenance_index_assertions (build_id, row_key) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_membership_scope CHECK (scope IN ('member','input-history','collection','recorded-history')),
	CONSTRAINT ck_collection_provenance_index_memberships_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_memberships_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_membership_row ON collection_provenance_index_memberships (build_id, row_key, scope)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_profiles (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	pointer VARCHAR(4096) NOT NULL,
	contract_id VARCHAR(1024) NOT NULL,
	contract_sha256 VARCHAR(64) NOT NULL,
	schema_id VARCHAR(1024) NOT NULL,
	PRIMARY KEY (build_id, row_key, pointer),
	FOREIGN KEY(build_id, row_key) REFERENCES collection_provenance_index_assertions (build_id, row_key) ON DELETE CASCADE,
	CONSTRAINT ck_collection_provenance_index_profiles_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_profiles_contract_sha256_hex CHECK (length(contract_sha256) = 64 AND lower(contract_sha256) = contract_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(contract_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_profile_pin ON collection_provenance_index_profiles (build_id, contract_sha256, schema_id, row_key)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_values (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	ordinal INTEGER NOT NULL,
	pointer VARCHAR(4096) NOT NULL,
	representation VARCHAR(32) NOT NULL,
	scalar_type VARCHAR(16) NOT NULL,
	source_value_sha256 VARCHAR(64) NOT NULL,
	exact_json BLOB NOT NULL,
	text_value TEXT,
	folded_text TEXT,
	PRIMARY KEY (build_id, row_key, ordinal),
	FOREIGN KEY(build_id, row_key) REFERENCES collection_provenance_index_assertions (build_id, row_key) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_value_ordinal CHECK (ordinal >= 0),
	CONSTRAINT ck_provenance_index_value_representation CHECK (representation IN ('json-scalar','declared-text','byte-escape','exact-bytes')),
	CONSTRAINT ck_provenance_index_value_type CHECK (scalar_type IN ('string','integer','boolean','null')),
	CONSTRAINT ck_collection_provenance_index_values_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_779c8bf1303b33c1 CHECK (length(source_value_sha256) = 64 AND lower(source_value_sha256) = source_value_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_value_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_value_pointer ON collection_provenance_index_values (build_id, pointer, representation)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_value_type ON collection_provenance_index_values (build_id, scalar_type, source_value_sha256)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_text_chunks (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	value_ordinal INTEGER NOT NULL,
	chunk_ordinal INTEGER NOT NULL,
	codepoint_offset BIGINT NOT NULL,
	text_chunk TEXT NOT NULL,
	folded_chunk TEXT NOT NULL,
	PRIMARY KEY (build_id, row_key, value_ordinal, chunk_ordinal),
	FOREIGN KEY(build_id, row_key, value_ordinal) REFERENCES collection_provenance_index_values (build_id, row_key, ordinal) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_text_ordinal CHECK (chunk_ordinal >= 0),
	CONSTRAINT ck_provenance_index_text_offset CHECK (codepoint_offset >= 0),
	CONSTRAINT ck_collection_provenance_index_text_chunks_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_folded_trgm ON collection_provenance_index_text_chunks (folded_chunk)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_text_trgm ON collection_provenance_index_text_chunks (text_chunk)
    """.strip(),
    """
CREATE INDEX ix_collection_artifacts_bytes ON collection_artifacts (bytes, collection_id, artifact_id)
""",
    """
CREATE INDEX ix_collection_artifacts_id ON collection_artifacts (artifact_id, collection_id)
""",
    """
CREATE INDEX ix_collection_artifacts_id_trgm ON collection_artifacts (artifact_id)
""",
    """
CREATE INDEX ix_collection_artifacts_sha_trgm ON collection_artifacts (sha256)
""",
    "CREATE TABLE cache_population_begins (\n\tid VARCHAR(64) NOT NULL,\n\tcollection_id INTEGER NOT NULL,\n\tsource_store VARCHAR NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tpopulation_generation VARCHAR(64) NOT NULL,\n\tcache_store VARCHAR NOT NULL,\n\tcache_incarnation_id VARCHAR(36) NOT NULL,\n\tcompletion_call_id VARCHAR(64),\n\texecutor_id VARCHAR(64) NOT NULL,\n\tdispatch_sha256 VARCHAR(64) NOT NULL,\n\trequest_sha256 VARCHAR(64) NOT NULL,\n\trequest_json TEXT NOT NULL,\n\tstate VARCHAR NOT NULL,\n\tunresolved BOOLEAN NOT NULL,\n\tcontrol_bytes BIGINT NOT NULL,\n\tresult_capacity_bytes BIGINT NOT NULL,\n\tcleanup_capacity_bytes BIGINT NOT NULL,\n\tobservation_json TEXT,\n\tresult_json TEXT,\n\tPRIMARY KEY (id),\n\tCONSTRAINT uq_cache_population_begins_generation UNIQUE (population_generation),\n\tCONSTRAINT ck_cache_population_begins_state CHECK (state IN ('armed','uncertain','settled')),\n\tCONSTRAINT ck_cache_population_begins_capacity CHECK (control_bytes > 0 AND result_capacity_bytes > 0 AND cleanup_capacity_bytes > 0),\n\tCONSTRAINT ck_cache_population_begins_outcome CHECK (state = 'settled' AND unresolved IS false AND result_json IS NOT NULL OR state IN ('armed','uncertain') AND unresolved IS true AND result_json IS NULL),\n\tCONSTRAINT ck_cache_population_begins_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_population_generation_hex CHECK (length(population_generation) = 64 AND lower(population_generation) = population_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(population_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_completion_call_id_hex CHECK (completion_call_id IS NULL OR length(completion_call_id) = 64 AND lower(completion_call_id) = completion_call_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(completion_call_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_executor_id_hex CHECK (length(executor_id) = 64 AND lower(executor_id) = executor_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(executor_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_dispatch_sha256_hex CHECK (length(dispatch_sha256) = 64 AND lower(dispatch_sha256) = dispatch_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dispatch_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)".strip(),
    """
CREATE INDEX ix_cache_population_begins_capacity ON cache_population_begins (collection_id, id)
    """.strip(),
    """
CREATE INDEX ix_cache_population_begins_object ON cache_population_begins (source_store, collection_id, object_id)
    """.strip(),
    """
CREATE INDEX ix_cache_population_begins_pending ON cache_population_begins (collection_id, unresolved, id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_populations_reap ON retrieval_cache_populations (begin_call_id, updated_at, source_store, collection_id, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_populations_source_reap ON retrieval_cache_populations (begin_call_id, source_store, collection_id, object_id)
    """.strip(),
    """
CREATE INDEX ix_upload_members_custody_history ON collection_upload_artifacts (collection_id, artifact_id) WHERE custody_schedule_stage = 2
    """.strip(),
    """
CREATE INDEX ix_upload_members_custody_primary ON collection_upload_artifacts (collection_id, artifact_id) WHERE custody_schedule_stage >= 1
    """.strip(),
)

POSTGRESQL_DDL: tuple[str, ...] = (
    """
CREATE TABLE app_keys (
	id VARCHAR NOT NULL,
	app VARCHAR NOT NULL,
	token_sha256 VARCHAR(64) NOT NULL,
	access_generation VARCHAR(64) NOT NULL,
	monthly_download_quota_bytes BIGINT,
	created_at VARCHAR NOT NULL,
	expires_at VARCHAR,
	revoked_at VARCHAR,
	last_used_at VARCHAR,
	search_text VARCHAR GENERATED ALWAYS AS (lower(app || ' ' || id)) STORED NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT ck_app_keys_download_quota CHECK (monthly_download_quota_bytes IS NULL OR monthly_download_quota_bytes >= 0),
	CONSTRAINT ck_app_keys_token_sha256 CHECK (length(token_sha256) = 64),
	CONSTRAINT ck_app_keys_token_sha256_hex CHECK (length(token_sha256) = 64 AND lower(token_sha256) = token_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(token_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_app_keys_access_generation_hex CHECK (length(access_generation) = 64 AND lower(access_generation) = access_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(access_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_app_keys_active ON app_keys (revoked_at, expires_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app ON app_keys (app, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_active ON app_keys (app, revoked_at, expires_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_created ON app_keys (app, created_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_expires ON app_keys (app, expires_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_last_used ON app_keys (app, last_used_at, id)
    """.strip(),
    """
CREATE INDEX ix_app_keys_app_trgm ON app_keys USING gin (app gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_app_keys_id_trgm ON app_keys USING gin (id gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_app_keys_search_trgm ON app_keys USING gin (search_text gin_trgm_ops)
    """.strip(),
    """
CREATE UNIQUE INDEX ux_app_keys_token_sha256 ON app_keys (token_sha256)
    """.strip(),
    """
CREATE TABLE archive_download_usage (
	store VARCHAR NOT NULL,
	month_started_at VARCHAR NOT NULL,
	accounted_bytes BIGINT NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (store),
	CONSTRAINT ck_archive_download_usage_bytes CHECK (accounted_bytes >= 0)
)
    """.strip(),
    """
CREATE TABLE catalog_events (
	sequence BIGSERIAL NOT NULL,
	revision BIGINT,
	change VARCHAR NOT NULL,
	collection_id BIGINT NOT NULL,
	occurred_at VARCHAR NOT NULL,
	inventory_identity VARCHAR(64) NOT NULL,
	archive_root_sha256 VARCHAR(64) NOT NULL,
	artifact_set_identity VARCHAR(64) NOT NULL,
	provenance_identity VARCHAR(64) NOT NULL,
	description TEXT,
	description_revision BIGINT NOT NULL,
	description_identity VARCHAR(64) NOT NULL,
	tag_revision BIGINT NOT NULL,
	tag_set_identity VARCHAR(64) NOT NULL,
	before_tag_revision BIGINT,
	after_tag_revision BIGINT,
	committed_at VARCHAR,
	published BOOLEAN DEFAULT true NOT NULL,
	PRIMARY KEY (sequence),
	CONSTRAINT ck_catalog_events_revision CHECK (revision IS NULL OR revision > 0),
	CONSTRAINT ck_catalog_events_description_bytes CHECK (description IS NULL OR octet_length(description) <= 32768),
	CONSTRAINT ck_catalog_events_description_revision CHECK (description_revision >= 0 AND description_revision <= 9007199254740991),
	CONSTRAINT ck_catalog_events_tag_revision CHECK (tag_revision >= 1 AND tag_revision <= 9007199254740991),
	CONSTRAINT ck_catalog_events_before_tag_revision CHECK (before_tag_revision IS NULL OR before_tag_revision >= 1 AND before_tag_revision <= 9007199254740991),
	CONSTRAINT ck_catalog_events_after_tag_revision CHECK (after_tag_revision IS NULL OR after_tag_revision >= 1 AND after_tag_revision <= 9007199254740991),
	CONSTRAINT ck_catalog_events_tag_set_identity CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	UNIQUE (revision),
	CONSTRAINT ck_catalog_events_inventory_identity_hex CHECK (length(inventory_identity) = 64 AND lower(inventory_identity) = inventory_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(inventory_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_archive_root_sha256_hex CHECK (length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_artifact_set_identity_hex CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_provenance_identity_hex CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_description_identity_hex CHECK (length(description_identity) = 64 AND lower(description_identity) = description_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_catalog_events_tag_set_identity_hex CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_after_tag_revision ON catalog_events (collection_id, after_tag_revision)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_before_tag_revision ON catalog_events (collection_id, before_tag_revision)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_tag_revision ON catalog_events (collection_id, tag_revision)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_collection ON catalog_events (collection_id, sequence)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_committed ON catalog_events (committed_at, revision)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_published ON catalog_events (published, sequence)
    """.strip(),
    """
CREATE INDEX ix_catalog_events_revision ON catalog_events (revision)
    """.strip(),
    """
CREATE TABLE catalog_sync_state (
	singleton SERIAL NOT NULL,
	source_identity VARCHAR(64) NOT NULL,
	committed_revision BIGINT DEFAULT 0 NOT NULL,
	retained_revision BIGINT DEFAULT 0 NOT NULL,
	PRIMARY KEY (singleton),
	CONSTRAINT ck_catalog_sync_state_singleton CHECK (singleton = 1),
	CONSTRAINT ck_catalog_sync_state_committed_revision CHECK (committed_revision >= 0),
	CONSTRAINT ck_catalog_sync_state_retained_revision CHECK (retained_revision >= 0 AND retained_revision <= committed_revision),
	CONSTRAINT ck_catalog_sync_state_source_identity_hex CHECK (length(source_identity) = 64 AND lower(source_identity) = source_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
INSERT INTO catalog_sync_state (singleton, source_identity, committed_revision, retained_revision)
VALUES (1, md5(random()::text || clock_timestamp()::text) || md5(random()::text || clock_timestamp()::text), 0, 0)
    """.strip(),
    """
CREATE TABLE collection_deletions (
	collection_id BIGSERIAL NOT NULL,
	challenge VARCHAR NOT NULL,
	plan_json TEXT NOT NULL,
	started_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id)
)
    """.strip(),
    """
CREATE TABLE collection_tag_node_reclamations (
	node_digest VARCHAR(64) NOT NULL,
	claimed_at VARCHAR NOT NULL,
	PRIMARY KEY (node_digest),
	CONSTRAINT ck_collection_tag_node_reclamations_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_reclamations_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_tag_nodes (
	digest VARCHAR(64) NOT NULL,
	encoded BYTEA NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (digest),
	CONSTRAINT ck_collection_tag_nodes_digest CHECK (length(digest) = 64 AND lower(digest) = digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_nodes_bytes CHECK (length(encoded) > 0 AND length(encoded) <= 131072),
	CONSTRAINT ck_collection_tag_nodes_digest_hex CHECK (length(digest) = 64 AND lower(digest) = digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_tag_visibility (
	collection_id BIGINT NOT NULL,
	tag_sha256 VARCHAR(64) NOT NULL,
	start_revision BIGINT NOT NULL,
	end_revision BIGINT,
	PRIMARY KEY (collection_id, tag_sha256, start_revision),
	CONSTRAINT ck_collection_tag_visibility_sha256 CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_visibility_start CHECK (start_revision >= 1 AND start_revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_visibility_end CHECK (end_revision IS NULL OR end_revision > start_revision AND end_revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_visibility_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_visibility_lookup ON collection_tag_visibility (collection_id, tag_sha256, start_revision, end_revision)
    """.strip(),
    """
CREATE TABLE collection_tags (
	tag_sha256 VARCHAR(64) NOT NULL,
	tag TEXT NOT NULL,
	search_text TEXT NOT NULL,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	collection_count BIGINT DEFAULT 0 NOT NULL,
	PRIMARY KEY (tag_sha256),
	CONSTRAINT ck_collection_tags_collection_count CHECK (collection_count >= 0),
	CONSTRAINT ck_collection_tags_bytes CHECK (octet_length(tag) > 0 AND octet_length(tag) <= 65536),
	CONSTRAINT ck_collection_tags_sha256 CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	UNIQUE (tag),
	CONSTRAINT ck_collection_tags_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tags_count ON collection_tags (collection_count, tag_sha256)
    """.strip(),
    """
CREATE INDEX ix_collection_tags_created_at ON collection_tags (created_at, tag_sha256)
    """.strip(),
    """
CREATE INDEX ix_collection_tags_search_trgm ON collection_tags USING gin (search_text gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_collection_tags_updated_at ON collection_tags (updated_at, tag_sha256)
    """.strip(),
    """
CREATE TABLE collections (
	id BIGSERIAL NOT NULL,
	search_text VARCHAR GENERATED ALWAYS AS (CAST(id AS TEXT)) STORED NOT NULL,
	creation_idempotency_key VARCHAR NOT NULL,
	creation_identity_sha256 VARCHAR(64) NOT NULL,
	creation_custody_mode VARCHAR NOT NULL,
	creation_archive_store VARCHAR NOT NULL,
	creation_use_cache BOOLEAN NOT NULL,
	creation_copy_to_json TEXT NOT NULL,
	completion_receipt_json TEXT,
	archive_generation VARCHAR(64) NOT NULL,
	delivery_context_id VARCHAR NOT NULL,
	artifact_set_identity VARCHAR(64) NOT NULL,
	encryption_format VARCHAR NOT NULL,
	passphrase_id VARCHAR NOT NULL,
	provenance_identity VARCHAR(64) NOT NULL,
	inventory_identity VARCHAR(64) NOT NULL,
	archive_root_sha256 VARCHAR(64),
	catalog_revision BIGINT,
	ingest_source VARCHAR,
	description TEXT,
	description_search TEXT DEFAULT '' NOT NULL,
	description_revision BIGINT DEFAULT 0 NOT NULL,
	description_identity VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	description_mutation_state VARCHAR DEFAULT 'idle' NOT NULL,
	pending_description TEXT,
	pending_description_revision BIGINT,
	pending_description_identity VARCHAR(64),
	description_attempt_count INTEGER DEFAULT 0 NOT NULL,
	description_next_attempt_at VARCHAR,
	description_last_attempt_at VARCHAR,
	description_failure TEXT,
	tag_revision BIGINT DEFAULT 1 NOT NULL,
	tag_root_sha256 VARCHAR(64),
	tag_set_identity VARCHAR(64) DEFAULT 'd99a47346b904680a2b3182b3950c159b297a427edfd0c8a23124b7bfb296ed9' NOT NULL,
	tag_head_identity VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	tag_mutation_operation_id VARCHAR,
	created_by_principal_id VARCHAR NOT NULL,
	created_by_key_id VARCHAR,
	created_at VARCHAR NOT NULL,
	is_published BOOLEAN DEFAULT true NOT NULL,
	artifact_count BIGINT DEFAULT 0 NOT NULL,
	artifact_bytes BIGINT DEFAULT 0 NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_collections_application_idempotency_key UNIQUE (created_by_principal_id, creation_idempotency_key),
	CONSTRAINT ck_collections_artifact_count CHECK (artifact_count >= 0),
	CONSTRAINT ck_collections_artifact_bytes CHECK (artifact_bytes >= 0),
	CONSTRAINT ck_collections_provenance_identity CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_artifact_set_identity CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_inventory_identity CHECK (length(inventory_identity) = 64),
	CONSTRAINT ck_collections_archive_root_sha256 CHECK (archive_root_sha256 IS NULL OR length(archive_root_sha256) = 64),
	CONSTRAINT ck_collections_catalog_revision CHECK (catalog_revision IS NULL OR catalog_revision > 0),
	CONSTRAINT ck_collections_description_bytes CHECK (description IS NULL OR octet_length(description) <= 32768),
	CONSTRAINT ck_collections_description_search CHECK (description IS NULL AND description_search = '' OR description IS NOT NULL AND length(description_search) > 0),
	CONSTRAINT ck_collections_description_revision CHECK (description_revision >= 0 AND description_revision <= 9007199254740991),
	CONSTRAINT ck_collections_description_identity CHECK (length(description_identity) = 64 AND lower(description_identity) = description_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_initial_description CHECK (description_revision > 0 OR description IS NULL),
	CONSTRAINT ck_collections_description_mutation_state CHECK (description_mutation_state IN ('idle','pending','publishing','retry_wait')),
	CONSTRAINT ck_collections_description_pending CHECK (description_mutation_state = 'idle' AND pending_description_revision IS NULL AND pending_description_identity IS NULL AND description_next_attempt_at IS NULL OR description_mutation_state != 'idle' AND pending_description_revision IS NOT NULL AND pending_description_revision = description_revision + 1 AND pending_description_identity IS NOT NULL AND description_next_attempt_at IS NOT NULL),
	CONSTRAINT ck_collections_pending_description_revision CHECK (pending_description_revision IS NULL OR pending_description_revision <= 9007199254740991),
	CONSTRAINT ck_collections_pending_description_bytes CHECK (pending_description IS NULL OR octet_length(pending_description) <= 32768),
	CONSTRAINT ck_collections_pending_description_identity CHECK (pending_description_identity IS NULL OR length(pending_description_identity) = 64 AND lower(pending_description_identity) = pending_description_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(pending_description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_description_attempt_count CHECK (description_attempt_count >= 0),
	CONSTRAINT ck_collections_tag_revision CHECK (tag_revision >= 1 AND tag_revision <= 9007199254740991),
	CONSTRAINT ck_collections_tag_root_sha256 CHECK (tag_root_sha256 IS NULL OR length(tag_root_sha256) = 64 AND lower(tag_root_sha256) = tag_root_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_tag_set_identity CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_tag_head_identity CHECK (length(tag_head_identity) = 64 AND lower(tag_head_identity) = tag_head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collections_creation_identity_sha256_hex CHECK (length(creation_identity_sha256) = 64 AND lower(creation_identity_sha256) = creation_identity_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(creation_identity_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_archive_generation_hex CHECK (length(archive_generation) = 64 AND lower(archive_generation) = archive_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_artifact_set_identity_hex CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_provenance_identity_hex CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_inventory_identity_hex CHECK (length(inventory_identity) = 64 AND lower(inventory_identity) = inventory_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(inventory_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_archive_root_sha256_hex CHECK (archive_root_sha256 IS NULL OR length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_description_identity_hex CHECK (length(description_identity) = 64 AND lower(description_identity) = description_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_pending_description_identity_hex CHECK (pending_description_identity IS NULL OR length(pending_description_identity) = 64 AND lower(pending_description_identity) = pending_description_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(pending_description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_tag_root_sha256_hex CHECK (tag_root_sha256 IS NULL OR length(tag_root_sha256) = 64 AND lower(tag_root_sha256) = tag_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_tag_set_identity_hex CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collections_tag_head_identity_hex CHECK (length(tag_head_identity) = 64 AND lower(tag_head_identity) = tag_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collections_artifact_bytes_id ON collections (artifact_bytes, id)
    """.strip(),
    """
CREATE INDEX ix_collections_artifact_count_id ON collections (artifact_count, id)
    """.strip(),
    """
CREATE INDEX ix_collections_created_at_id ON collections (created_at, id)
    """.strip(),
    """
CREATE INDEX ix_collections_description_search_trgm ON collections USING gin (description_search gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_collections_encryption_format ON collections (encryption_format, id)
    """.strip(),
    """
CREATE INDEX ix_collections_passphrase_id ON collections (passphrase_id, id)
    """.strip(),
    """
CREATE INDEX ix_collections_search_trgm ON collections USING gin (search_text gin_trgm_ops)
    """.strip(),
    """
CREATE TABLE lifecycle_events (
	sequence SERIAL NOT NULL,
	event_id VARCHAR NOT NULL,
	owner_principal_id VARCHAR NOT NULL,
	subject VARCHAR,
	event_json TEXT NOT NULL,
	context_json TEXT,
	context_expires_at VARCHAR,
	PRIMARY KEY (sequence),
	UNIQUE (event_id)
)
    """.strip(),
    """
CREATE INDEX ix_lifecycle_events_context_expiry ON lifecycle_events (context_expires_at, sequence)
    """.strip(),
    """
CREATE INDEX ix_lifecycle_events_owner_sequence ON lifecycle_events (owner_principal_id, sequence)
    """.strip(),
    """
CREATE INDEX ix_lifecycle_events_owner_subject_context ON lifecycle_events (owner_principal_id, subject, context_expires_at)
    """.strip(),
    """
CREATE TABLE retrieval_plans (
	id VARCHAR NOT NULL,
	principal_id VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	idempotency_key VARCHAR NOT NULL,
	creation_identity_sha256 VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	request_json TEXT NOT NULL,
	lease_seconds BIGINT NOT NULL,
	restore_policy VARCHAR NOT NULL,
	source_store VARCHAR,
	created_at VARCHAR NOT NULL,
	ready_at VARCHAR,
	expires_at VARCHAR NOT NULL,
	failure TEXT,
	next_artifact_order INTEGER NOT NULL,
	next_placement_sequence VARCHAR(64) NOT NULL,
	object_count VARCHAR(64) NOT NULL,
	retrieval_bytes VARCHAR(64) NOT NULL,
	requires_restore BOOLEAN NOT NULL,
	artifact_commitment_sha256 VARCHAR(64) NOT NULL,
	segment_commitment_sha256 VARCHAR(64) NOT NULL,
	etag VARCHAR(64),
	PRIMARY KEY (id),
	CONSTRAINT uq_retrieval_plans_key_idempotency UNIQUE (principal_id, initiated_by_key_id, idempotency_key),
	CONSTRAINT ck_retrieval_plans_state CHECK (state IN ('planning','ready','consumed','expired','failed')),
	CONSTRAINT ck_retrieval_plans_lease CHECK (lease_seconds > 0),
	CONSTRAINT ck_retrieval_plans_restore_policy CHECK (restore_policy IN ('allow','never')),
	CONSTRAINT ck_retrieval_plans_artifact_order CHECK (next_artifact_order >= 0),
	CONSTRAINT ck_retrieval_plans_creation_identity_sha256_hex CHECK (length(creation_identity_sha256) = 64 AND lower(creation_identity_sha256) = creation_identity_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(creation_identity_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_plans_artifact_commitment_sha256_hex CHECK (length(artifact_commitment_sha256) = 64 AND lower(artifact_commitment_sha256) = artifact_commitment_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_commitment_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_plans_segment_commitment_sha256_hex CHECK (length(segment_commitment_sha256) = 64 AND lower(segment_commitment_sha256) = segment_commitment_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(segment_commitment_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_plans_etag_hex CHECK (etag IS NULL OR length(etag) = 64 AND lower(etag) = etag AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(etag, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plans_owner ON retrieval_plans (principal_id, initiated_by_key_id, id)
    """.strip(),
    """
CREATE TABLE storage_incarnations (
	id VARCHAR(36) NOT NULL,
	kind VARCHAR NOT NULL,
	name VARCHAR NOT NULL,
	state VARCHAR NOT NULL,
	binding_generation BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	last_bound_at VARCHAR,
	last_read_mode VARCHAR,
	PRIMARY KEY (kind, name),
	CONSTRAINT uq_storage_incarnations_id_name UNIQUE (id, name),
	CONSTRAINT ck_storage_incarnations_kind CHECK (kind IN ('archive','cache')),
	CONSTRAINT ck_storage_incarnations_state CHECK (state IN ('bound','disabled','retired')),
	CONSTRAINT ck_storage_incarnations_generation CHECK (binding_generation >= 1),
	CONSTRAINT ck_storage_incarnations_read_mode CHECK (last_read_mode IS NULL OR last_read_mode IN ('immediate','restore_required')),
	CONSTRAINT ck_storage_incarnations_uuid4 CHECK (length(id) = 36 AND substr(id, 9, 1) = '-' AND substr(id, 14, 1) = '-' AND substr(id, 19, 1) = '-' AND substr(id, 24, 1) = '-' AND substr(id, 15, 1) = '4' AND substr(id, 20, 1) >= '8' AND substr(id, 20, 1) <= 'b' AND length(replace(id, '-', '')) = 32 AND lower(replace(id, '-', '')) = replace(id, '-', '') AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '-', ''), '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0)
)
    """.strip(),
    """
CREATE INDEX ix_storage_incarnations_state ON storage_incarnations (kind, state, name)
    """.strip(),
    """
CREATE TABLE app_key_access_grants (
	key_id VARCHAR NOT NULL,
	permission VARCHAR NOT NULL,
	resource VARCHAR NOT NULL,
	created_at VARCHAR NOT NULL,
	search_text VARCHAR GENERATED ALWAYS AS (lower(permission || ' ' || resource)) STORED NOT NULL,
	PRIMARY KEY (key_id, permission, resource),
	FOREIGN KEY(key_id) REFERENCES app_keys (id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_app_key_access_grants_created ON app_key_access_grants (created_at, key_id, permission, resource)
    """.strip(),
    """
CREATE INDEX ix_app_key_access_grants_permission ON app_key_access_grants (permission, resource, key_id)
    """.strip(),
    """
CREATE INDEX ix_app_key_access_grants_resource ON app_key_access_grants (resource, permission, key_id)
    """.strip(),
    """
CREATE INDEX ix_app_key_access_grants_search_trgm ON app_key_access_grants USING gin (search_text gin_trgm_ops)
    """.strip(),
    """
CREATE TABLE archive_download_reservations (
	id VARCHAR NOT NULL,
	store VARCHAR NOT NULL,
	month_started_at VARCHAR NOT NULL,
	reserved_bytes BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	expires_at VARCHAR NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(store) REFERENCES archive_download_usage (store) ON DELETE CASCADE,
	CONSTRAINT ck_archive_download_reservations_bytes CHECK (reserved_bytes >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_archive_download_reservations_expiry ON archive_download_reservations (store, expires_at)
    """.strip(),
    """
CREATE TABLE collection_archive_copies (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	state VARCHAR NOT NULL,
	archive_storage_prefix VARCHAR,
	last_uploaded_at VARCHAR,
	last_verified_at VARCHAR,
	failure VARCHAR,
	PRIMARY KEY (collection_id, store),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_collection_archive_copies_state CHECK (state IN ('pending','uploading','uploaded','retrying','failed'))
)
    """.strip(),
    """
CREATE TABLE collection_artifacts (
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	custody_receipt_json TEXT,
	PRIMARY KEY (collection_id, artifact_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_artifacts_bytes CHECK (bytes >= 0 AND bytes < 9223372036854775808),
	CONSTRAINT ck_collection_artifacts_id CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_artifacts_sha256 CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_artifacts_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_artifacts_collection_bytes ON collection_artifacts (collection_id, bytes, artifact_id)
    """.strip(),
    """
CREATE INDEX ix_collection_artifacts_digest ON collection_artifacts (collection_id, sha256, artifact_id)
    """.strip(),
    """
CREATE TABLE collection_mutable_document_reclamations (
	receipt_identity VARCHAR(64) NOT NULL,
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	document_kind VARCHAR NOT NULL,
	object_path VARCHAR NOT NULL,
	provider_revision VARCHAR NOT NULL,
	stored_bytes BIGINT NOT NULL,
	stored_sha256 VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	next_attempt_at VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (receipt_identity),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_mutable_document_reclamations_identity CHECK (length(receipt_identity) = 64 AND lower(receipt_identity) = receipt_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(receipt_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_mutable_document_reclamations_kind CHECK (document_kind IN ('description','tag_head')),
	CONSTRAINT ck_mutable_document_reclamations_bytes CHECK (stored_bytes > 0),
	CONSTRAINT ck_mutable_document_reclamations_stored_sha256 CHECK (length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_mutable_document_reclamations_state CHECK (state IN ('pending','deleting','retry_wait')),
	CONSTRAINT ck_sha256_22e6e1bdfada4730 CHECK (length(receipt_identity) = 64 AND lower(receipt_identity) = receipt_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(receipt_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_c2ced24a99b9db78 CHECK (length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_mutable_document_reclamations_due ON collection_mutable_document_reclamations (state, next_attempt_at, receipt_identity)
    """.strip(),
    """
CREATE INDEX ix_collection_mutable_document_reclamations_owner ON collection_mutable_document_reclamations (collection_id, store, document_kind)
    """.strip(),
    """
CREATE TABLE collection_processing_claims (
	id VARCHAR(64) NOT NULL,
	work_id VARCHAR(64) NOT NULL,
	consumer_app VARCHAR NOT NULL,
	consumer_key_id VARCHAR,
	purpose VARCHAR NOT NULL,
	work_document_json TEXT NOT NULL,
	work_document_sha256 VARCHAR(64) NOT NULL,
	execution_id VARCHAR(64),
	controller_evidence_json TEXT,
	controller_evidence_sha256 VARCHAR(64),
	operation_id VARCHAR,
	operation_sha256 VARCHAR(64),
	result_kind VARCHAR,
	operation_contract_json TEXT,
	output_policy_json TEXT,
	source_collection_retirement_permitted BOOLEAN NOT NULL,
	settlement_outcome_binding_json TEXT,
	effect_settlement_sha256 VARCHAR(64),
	no_output_settlement_sha256 VARCHAR(64),
	input_count BIGINT NOT NULL,
	input_hash_state TEXT,
	input_set_sha256 VARCHAR(64),
	inputs_sealed_at VARCHAR,
	artifact_count BIGINT NOT NULL,
	artifact_bytes BIGINT NOT NULL,
	artifact_hash_state TEXT,
	artifact_set_sha256 VARCHAR(64),
	artifacts_sealed_at VARCHAR,
	outcome_count BIGINT NOT NULL,
	outcome_state VARCHAR NOT NULL,
	outcome_hash_state TEXT,
	outcome_validation_cursor VARCHAR,
	outcome_validation_count BIGINT NOT NULL,
	outcome_set_sha256 VARCHAR(64),
	outcome_expected_count BIGINT,
	outcome_expected_sha256 VARCHAR(64),
	outcome_failure TEXT,
	outcomes_sealed_at VARCHAR,
	source_collection_retirement_policy VARCHAR,
	source_collection_retirement_grace_seconds BIGINT NOT NULL,
	plan_sealed_at VARCHAR,
	state VARCHAR NOT NULL,
	fence BIGINT NOT NULL,
	expires_at VARCHAR NOT NULL,
	output_collection_id BIGINT,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	settled_at VARCHAR,
	abandoned_at VARCHAR,
	abandonment_reason TEXT,
	released_at VARCHAR,
	PRIMARY KEY (id),
	CONSTRAINT uq_collection_processing_claims_owner_work UNIQUE (consumer_app, purpose, work_id),
	CONSTRAINT ck_collection_processing_claims_state CHECK (state IN ('active','settled','retiring','abandoned','released')),
	CONSTRAINT ck_collection_processing_claims_outcome_state CHECK (outcome_state IN ('receiving','sealing','sealed','failed')),
	CONSTRAINT ck_collection_processing_claims_fence CHECK (fence >= 1),
	CONSTRAINT ck_processing_claim_result_kind CHECK (result_kind IS NULL OR result_kind IN ('collection','external-effect','no-output')),
	CONSTRAINT ck_processing_claim_expected_outcomes CHECK (outcome_expected_count IS NULL OR outcome_expected_count >= 1),
	CONSTRAINT ck_collection_processing_claims_grace CHECK (source_collection_retirement_grace_seconds >= 0),
	CONSTRAINT ck_collection_processing_claims_artifact_count CHECK (input_count >= 0 AND artifact_count >= 0 AND artifact_bytes >= 0 AND outcome_count >= 0 AND outcome_validation_count >= 0),
	CONSTRAINT ck_collection_processing_claims_id CHECK (length(id) = 64),
	CONSTRAINT ck_collection_processing_claims_work_id CHECK (length(work_id) = 64),
	CONSTRAINT ck_collection_processing_claims_document_sha256 CHECK (length(work_document_sha256) = 64),
	UNIQUE (execution_id),
	FOREIGN KEY(output_collection_id) REFERENCES collections (id) ON DELETE SET NULL,
	CONSTRAINT ck_collection_processing_claims_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_work_id_hex CHECK (length(work_id) = 64 AND lower(work_id) = work_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(work_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_work_document_sha256_hex CHECK (length(work_document_sha256) = 64 AND lower(work_document_sha256) = work_document_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(work_document_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_execution_id_hex CHECK (execution_id IS NULL OR length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_c09acb3cbfceaefd CHECK (controller_evidence_sha256 IS NULL OR length(controller_evidence_sha256) = 64 AND lower(controller_evidence_sha256) = controller_evidence_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(controller_evidence_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_operation_sha256_hex CHECK (operation_sha256 IS NULL OR length(operation_sha256) = 64 AND lower(operation_sha256) = operation_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(operation_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_effect_settlement_sha256_hex CHECK (effect_settlement_sha256 IS NULL OR length(effect_settlement_sha256) = 64 AND lower(effect_settlement_sha256) = effect_settlement_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(effect_settlement_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_3cc415e3f015ee6e CHECK (no_output_settlement_sha256 IS NULL OR length(no_output_settlement_sha256) = 64 AND lower(no_output_settlement_sha256) = no_output_settlement_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(no_output_settlement_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_input_set_sha256_hex CHECK (input_set_sha256 IS NULL OR length(input_set_sha256) = 64 AND lower(input_set_sha256) = input_set_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(input_set_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_artifact_set_sha256_hex CHECK (artifact_set_sha256 IS NULL OR length(artifact_set_sha256) = 64 AND lower(artifact_set_sha256) = artifact_set_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_outcome_set_sha256_hex CHECK (outcome_set_sha256 IS NULL OR length(outcome_set_sha256) = 64 AND lower(outcome_set_sha256) = outcome_set_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(outcome_set_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claims_outcome_expected_sha256_hex CHECK (outcome_expected_sha256 IS NULL OR length(outcome_expected_sha256) = 64 AND lower(outcome_expected_sha256) = outcome_expected_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(outcome_expected_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_expiry ON collection_processing_claims (state, expires_at)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_created ON collection_processing_claims (consumer_app, created_at, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_execution ON collection_processing_claims (consumer_app, execution_id, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_expires ON collection_processing_claims (consumer_app, expires_at, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_state ON collection_processing_claims (consumer_app, state, updated_at)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_state_id ON collection_processing_claims (consumer_app, state, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_updated ON collection_processing_claims (consumer_app, updated_at, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_owner_work_id ON collection_processing_claims (consumer_app, work_id, id)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claims_work ON collection_processing_claims (work_id, consumer_app)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_generations (
	build_id VARCHAR(36) NOT NULL,
	collection_id BIGINT NOT NULL,
	archive_generation VARCHAR(64) NOT NULL,
	archive_root_sha256 VARCHAR(64) NOT NULL,
	provenance_identity VARCHAR(64) NOT NULL,
	core_contract_sha256 VARCHAR(64) NOT NULL,
	extraction_contract_sha256 VARCHAR(64) NOT NULL,
	dataset_sha256 VARCHAR(64),
	generation_id VARCHAR(64),
	complete BOOLEAN NOT NULL,
	expected_epoch BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	completed_at VARCHAR,
	PRIMARY KEY (build_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_generation_epoch CHECK (expected_epoch >= 1),
	CONSTRAINT ck_provenance_index_generation_complete CHECK (complete = false OR dataset_sha256 IS NOT NULL AND generation_id IS NOT NULL),
	CONSTRAINT ck_sha256_a31549d68f2cf907 CHECK (length(archive_generation) = 64 AND lower(archive_generation) = archive_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_38d95a1c5333b85a CHECK (length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2186884c8f926f01 CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_28b6df56427a7530 CHECK (length(core_contract_sha256) = 64 AND lower(core_contract_sha256) = core_contract_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(core_contract_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_9057b9dbd8d2d5aa CHECK (length(extraction_contract_sha256) = 64 AND lower(extraction_contract_sha256) = extraction_contract_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(extraction_contract_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_05a8fa01de862d85 CHECK (dataset_sha256 IS NULL OR length(dataset_sha256) = 64 AND lower(dataset_sha256) = dataset_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dataset_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_generations_generation_id_hex CHECK (generation_id IS NULL OR length(generation_id) = 64 AND lower(generation_id) = generation_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(generation_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_generations_collection ON collection_provenance_index_generations (collection_id, complete)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_state (
	collection_id BIGINT NOT NULL,
	epoch BIGINT NOT NULL,
	active_build_id VARCHAR(36),
	pending_build_id VARCHAR(36),
	phase VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (collection_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_state_epoch CHECK (epoch >= 1),
	CONSTRAINT ck_provenance_index_state_phase CHECK (phase IN ('indexing','ready','failed'))
)
    """.strip(),
    """
CREATE TABLE collection_provenance_journals (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	entries BIGINT NOT NULL,
	terminal_entry_id VARCHAR NOT NULL,
	terminal_sequence BIGINT NOT NULL,
	terminal_json_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, journal_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_journals_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_provenance_journals_entries CHECK (entries >= 0),
	CONSTRAINT ck_provenance_journals_terminal_sequence CHECK (terminal_sequence >= 0),
	CONSTRAINT ck_provenance_journals_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_provenance_journals_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_journals_terminal_json_sha256_hex CHECK (length(terminal_json_sha256) = 64 AND lower(terminal_json_sha256) = terminal_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_journals_sha256 ON collection_provenance_journals (sha256, collection_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_verifications (
	collection_id BIGINT NOT NULL,
	state VARCHAR NOT NULL,
	requested_by_principal_id VARCHAR NOT NULL,
	requested_by_key_id VARCHAR,
	requested_at VARCHAR NOT NULL,
	started_at VARCHAR,
	finished_at VARCHAR,
	next_attempt_at VARCHAR NOT NULL,
	attempts INTEGER NOT NULL,
	cancel_requested BOOLEAN NOT NULL,
	result_json TEXT,
	failure TEXT,
	phase VARCHAR DEFAULT 'metadata' NOT NULL,
	checkpoint_json TEXT DEFAULT '{}' NOT NULL,
	PRIMARY KEY (collection_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_provenance_verifications_state CHECK (state IN ('queued','running','canceling','succeeded','failed','canceled')),
	CONSTRAINT ck_collection_provenance_verifications_attempts CHECK (attempts >= 0),
	CONSTRAINT ck_collection_provenance_verifications_phase CHECK (phase IN ('metadata','identity-tree','identity-bindings','identity-journals','journal-entries','references','reachability','cleanup','complete'))
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_verifications_due ON collection_provenance_verifications (state, next_attempt_at)
    """.strip(),
    """
CREATE TABLE collection_tag_memberships (
	collection_id BIGINT NOT NULL,
	tag_sha256 VARCHAR(64) NOT NULL,
	added_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, tag_sha256),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	FOREIGN KEY(tag_sha256) REFERENCES collection_tags (tag_sha256) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_memberships_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_memberships_tag ON collection_tag_memberships (tag_sha256, collection_id)
    """.strip(),
    """
CREATE TABLE collection_tag_mutations (
	collection_id BIGINT NOT NULL,
	operation_id VARCHAR NOT NULL,
	action VARCHAR NOT NULL,
	tag TEXT NOT NULL,
	tag_sha256 VARCHAR(64) NOT NULL,
	expected_revision BIGINT NOT NULL,
	expected_tag_set_identity VARCHAR(64) NOT NULL,
	result_revision BIGINT NOT NULL,
	result_root_sha256 VARCHAR(64),
	result_tag_set_identity VARCHAR(64) NOT NULL,
	result_head_identity VARCHAR(64) NOT NULL,
	changed BOOLEAN NOT NULL,
	state VARCHAR NOT NULL,
	initiated_by_app VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (collection_id, operation_id),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_mutations_action CHECK (action IN ('add','remove')),
	CONSTRAINT ck_collection_tag_mutations_state CHECK (state IN ('pending','retry_wait','succeeded')),
	CONSTRAINT ck_collection_tag_mutations_tag_bytes CHECK (octet_length(tag) > 0 AND octet_length(tag) <= 65536),
	CONSTRAINT ck_collection_tag_mutations_expected_revision CHECK (expected_revision >= 1 AND expected_revision < 9007199254740991),
	CONSTRAINT ck_collection_tag_mutations_result_revision CHECK (changed AND result_revision = expected_revision + 1 OR NOT changed AND result_revision = expected_revision),
	CONSTRAINT ck_collection_tag_mutations_tag_sha256 CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutations_expected_identity CHECK (length(expected_tag_set_identity) = 64 AND lower(expected_tag_set_identity) = expected_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(expected_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutations_result_identity CHECK (length(result_tag_set_identity) = 64 AND lower(result_tag_set_identity) = result_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutations_head_identity CHECK (length(result_head_identity) = 64 AND lower(result_head_identity) = result_head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutations_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_mutations_expected_tag_set_identity_hex CHECK (length(expected_tag_set_identity) = 64 AND lower(expected_tag_set_identity) = expected_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(expected_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_mutations_result_root_sha256_hex CHECK (result_root_sha256 IS NULL OR length(result_root_sha256) = 64 AND lower(result_root_sha256) = result_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_mutations_result_tag_set_identity_hex CHECK (length(result_tag_set_identity) = 64 AND lower(result_tag_set_identity) = result_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_mutations_result_head_identity_hex CHECK (length(result_head_identity) = 64 AND lower(result_head_identity) = result_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(result_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_mutations_work ON collection_tag_mutations (state, updated_at, collection_id)
    """.strip(),
    """
CREATE TABLE collection_tag_node_edges (
	parent_digest VARCHAR(64) NOT NULL,
	child_digest VARCHAR(64) NOT NULL,
	PRIMARY KEY (parent_digest, child_digest),
	FOREIGN KEY(parent_digest) REFERENCES collection_tag_nodes (digest),
	FOREIGN KEY(child_digest) REFERENCES collection_tag_nodes (digest),
	CONSTRAINT ck_collection_tag_node_edges_parent_digest CHECK (length(parent_digest) = 64 AND lower(parent_digest) = parent_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(parent_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_edges_child_digest CHECK (length(child_digest) = 64 AND lower(child_digest) = child_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(child_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_edges_parent_digest_hex CHECK (length(parent_digest) = 64 AND lower(parent_digest) = parent_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(parent_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_node_edges_child_digest_hex CHECK (length(child_digest) = 64 AND lower(child_digest) = child_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(child_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_node_edges_child ON collection_tag_node_edges (child_digest, parent_digest)
    """.strip(),
    """
CREATE TABLE collection_tag_revisions (
	collection_id BIGINT NOT NULL,
	revision BIGINT NOT NULL,
	root_sha256 VARCHAR(64),
	tag_set_identity VARCHAR(64) NOT NULL,
	head_identity VARCHAR(64) NOT NULL,
	created_at VARCHAR NOT NULL,
	cleanup_started_at VARCHAR,
	PRIMARY KEY (collection_id, revision),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_revisions_revision CHECK (revision >= 1 AND revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_revisions_root CHECK (root_sha256 IS NULL OR length(root_sha256) = 64 AND lower(root_sha256) = root_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_revisions_set_identity CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_revisions_head_identity CHECK (length(head_identity) = 64 AND lower(head_identity) = head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_revisions_root_sha256_hex CHECK (root_sha256 IS NULL OR length(root_sha256) = 64 AND lower(root_sha256) = root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_revisions_tag_set_identity_hex CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_revisions_head_identity_hex CHECK (length(head_identity) = 64 AND lower(head_identity) = head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_revisions_cleanup ON collection_tag_revisions (cleanup_started_at, collection_id, revision)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_revisions_root ON collection_tag_revisions (root_sha256)
    """.strip(),
    """
CREATE TABLE collection_upload_copy_intents (
	collection_id BIGINT NOT NULL,
	destination_store VARCHAR NOT NULL,
	destination_incarnation_id VARCHAR(36) NOT NULL,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	initiated_by_app VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR NOT NULL,
	event_context_json TEXT,
	use_cache BOOLEAN NOT NULL,
	state VARCHAR NOT NULL,
	accepted_at VARCHAR NOT NULL,
	next_attempt_at VARCHAR,
	attempts INTEGER NOT NULL,
	handed_off_at VARCHAR,
	job_created BOOLEAN,
	failure_code VARCHAR,
	PRIMARY KEY (collection_id, destination_store),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(destination_incarnation_id, destination_store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_collection_upload_copy_intents_state CHECK (state IN ('accepted','pending','handed_off','failed','canceled')),
	CONSTRAINT ck_collection_upload_copy_intents_attempts CHECK (attempts >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_collection_upload_copy_intents_due ON collection_upload_copy_intents (state, next_attempt_at)
    """.strip(),
    """
CREATE TABLE collection_uploads (
	collection_id BIGINT GENERATED BY DEFAULT AS IDENTITY,
	idempotency_key VARCHAR NOT NULL,
	creation_identity_sha256 VARCHAR(64) NOT NULL,
	initial_tag_set_identity VARCHAR(64) NOT NULL,
	archive_generation VARCHAR(64) NOT NULL,
	ingest_source VARCHAR,
	description TEXT,
	description_revision BIGINT,
	description_identity VARCHAR(64),
	description_publication_receipt_json TEXT,
	tag_revision BIGINT,
	tag_staging_root_sha256 VARCHAR(64),
	tag_staging_set_identity VARCHAR(64) DEFAULT 'd99a47346b904680a2b3182b3950c159b297a427edfd0c8a23124b7bfb296ed9' NOT NULL,
	tag_root_sha256 VARCHAR(64),
	tag_set_identity VARCHAR(64),
	tag_head_identity VARCHAR(64),
	tag_publication_receipt_json TEXT,
	provenance_identity VARCHAR(64),
	completion_requirement_json TEXT,
	completion_journal_id VARCHAR(45),
	completion_recorded_at VARCHAR,
	completion_records_sha256 VARCHAR(64),
	completion_receipt_json TEXT,
	encryption_format VARCHAR NOT NULL,
	passphrase_id VARCHAR NOT NULL,
	initiated_by_principal_id VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	event_context_json TEXT,
	state VARCHAR NOT NULL,
	custody_mode VARCHAR NOT NULL,
	lease_expires_at VARCHAR,
	orphaned_at VARCHAR,
	archive_store VARCHAR NOT NULL,
	archive_incarnation_id VARCHAR(36) NOT NULL,
	use_cache BOOLEAN NOT NULL,
	copy_to_json TEXT NOT NULL,
	opened_at VARCHAR NOT NULL,
	last_activity_at VARCHAR NOT NULL,
	closed_at VARCHAR,
	archive_phase VARCHAR NOT NULL,
	archive_phase_updated_at VARCHAR NOT NULL,
	archive_attempt_count INTEGER NOT NULL,
	archive_next_attempt_at VARCHAR,
	archive_last_attempt_at VARCHAR,
	archive_claim_id VARCHAR(64),
	archive_failure VARCHAR,
	archive_storage_prefix VARCHAR NOT NULL,
	delivery_context_id VARCHAR NOT NULL,
	planner_checkpoint_json TEXT NOT NULL,
	planner_next_sequence VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	registration_revision BIGINT DEFAULT 0 NOT NULL,
	active_registration_id VARCHAR(64),
	archive_tree_next_artifact_order BIGINT DEFAULT 0 NOT NULL,
	archive_tree_after_artifact_id VARCHAR(64),
	archive_tree_hash_state TEXT,
	archive_tree_sha256 VARCHAR(64),
	archive_volume_next_sequence VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	archive_volume_hash_state TEXT,
	archive_ordered_volume_sha256 VARCHAR(64),
	archive_terminal_receipt_json TEXT,
	provenance_validation_next_artifact_order BIGINT DEFAULT 0 NOT NULL,
	provenance_validation_after_artifact_id VARCHAR(64),
	provenance_closure_validated BOOLEAN DEFAULT false NOT NULL,
	provenance_history_after_artifact_id VARCHAR(64),
	provenance_histories_sealed BOOLEAN DEFAULT false NOT NULL,
	provenance_archive_next_artifact_order BIGINT DEFAULT 0 NOT NULL,
	provenance_archive_after_artifact_id VARCHAR(64),
	provenance_archive_last_journal_id VARCHAR,
	provenance_archive_current_journal_id VARCHAR,
	provenance_archive_current_journal_offset BIGINT DEFAULT 0 NOT NULL,
	provenance_archive_next_sequence VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	provenance_archive_hash_state TEXT,
	provenance_archive_binding_tree_state TEXT,
	provenance_archive_journal_count VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	provenance_archive_ordered_sha256 VARCHAR(64),
	provenance_archive_terminal_receipt_json TEXT,
	provenance_archive_root_receipt_json TEXT,
	archive_root_receipt_json TEXT,
	final_authority_json TEXT,
	catalog_phase VARCHAR DEFAULT 'artifact-set-identity' NOT NULL,
	catalog_cursor_json TEXT DEFAULT '{}' NOT NULL,
	catalog_hash_state TEXT,
	catalog_artifact_set_identity VARCHAR(64),
	catalog_inventory_identity VARCHAR(64),
	artifact_count BIGINT DEFAULT 0 NOT NULL,
	artifact_bytes BIGINT DEFAULT 0 NOT NULL,
	payload_sealed_artifact_count BIGINT DEFAULT 0 NOT NULL,
	payload_sealed_artifact_bytes BIGINT DEFAULT 0 NOT NULL,
	safe_release_artifact_count BIGINT DEFAULT 0 NOT NULL,
	safe_release_artifact_bytes BIGINT DEFAULT 0 NOT NULL,
	uploaded_payload_bytes BIGINT DEFAULT 0 NOT NULL,
	search_text VARCHAR NOT NULL,
	PRIMARY KEY (collection_id),
	FOREIGN KEY(archive_incarnation_id, archive_store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_collection_uploads_artifact_count CHECK (artifact_count >= 0),
	CONSTRAINT ck_collection_uploads_tree_progress CHECK (archive_tree_next_artifact_order >= 0),
	CONSTRAINT ck_collection_uploads_volume_progress CHECK (length(archive_volume_next_sequence) = 64 AND lower(archive_volume_next_sequence) = archive_volume_next_sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_volume_next_sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_provenance_progress CHECK (provenance_validation_next_artifact_order >= 0 AND provenance_archive_next_artifact_order >= 0 AND provenance_archive_current_journal_offset >= 0 AND length(provenance_archive_next_sequence) = 64 AND lower(provenance_archive_next_sequence) = provenance_archive_next_sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_archive_next_sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0 AND length(provenance_archive_journal_count) = 64 AND lower(provenance_archive_journal_count) = provenance_archive_journal_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_archive_journal_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_catalog_phase CHECK (catalog_phase IN ('artifact-set-identity','inventory-identity','collection','tags','artifacts','journals','bindings','provenance-segments','archive-objects','artifact-objects','index','terminal','complete')),
	CONSTRAINT ck_collection_uploads_artifact_bytes CHECK (artifact_bytes >= 0),
	CONSTRAINT ck_collection_uploads_payload_sealed_artifact_count CHECK (payload_sealed_artifact_count >= 0 AND payload_sealed_artifact_count <= artifact_count),
	CONSTRAINT ck_collection_uploads_payload_sealed_artifact_bytes CHECK (payload_sealed_artifact_bytes >= 0 AND payload_sealed_artifact_bytes <= artifact_bytes),
	CONSTRAINT ck_collection_uploads_empty_payload_seal CHECK (payload_sealed_artifact_count > 0 OR payload_sealed_artifact_bytes = 0),
	CONSTRAINT ck_collection_uploads_safe_release_progress CHECK (safe_release_artifact_count >= 0 AND safe_release_artifact_count <= payload_sealed_artifact_count AND safe_release_artifact_bytes >= 0 AND safe_release_artifact_bytes <= payload_sealed_artifact_bytes),
	CONSTRAINT ck_collection_uploads_uploaded_payload_bytes CHECK (uploaded_payload_bytes >= 0),
	CONSTRAINT ck_collection_uploads_state CHECK (state IN ('open','closing','uploading','finalizing','orphaned','discarding')),
	CONSTRAINT ck_collection_uploads_custody_mode CHECK (custody_mode IN ('producer-retained','custody-transfer')),
	CONSTRAINT ck_collection_uploads_archive_phase CHECK (archive_phase IN ('planning','uploading','finalization_queued','finalizing','retry_wait','orphaned','discarding')),
	CONSTRAINT ck_collection_uploads_description_bytes CHECK (description IS NULL OR octet_length(description) <= 32768),
	CONSTRAINT ck_collection_uploads_description_state CHECK (description_revision IS NULL AND description_identity IS NULL OR description_revision >= 0 AND description_revision <= 9007199254740991 AND description_identity IS NOT NULL),
	CONSTRAINT ck_collection_uploads_tag_state CHECK (tag_revision IS NULL AND tag_set_identity IS NULL AND tag_head_identity IS NULL OR tag_revision >= 1 AND tag_revision <= 9007199254740991 AND tag_set_identity IS NOT NULL AND tag_head_identity IS NOT NULL),
	CONSTRAINT ck_collection_uploads_tag_root CHECK (tag_root_sha256 IS NULL OR length(tag_root_sha256) = 64 AND lower(tag_root_sha256) = tag_root_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_tag_staging_root CHECK (tag_staging_root_sha256 IS NULL OR length(tag_staging_root_sha256) = 64 AND lower(tag_staging_root_sha256) = tag_staging_root_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_staging_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_tag_staging_identity CHECK (length(tag_staging_set_identity) = 64 AND lower(tag_staging_set_identity) = tag_staging_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_staging_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_initial_tag_set_identity CHECK (length(initial_tag_set_identity) = 64 AND lower(initial_tag_set_identity) = initial_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(initial_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_attempt_count CHECK (archive_attempt_count >= 0),
	CONSTRAINT ck_collection_uploads_creation_identity_sha256_hex CHECK (length(creation_identity_sha256) = 64 AND lower(creation_identity_sha256) = creation_identity_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(creation_identity_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_initial_tag_set_identity_hex CHECK (length(initial_tag_set_identity) = 64 AND lower(initial_tag_set_identity) = initial_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(initial_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_generation_hex CHECK (length(archive_generation) = 64 AND lower(archive_generation) = archive_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_description_identity_hex CHECK (description_identity IS NULL OR length(description_identity) = 64 AND lower(description_identity) = description_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(description_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_staging_root_sha256_hex CHECK (tag_staging_root_sha256 IS NULL OR length(tag_staging_root_sha256) = 64 AND lower(tag_staging_root_sha256) = tag_staging_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_staging_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_staging_set_identity_hex CHECK (length(tag_staging_set_identity) = 64 AND lower(tag_staging_set_identity) = tag_staging_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_staging_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_root_sha256_hex CHECK (tag_root_sha256 IS NULL OR length(tag_root_sha256) = 64 AND lower(tag_root_sha256) = tag_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_set_identity_hex CHECK (tag_set_identity IS NULL OR length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_tag_head_identity_hex CHECK (tag_head_identity IS NULL OR length(tag_head_identity) = 64 AND lower(tag_head_identity) = tag_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_provenance_identity_hex CHECK (provenance_identity IS NULL OR length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_completion_records_sha256_hex CHECK (completion_records_sha256 IS NULL OR length(completion_records_sha256) = 64 AND lower(completion_records_sha256) = completion_records_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(completion_records_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_tree_after_artifact_id_hex CHECK (archive_tree_after_artifact_id IS NULL OR length(archive_tree_after_artifact_id) = 64 AND lower(archive_tree_after_artifact_id) = archive_tree_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_tree_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_tree_sha256_hex CHECK (archive_tree_sha256 IS NULL OR length(archive_tree_sha256) = 64 AND lower(archive_tree_sha256) = archive_tree_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_tree_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_ordered_volume_sha256_hex CHECK (archive_ordered_volume_sha256 IS NULL OR length(archive_ordered_volume_sha256) = 64 AND lower(archive_ordered_volume_sha256) = archive_ordered_volume_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_ordered_volume_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_200bf9812aaa6966 CHECK (provenance_validation_after_artifact_id IS NULL OR length(provenance_validation_after_artifact_id) = 64 AND lower(provenance_validation_after_artifact_id) = provenance_validation_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_validation_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_c2034de0eaa04c44 CHECK (provenance_history_after_artifact_id IS NULL OR length(provenance_history_after_artifact_id) = 64 AND lower(provenance_history_after_artifact_id) = provenance_history_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_history_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_c13ae3d276f577ae CHECK (provenance_archive_after_artifact_id IS NULL OR length(provenance_archive_after_artifact_id) = 64 AND lower(provenance_archive_after_artifact_id) = provenance_archive_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_archive_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_provenance_archive_ordered_sha256_hex CHECK (provenance_archive_ordered_sha256 IS NULL OR length(provenance_archive_ordered_sha256) = 64 AND lower(provenance_archive_ordered_sha256) = provenance_archive_ordered_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_archive_ordered_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_catalog_artifact_set_identity_hex CHECK (catalog_artifact_set_identity IS NULL OR length(catalog_artifact_set_identity) = 64 AND lower(catalog_artifact_set_identity) = catalog_artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(catalog_artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_catalog_inventory_identity_hex CHECK (catalog_inventory_identity IS NULL OR length(catalog_inventory_identity) = 64 AND lower(catalog_inventory_identity) = catalog_inventory_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(catalog_inventory_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_active_registration CHECK (length(active_registration_id) = 64 AND lower(active_registration_id) = active_registration_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(active_registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_active_registration_id_hex CHECK (active_registration_id IS NULL OR length(active_registration_id) = 64 AND lower(active_registration_id) = active_registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(active_registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_archive_claim_id_hex CHECK (archive_claim_id IS NULL OR length(archive_claim_id) = 64 AND lower(archive_claim_id) = archive_claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_uploads_planner_sequence CHECK (length(planner_next_sequence) = 64 AND lower(planner_next_sequence) = planner_next_sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(planner_next_sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_uploads_registration_revision CHECK (registration_revision >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_artifact_bytes ON collection_uploads (artifact_bytes, collection_id)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_artifact_count ON collection_uploads (artifact_count, collection_id)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_opened_at ON collection_uploads (opened_at, collection_id)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_search_trgm ON collection_uploads USING gin (search_text gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_state ON collection_uploads (state, collection_id)
    """.strip(),
    """
CREATE INDEX ix_collection_uploads_finalization_due ON collection_uploads (state, archive_next_attempt_at, collection_id) WHERE state = 'finalizing' AND archive_phase IN ('finalization_queued', 'retry_wait') AND archive_next_attempt_at IS NOT NULL
    """.strip(),
    """
CREATE UNIQUE INDEX ux_collection_uploads_principal_idempotency_key ON collection_uploads (initiated_by_principal_id, idempotency_key)
    """.strip(),
    """
CREATE TABLE key_download_reservations (
	id VARCHAR NOT NULL,
	key_id VARCHAR NOT NULL,
	job_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	month_started_at VARCHAR NOT NULL,
	reserved_bytes BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	expires_at VARCHAR NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(key_id) REFERENCES app_keys (id) ON DELETE CASCADE,
	CONSTRAINT ck_key_download_reservations_kind CHECK (kind IN ('job','stream')),
	CONSTRAINT ck_key_download_reservations_bytes CHECK (reserved_bytes >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_key_download_reservations_expiry ON key_download_reservations (expires_at, key_id)
    """.strip(),
    """
CREATE INDEX ix_key_download_reservations_job ON key_download_reservations (job_id, kind)
    """.strip(),
    """
CREATE INDEX ix_key_download_reservations_key_month ON key_download_reservations (key_id, month_started_at)
    """.strip(),
    """
CREATE TABLE key_download_usage (
	key_id VARCHAR NOT NULL,
	month_started_at VARCHAR NOT NULL,
	accounted_bytes BIGINT NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (key_id),
	FOREIGN KEY(key_id) REFERENCES app_keys (id) ON DELETE CASCADE,
	CONSTRAINT ck_key_download_usage_bytes CHECK (accounted_bytes >= 0)
)
    """.strip(),
    """
CREATE TABLE retrieval_cache_populations (
	generation VARCHAR(64) NOT NULL,
	begin_call_id VARCHAR(64),
	closed_receipt_json TEXT,
	abandonment_receipt_json TEXT,
	publication_json TEXT,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	collection_id BIGINT NOT NULL,
	object_id VARCHAR NOT NULL,
	cache_store VARCHAR,
	cache_incarnation_id VARCHAR(36),
	object_path VARCHAR,
	write_token VARCHAR,
	expected_bytes BIGINT NOT NULL,
	state VARCHAR NOT NULL,
	initiated_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (source_store, collection_id, object_id),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_retrieval_cache_populations_expected_bytes CHECK (expected_bytes >= 1),
	CONSTRAINT ck_retrieval_cache_populations_state CHECK (state IN ('waiting','admitting','admitted','writing','sealed','published','abandoning')),
	CONSTRAINT ck_retrieval_cache_populations_session CHECK (cache_store IS NULL AND object_path IS NULL AND write_token IS NULL AND state IN ('waiting','abandoning') OR cache_store IS NOT NULL AND object_path IS NOT NULL AND (write_token IS NULL AND state = 'admitting' OR write_token IS NOT NULL AND state IN ('admitted','writing','sealed','published') OR state = 'abandoning')),
	CONSTRAINT ck_retrieval_cache_populations_closed_receipt CHECK (state NOT IN ('sealed','published') OR begin_call_id IS NOT NULL AND closed_receipt_json IS NOT NULL),
	CONSTRAINT ck_retrieval_cache_populations_publication CHECK (publication_json IS NULL OR state = 'published' AND closed_receipt_json IS NOT NULL),
	CONSTRAINT ck_retrieval_cache_populations_abandonment CHECK (abandonment_receipt_json IS NULL OR state = 'abandoning' AND begin_call_id IS NOT NULL AND closed_receipt_json IS NULL AND publication_json IS NULL),
	CONSTRAINT ck_retrieval_cache_populations_generation_hex CHECK (length(generation) = 64 AND lower(generation) = generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_cache_populations_begin_call_id_hex CHECK (begin_call_id IS NULL OR length(begin_call_id) = 64 AND lower(begin_call_id) = begin_call_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(begin_call_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_populations_store_state ON retrieval_cache_populations (cache_store, state, updated_at, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE TABLE retrieval_cache_store_accounting (
	cache_store VARCHAR NOT NULL,
	cache_incarnation_id VARCHAR(36) NOT NULL,
	reserved_bytes BIGINT DEFAULT 0 NOT NULL,
	committed_bytes BIGINT DEFAULT 0 NOT NULL,
	generation BIGINT DEFAULT 0 NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (cache_store),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	CONSTRAINT ck_retrieval_cache_store_accounting_reserved CHECK (reserved_bytes >= 0),
	CONSTRAINT ck_retrieval_cache_store_accounting_committed CHECK (committed_bytes >= 0),
	CONSTRAINT ck_retrieval_cache_store_accounting_generation CHECK (generation >= 0)
)
    """.strip(),
    """
CREATE TABLE retrieval_jobs (
	id VARCHAR NOT NULL,
	plan_id VARCHAR NOT NULL,
	principal_id VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	event_context_json TEXT,
	state VARCHAR NOT NULL,
	plan_etag VARCHAR(64) NOT NULL,
	lease_seconds BIGINT NOT NULL,
	created_at VARCHAR NOT NULL,
	requested_at VARCHAR,
	restore_requested_at VARCHAR,
	ready_at VARCHAR,
	expires_at VARCHAR,
	next_poll_at VARCHAR,
	completed_at VARCHAR,
	canceled_at VARCHAR,
	failure TEXT,
	PRIMARY KEY (id),
	FOREIGN KEY(plan_id) REFERENCES retrieval_plans (id),
	UNIQUE (id, plan_id),
	CONSTRAINT ck_retrieval_jobs_state CHECK (state IN ('requested','ready','completed','canceled','expired','failed')),
	CONSTRAINT ck_retrieval_jobs_plan_etag CHECK (length(plan_etag) = 64),
	CONSTRAINT ck_retrieval_jobs_lease CHECK (lease_seconds > 0),
	UNIQUE (plan_id),
	CONSTRAINT ck_retrieval_jobs_plan_etag_hex CHECK (length(plan_etag) = 64 AND lower(plan_etag) = plan_etag AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plan_etag, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_jobs_due ON retrieval_jobs (state, next_poll_at, id)
    """.strip(),
    """
CREATE TABLE archive_copy_jobs (
	collection_id BIGINT NOT NULL,
	destination_store VARCHAR NOT NULL,
	destination_incarnation_id VARCHAR(36) NOT NULL,
	destination_storage_prefix VARCHAR NOT NULL,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	use_cache BOOLEAN NOT NULL,
	initiated_by_app VARCHAR NOT NULL,
	initiated_by_key_id VARCHAR,
	event_context_json TEXT,
	state VARCHAR NOT NULL,
	requested_at VARCHAR NOT NULL,
	read_requested_at VARCHAR,
	ready_at VARCHAR,
	expires_at VARCHAR,
	batch_start_order VARCHAR(65),
	batch_end_order VARCHAR(65),
	destination_discarded_at VARCHAR,
	next_attempt_at VARCHAR,
	finished_at VARCHAR,
	failure VARCHAR,
	search_text VARCHAR GENERATED ALWAYS AS (lower(CAST(collection_id AS TEXT) || ' ' || source_store || ' ' || destination_store || ' ' || state)) STORED NOT NULL,
	PRIMARY KEY (collection_id, destination_store),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(destination_incarnation_id, destination_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, source_store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_archive_copy_jobs_state CHECK (state IN ('requested','waiting','checking','copying','canceling','completed','failed','canceled')),
	CONSTRAINT ck_archive_copy_jobs_batch CHECK (batch_start_order IS NULL AND batch_end_order IS NULL OR batch_start_order IS NOT NULL AND batch_end_order >= batch_start_order),
	CONSTRAINT ck_archive_copy_jobs_batch_start_order CHECK (batch_start_order IS NULL OR length(batch_start_order) = 65 AND lower(batch_start_order) = batch_start_order AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(batch_start_order, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_archive_copy_jobs_batch_end_order CHECK (batch_end_order IS NULL OR length(batch_end_order) = 65 AND lower(batch_end_order) = batch_end_order AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(batch_end_order, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0)
)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_destination ON archive_copy_jobs (destination_store, collection_id)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_due ON archive_copy_jobs (state, next_attempt_at, requested_at)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_requested ON archive_copy_jobs (requested_at, collection_id)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_search_trgm ON archive_copy_jobs USING gin (search_text gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_source ON archive_copy_jobs (source_store, collection_id)
    """.strip(),
    """
CREATE INDEX ix_archive_copy_jobs_state ON archive_copy_jobs (state, collection_id)
    """.strip(),
    """
CREATE TABLE archive_copy_retirements (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	challenge VARCHAR NOT NULL,
	plan_json TEXT NOT NULL,
	started_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, store),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE TABLE collection_archive_object_uploads (
	collection_id BIGINT NOT NULL,
	object_id VARCHAR NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	relative_path VARCHAR NOT NULL,
	object_path VARCHAR NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	source_bytes BIGINT NOT NULL,
	source_artifact_id VARCHAR(64),
	source_first_part BIGINT,
	source_part_count BIGINT,
	source_last_part BIGINT GENERATED ALWAYS AS (source_first_part + source_part_count) STORED,
	unit_plaintext_bytes BIGINT NOT NULL,
	plan_json TEXT NOT NULL,
	plan_sha256 VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	work_ready BOOLEAN DEFAULT false NOT NULL,
	checkpoint_json TEXT,
	sealed_receipt_json TEXT,
	metadata_receipt_json TEXT,
	cache_receipt_json TEXT,
	cache_abandonment_json TEXT,
	cache_publication_json TEXT,
	failure TEXT,
	uploaded_bytes BIGINT NOT NULL,
	uploaded_units INTEGER NOT NULL,
	next_unit INTEGER DEFAULT 0 NOT NULL,
	total_units INTEGER NOT NULL,
	updated_at VARCHAR NOT NULL,
	sealed_at VARCHAR,
	registration_id VARCHAR(64),
	PRIMARY KEY (collection_id, object_id),
	CONSTRAINT ck_archive_object_uploads_cache_abandonment CHECK (cache_abandonment_json IS NULL OR cache_receipt_json IS NULL),
	CONSTRAINT ck_upload_plans_registration CHECK (length(registration_id) = 64 AND lower(registration_id) = registration_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_archive_object_uploads_sequence CHECK (length(sequence) = 64 AND lower(sequence) = sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_archive_object_uploads_cache_publication CHECK (cache_publication_json IS NULL OR cache_receipt_json IS NOT NULL),
	CONSTRAINT ck_archive_object_uploads_plaintext CHECK (plaintext_bytes >= 0),
	CONSTRAINT ck_archive_object_uploads_source CHECK (source_bytes >= 0),
	CONSTRAINT ck_archive_object_uploads_source_parts CHECK (kind = 'pack' AND source_artifact_id IS NULL AND source_first_part IS NULL AND source_part_count IS NULL OR kind = 'segment' AND source_artifact_id IS NOT NULL AND source_first_part >= 0 AND source_part_count > 0),
	CONSTRAINT ck_archive_object_uploads_unit CHECK (unit_plaintext_bytes > 0),
	CONSTRAINT ck_archive_object_uploads_state CHECK (state IN ('planned','uploading','sealed')),
	CONSTRAINT ck_archive_object_uploads_uploaded_bytes CHECK (uploaded_bytes >= 0),
	CONSTRAINT ck_archive_object_uploads_uploaded_units CHECK (uploaded_units >= 0),
	CONSTRAINT ck_archive_object_uploads_total_units CHECK (total_units >= 0),
	CONSTRAINT ck_archive_object_uploads_next_unit CHECK (next_unit >= 0 AND next_unit <= uploaded_units),
	CONSTRAINT ck_archive_object_uploads_unit_progress CHECK (uploaded_units <= total_units),
	CONSTRAINT ck_collection_archive_object_uploads_source_artifact_id_hex CHECK (source_artifact_id IS NULL OR length(source_artifact_id) = 64 AND lower(source_artifact_id) = source_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_object_uploads_plan_sha256_hex CHECK (length(plan_sha256) = 64 AND lower(plan_sha256) = plan_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plan_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_object_uploads_registration_id_hex CHECK (registration_id IS NULL OR length(registration_id) = 64 AND lower(registration_id) = registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_upload_plans_registration ON collection_archive_object_uploads (collection_id, registration_id, sequence)
    """.strip(),
    """
CREATE UNIQUE INDEX ux_collection_archive_object_uploads_sequence ON collection_archive_object_uploads (collection_id, sequence)
    """.strip(),
    """
CREATE INDEX ix_collection_archive_object_uploads_ready_sequence ON collection_archive_object_uploads (collection_id, sequence) WHERE ((state) != 'sealed') AND (work_ready IS true)
    """.strip(),
    """
CREATE INDEX ix_collection_archive_object_uploads_raw_boundary ON collection_archive_object_uploads (collection_id, source_artifact_id, source_last_part)
    """.strip(),
    """
CREATE INDEX ix_collection_archive_object_uploads_pending_source ON collection_archive_object_uploads (collection_id, source_artifact_id) WHERE ((state) != 'sealed') OR (sealed_receipt_json IS NULL)
    """.strip(),
    """
CREATE TABLE collection_archive_objects (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	object_id VARCHAR NOT NULL,
	object_order VARCHAR(65) NOT NULL,
	kind VARCHAR NOT NULL,
	object_path VARCHAR NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	stored_bytes BIGINT NOT NULL,
	sha256 VARCHAR(64),
	stored_sha256 VARCHAR(64),
	revision VARCHAR,
	age_state_json TEXT,
	archive_parts_json TEXT,
	plan_sha256 VARCHAR(64),
	index_sha256 VARCHAR(64),
	uploaded_at VARCHAR NOT NULL,
	verified_at VARCHAR,
	PRIMARY KEY (collection_id, store, object_id),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_collection_archive_objects_order CHECK (length(object_order) = 65 AND lower(object_order) = object_order AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(object_order, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_archive_objects_plaintext CHECK (plaintext_bytes >= 0),
	CONSTRAINT ck_collection_archive_objects_stored CHECK (stored_bytes >= 0),
	CONSTRAINT ck_collection_archive_objects_sha256_hex CHECK (sha256 IS NULL OR length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_objects_stored_sha256_hex CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_objects_plan_sha256_hex CHECK (plan_sha256 IS NULL OR length(plan_sha256) = 64 AND lower(plan_sha256) = plan_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plan_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_archive_objects_index_sha256_hex CHECK (index_sha256 IS NULL OR length(index_sha256) = 64 AND lower(index_sha256) = index_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(index_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX idx_collection_archive_objects_order ON collection_archive_objects (collection_id, store, object_order)
    """.strip(),
    """
CREATE TABLE collection_artifact_provenance (
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	journal_id VARCHAR NOT NULL,
	through_entry_id VARCHAR NOT NULL,
	through_sequence BIGINT NOT NULL,
	through_json_sha256 VARCHAR(64) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	prefix_bytes BIGINT NOT NULL,
	delivery_association_id VARCHAR NOT NULL,
	history_sha256 VARCHAR(64) NOT NULL,
	history_bytes BIGINT NOT NULL,
	PRIMARY KEY (collection_id, artifact_id),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_artifact_provenance_anchor_extent CHECK (through_sequence >= 0 AND prefix_bytes > 0),
	CONSTRAINT ck_collection_artifact_provenance_hashes CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0 AND length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0 AND length(history_sha256) = 64 AND lower(history_sha256) = history_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(history_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_member_history_bytes CHECK (history_bytes > 0 AND history_bytes <= 65536),
	CONSTRAINT ck_collection_artifact_provenance_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_artifact_provenance_through_json_sha256_hex CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_artifact_provenance_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_artifact_provenance_history_sha256_hex CHECK (length(history_sha256) = 64 AND lower(history_sha256) = history_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(history_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_artifact_provenance_journal ON collection_artifact_provenance (collection_id, journal_id)
    """.strip(),
    """
CREATE TABLE collection_derivations (
	collection_id BIGINT NOT NULL,
	execution_id VARCHAR(64) NOT NULL,
	claim_id VARCHAR(64) NOT NULL,
	fence BIGINT NOT NULL,
	document_json TEXT NOT NULL,
	document_sha256 VARCHAR(64) NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE RESTRICT,
	CONSTRAINT ck_collection_derivations_fence CHECK (fence >= 1),
	FOREIGN KEY(collection_id) REFERENCES collections (id) ON DELETE CASCADE,
	UNIQUE (execution_id),
	CONSTRAINT ck_collection_derivations_execution_id_hex CHECK (length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_derivations_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_derivations_document_sha256_hex CHECK (length(document_sha256) = 64 AND lower(document_sha256) = document_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_derivations_claim ON collection_derivations (claim_id, collection_id)
    """.strip(),
    """
CREATE TABLE collection_description_publications (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	desired_revision BIGINT NOT NULL,
	desired_identity VARCHAR(64) NOT NULL,
	published_revision BIGINT NOT NULL,
	published_identity VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	attempt_count INTEGER DEFAULT 0 NOT NULL,
	next_attempt_at VARCHAR,
	last_attempt_at VARCHAR,
	failure TEXT,
	object_path VARCHAR,
	provider_revision VARCHAR,
	stored_bytes BIGINT,
	stored_sha256 VARCHAR(64),
	published_at VARCHAR,
	PRIMARY KEY (collection_id, store),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_description_publications_desired_revision CHECK (desired_revision >= 0 AND desired_revision <= 9007199254740991),
	CONSTRAINT ck_description_publications_published_revision CHECK (published_revision >= 0 AND published_revision <= 9007199254740991),
	CONSTRAINT ck_description_publications_desired_identity CHECK (length(desired_identity) = 64 AND lower(desired_identity) = desired_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_description_publications_published_identity CHECK (length(published_identity) = 64 AND lower(published_identity) = published_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_description_publications_attempt_count CHECK (attempt_count >= 0),
	CONSTRAINT ck_description_publications_state CHECK (state IN ('pending','publishing','published','retry_wait')),
	CONSTRAINT ck_description_publications_next_attempt CHECK (state = 'published' AND next_attempt_at IS NULL OR state != 'published' AND next_attempt_at IS NOT NULL),
	CONSTRAINT ck_description_publications_receipt CHECK (published_revision = 0 AND object_path IS NULL AND stored_bytes IS NULL AND stored_sha256 IS NULL OR published_revision > 0 AND object_path IS NOT NULL AND stored_bytes IS NOT NULL AND stored_sha256 IS NOT NULL),
	CONSTRAINT ck_collection_description_publications_desired_identity_hex CHECK (length(desired_identity) = 64 AND lower(desired_identity) = desired_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_5f9e0ec935743970 CHECK (length(published_identity) = 64 AND lower(published_identity) = published_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_description_publications_stored_sha256_hex CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_description_publications_due ON collection_description_publications (state, next_attempt_at, collection_id, store)
    """.strip(),
    """
CREATE TABLE collection_mutable_document_publication_attempts (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	document_kind VARCHAR NOT NULL,
	attempt_identity VARCHAR(64) NOT NULL,
	document_revision BIGINT NOT NULL,
	document_identity VARCHAR(64) NOT NULL,
	document_bytes BYTEA NOT NULL,
	archive_storage_prefix VARCHAR NOT NULL,
	passphrase_id VARCHAR NOT NULL,
	prior_object_path VARCHAR,
	prior_provider_revision VARCHAR,
	prior_stored_bytes BIGINT,
	prior_stored_sha256 VARCHAR(64),
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, store, document_kind),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_mutable_document_publication_attempts_kind CHECK (document_kind IN ('description','tag_head')),
	CONSTRAINT ck_mutable_document_publication_attempts_identity CHECK (length(attempt_identity) = 64 AND lower(attempt_identity) = attempt_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(attempt_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_mutable_document_publication_attempts_revision CHECK (document_revision >= 1 AND document_revision <= 9007199254740991),
	CONSTRAINT ck_mutable_document_publication_attempts_document_identity CHECK (length(document_identity) = 64 AND lower(document_identity) = document_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_mutable_document_publication_attempts_bytes CHECK (octet_length(document_bytes) > 0 AND octet_length(document_bytes) <= 65807),
	CONSTRAINT ck_mutable_document_publication_attempts_prior_receipt CHECK (prior_object_path IS NULL AND prior_provider_revision IS NULL AND prior_stored_bytes IS NULL AND prior_stored_sha256 IS NULL OR prior_object_path IS NOT NULL AND prior_stored_bytes IS NOT NULL AND prior_stored_bytes > 0 AND prior_stored_sha256 IS NOT NULL),
	CONSTRAINT ck_mutable_document_publication_attempts_prior_sha256 CHECK (prior_stored_sha256 IS NULL OR length(prior_stored_sha256) = 64 AND lower(prior_stored_sha256) = prior_stored_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prior_stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	UNIQUE (attempt_identity),
	CONSTRAINT ck_sha256_0f9f415e5b2f4112 CHECK (length(attempt_identity) = 64 AND lower(attempt_identity) = attempt_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(attempt_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2b9f56df047af7b5 CHECK (length(document_identity) = 64 AND lower(document_identity) = document_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_a1e9d33ca9fd7958 CHECK (prior_stored_sha256 IS NULL OR length(prior_stored_sha256) = 64 AND lower(prior_stored_sha256) = prior_stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prior_stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_mutable_document_publication_attempts_created ON collection_mutable_document_publication_attempts (created_at, collection_id, store, document_kind)
    """.strip(),
    "\nCREATE TABLE collection_processing_capabilities (\n\tid VARCHAR(32) NOT NULL, \n\tclaim_id VARCHAR(64) NOT NULL, \n\tfence BIGINT NOT NULL, \n\taudience VARCHAR(300) NOT NULL, \n\ttoken_sha256 VARCHAR(64) NOT NULL, \n\tactions_json TEXT NOT NULL, \n\tartifact_scope_capability_id VARCHAR(32), \n\tartifact_count BIGINT NOT NULL, \n\tartifact_bytes BIGINT NOT NULL, \n\tartifact_hash_state TEXT, \n\tartifact_set_sha256 VARCHAR(64), \n\tartifacts_sealed_at VARCHAR, \n\tstate VARCHAR NOT NULL, \n\texpires_at VARCHAR NOT NULL, \n\tcreated_at VARCHAR NOT NULL, \n\trevoked_at VARCHAR, \n\tPRIMARY KEY (id), \n\tCONSTRAINT ck_collection_processing_capabilities_state CHECK (state IN ('receiving','active','revoked')), \n\tCONSTRAINT ck_collection_processing_capabilities_fence CHECK (fence >= 1), \n\tCONSTRAINT ck_collection_processing_capabilities_artifact_totals CHECK (artifact_count >= 0 AND artifact_bytes >= 0), \n\tFOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE, \n\tUNIQUE (token_sha256), \n\tFOREIGN KEY(artifact_scope_capability_id) REFERENCES collection_processing_capabilities (id) ON DELETE CASCADE, \n\tCONSTRAINT ck_collection_processing_capabilities_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''), \n\tCONSTRAINT ck_collection_processing_capabilities_token_sha256_hex CHECK (length(token_sha256) = 64 AND lower(token_sha256) = token_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(token_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''), \n\tCONSTRAINT ck_sha256_f421ad4e24e487cb CHECK (artifact_set_sha256 IS NULL OR length(artifact_set_sha256) = 64 AND lower(artifact_set_sha256) = artifact_set_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)\n\n".strip(),
    """
CREATE INDEX ix_collection_processing_capabilities_claim_state ON collection_processing_capabilities (claim_id, state, expires_at)
    """.strip(),
    """
CREATE TABLE collection_processing_claim_inputs (
	claim_id VARCHAR(64) NOT NULL,
	collection_id BIGINT NOT NULL,
	collection_order INTEGER NOT NULL,
	archive_root_sha256 VARCHAR(64) NOT NULL,
	artifact_set_identity VARCHAR(64) NOT NULL,
	PRIMARY KEY (claim_id, collection_id),
	CONSTRAINT uq_collection_processing_claim_inputs_order UNIQUE (claim_id, collection_order),
	CONSTRAINT ck_processing_claim_inputs_order CHECK (collection_order >= 0),
	CONSTRAINT ck_claim_inputs_archive_root CHECK (length(archive_root_sha256) = 64),
	CONSTRAINT ck_claim_inputs_artifact_set_identity CHECK (length(artifact_set_identity) = 64),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_processing_claim_inputs_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_0bcbb66e83231f7f CHECK (length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2b905a06e7189bb7 CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claim_inputs_collection ON collection_processing_claim_inputs (collection_id, claim_id)
    """.strip(),
    """
CREATE TABLE collection_processing_consideration_evidence (
	claim_id VARCHAR(64) NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	document_json TEXT NOT NULL,
	observer_contract_id VARCHAR NOT NULL,
	observer_contract_sha256 VARCHAR(64) NOT NULL,
	profile_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (claim_id, sha256),
	CONSTRAINT ck_processing_consideration_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_processing_consideration_contract_sha256 CHECK (length(observer_contract_sha256) = 64),
	CONSTRAINT ck_processing_consideration_profile_sha256 CHECK (length(profile_sha256) = 64),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_processing_consideration_evidence_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_consideration_evidence_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_eaf7b3cb4b95f7e0 CHECK (length(observer_contract_sha256) = 64 AND lower(observer_contract_sha256) = observer_contract_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(observer_contract_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_304ec13c78be9105 CHECK (length(profile_sha256) = 64 AND lower(profile_sha256) = profile_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(profile_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_processing_disposition_sets (
	claim_id VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	disposition_count BIGINT NOT NULL,
	output_edge_count BIGINT NOT NULL,
	output_artifact_count BIGINT NOT NULL,
	successor_required_count BIGINT NOT NULL,
	successor_bound_count BIGINT NOT NULL,
	validation_phase VARCHAR,
	validation_collection_id BIGINT,
	validation_input_artifact_id VARCHAR,
	validation_output_artifact_id VARCHAR,
	validation_output_collection_id BIGINT,
	validation_output_input_artifact_id VARCHAR,
	disposition_hash_state TEXT,
	output_hash_state TEXT,
	disposition_sha256 VARCHAR(64),
	output_sha256 VARCHAR(64),
	identity_sha256 VARCHAR(64),
	failure TEXT,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	sealed_at VARCHAR,
	PRIMARY KEY (claim_id),
	CONSTRAINT ck_processing_disposition_sets_state CHECK (state IN ('receiving','sealing','sealed','failed')),
	CONSTRAINT ck_processing_disposition_sets_phase CHECK (validation_phase IS NULL OR validation_phase IN ('dispositions','outputs')),
	CONSTRAINT ck_processing_disposition_sets_counts CHECK (disposition_count >= 0 AND output_edge_count >= 0 AND output_artifact_count >= 0 AND successor_required_count >= 0 AND successor_bound_count >= 0),
	CONSTRAINT ck_processing_disposition_sets_output_counts CHECK (output_artifact_count <= output_edge_count),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_processing_disposition_sets_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_66cafd8d5821f368 CHECK (disposition_sha256 IS NULL OR length(disposition_sha256) = 64 AND lower(disposition_sha256) = disposition_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(disposition_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_disposition_sets_output_sha256_hex CHECK (output_sha256 IS NULL OR length(output_sha256) = 64 AND lower(output_sha256) = output_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(output_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_11dda87dcbdbf203 CHECK (identity_sha256 IS NULL OR length(identity_sha256) = 64 AND lower(identity_sha256) = identity_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(identity_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_processing_disposition_sets_state ON collection_processing_disposition_sets (state, updated_at, claim_id)
    """.strip(),
    """
CREATE TABLE collection_processing_effect_settlements (
	claim_id VARCHAR(64) NOT NULL,
	fence BIGINT NOT NULL,
	execution_id VARCHAR(64) NOT NULL,
	document_json TEXT NOT NULL,
	document_sha256 VARCHAR(64) NOT NULL,
	receipt_sha256 VARCHAR(64) NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (claim_id),
	CONSTRAINT ck_effect_settlement_fence CHECK (fence >= 1),
	CONSTRAINT ck_effect_settlement_digest CHECK (length(document_sha256) = 64 AND length(receipt_sha256) = 64),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE RESTRICT,
	UNIQUE (execution_id),
	UNIQUE (document_sha256),
	UNIQUE (receipt_sha256),
	CONSTRAINT ck_collection_processing_effect_settlements_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_effect_settlements_execution_id_hex CHECK (length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_b8d7c869121aa1db CHECK (length(document_sha256) = 64 AND lower(document_sha256) = document_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_a5db6e9ad22a9196 CHECK (length(receipt_sha256) = 64 AND lower(receipt_sha256) = receipt_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(receipt_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_processing_no_output_settlements (
	claim_id VARCHAR(64) NOT NULL,
	fence BIGINT NOT NULL,
	execution_id VARCHAR(64) NOT NULL,
	document_json TEXT NOT NULL,
	document_sha256 VARCHAR(64) NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (claim_id),
	CONSTRAINT ck_no_output_settlement_fence CHECK (fence >= 1),
	CONSTRAINT ck_no_output_settlement_digest CHECK (length(document_sha256) = 64),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE RESTRICT,
	UNIQUE (execution_id),
	UNIQUE (document_sha256),
	CONSTRAINT ck_collection_processing_no_output_settlements_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_cae379d62e6b6234 CHECK (length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_a0b49cc18366ecca CHECK (length(document_sha256) = 64 AND lower(document_sha256) = document_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(document_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_processing_outcomes (
	claim_id VARCHAR(64) NOT NULL,
	outcome_id VARCHAR(160) NOT NULL,
	source_claim_id VARCHAR(64) NOT NULL,
	source_fence BIGINT NOT NULL,
	execution_id VARCHAR(64) NOT NULL,
	result_kind VARCHAR NOT NULL,
	effect_receipt_sha256 VARCHAR(64),
	effect_settlement_sha256 VARCHAR(64),
	no_output_settlement_sha256 VARCHAR(64),
	collection_id BIGINT,
	archive_root_sha256 VARCHAR(64),
	artifact_set_identity VARCHAR(64),
	derivation_sha256 VARCHAR(64),
	outcome_order BIGINT,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (claim_id, outcome_id),
	CONSTRAINT ck_processing_outcome_fence CHECK (source_fence >= 1),
	CONSTRAINT ck_processing_outcome_result CHECK (result_kind = 'collection' AND collection_id IS NOT NULL AND archive_root_sha256 IS NOT NULL AND artifact_set_identity IS NOT NULL AND derivation_sha256 IS NOT NULL AND effect_receipt_sha256 IS NULL AND effect_settlement_sha256 IS NULL AND no_output_settlement_sha256 IS NULL OR result_kind = 'external-effect' AND collection_id IS NULL AND archive_root_sha256 IS NULL AND artifact_set_identity IS NULL AND derivation_sha256 IS NULL AND effect_receipt_sha256 IS NOT NULL AND effect_settlement_sha256 IS NOT NULL AND no_output_settlement_sha256 IS NULL OR result_kind = 'no-output' AND collection_id IS NULL AND archive_root_sha256 IS NULL AND artifact_set_identity IS NULL AND derivation_sha256 IS NULL AND effect_receipt_sha256 IS NULL AND effect_settlement_sha256 IS NULL AND no_output_settlement_sha256 IS NOT NULL),
	CONSTRAINT uq_collection_processing_outcomes_source_claim UNIQUE (claim_id, source_claim_id),
	CONSTRAINT uq_collection_processing_outcomes_output UNIQUE (claim_id, collection_id),
	CONSTRAINT ck_collection_processing_outcomes_order CHECK (outcome_order IS NULL OR outcome_order >= 0),
	FOREIGN KEY(claim_id) REFERENCES collection_processing_claims (id) ON DELETE CASCADE,
	FOREIGN KEY(source_claim_id) REFERENCES collection_processing_claims (id) ON DELETE RESTRICT,
	CONSTRAINT ck_collection_processing_outcomes_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_source_claim_id_hex CHECK (length(source_claim_id) = 64 AND lower(source_claim_id) = source_claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_execution_id_hex CHECK (length(execution_id) = 64 AND lower(execution_id) = execution_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_effect_receipt_sha256_hex CHECK (effect_receipt_sha256 IS NULL OR length(effect_receipt_sha256) = 64 AND lower(effect_receipt_sha256) = effect_receipt_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(effect_receipt_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_96479c182bf1b6f0 CHECK (effect_settlement_sha256 IS NULL OR length(effect_settlement_sha256) = 64 AND lower(effect_settlement_sha256) = effect_settlement_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(effect_settlement_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2568db5df24dffd6 CHECK (no_output_settlement_sha256 IS NULL OR length(no_output_settlement_sha256) = 64 AND lower(no_output_settlement_sha256) = no_output_settlement_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(no_output_settlement_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_archive_root_sha256_hex CHECK (archive_root_sha256 IS NULL OR length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_artifact_set_identity_hex CHECK (artifact_set_identity IS NULL OR length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_outcomes_derivation_sha256_hex CHECK (derivation_sha256 IS NULL OR length(derivation_sha256) = 64 AND lower(derivation_sha256) = derivation_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(derivation_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_outcomes_collection ON collection_processing_outcomes (collection_id, claim_id)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_collection_processing_outcomes_order ON collection_processing_outcomes (claim_id, outcome_order)
    """.strip(),
    """
CREATE TABLE collection_provenance_entities (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	entity_type VARCHAR NOT NULL,
	entity_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	document_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, journal_id, entity_type, entity_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_entities_type ON collection_provenance_entities (collection_id, entity_type, entity_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_external_state_references (
	collection_id BIGINT NOT NULL,
	from_journal_id VARCHAR NOT NULL,
	to_journal_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	state_id VARCHAR NOT NULL,
	entry_json_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, from_journal_id, to_journal_id, entry_id, state_id),
	FOREIGN KEY(collection_id, from_journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, to_journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_sha256_f8b89f54b8ad6ccb CHECK (length(entry_json_sha256) = 64 AND lower(entry_json_sha256) = entry_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(entry_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_external_state_references_target ON collection_provenance_external_state_references (collection_id, to_journal_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_members (
	build_id VARCHAR(36) NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	journal_id VARCHAR(45) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	delivery_association_id VARCHAR(45) NOT NULL,
	PRIMARY KEY (build_id, artifact_id),
	FOREIGN KEY(build_id) REFERENCES collection_provenance_index_generations (build_id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_member_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_collection_provenance_index_members_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_members_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_members_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_member_digest ON collection_provenance_index_members (build_id, sha256)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_snapshots (
	build_id VARCHAR(36) NOT NULL,
	journal_id VARCHAR(45) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	prefix_bytes BIGINT NOT NULL,
	through_entry_id VARCHAR(45) NOT NULL,
	through_sequence BIGINT NOT NULL,
	through_json_sha256 VARCHAR(64) NOT NULL,
	assertion_count BIGINT NOT NULL,
	PRIMARY KEY (build_id, journal_id, prefix_sha256),
	FOREIGN KEY(build_id) REFERENCES collection_provenance_index_generations (build_id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_snapshot_bytes CHECK (prefix_bytes > 0),
	CONSTRAINT ck_provenance_index_snapshot_assertions CHECK (assertion_count >= 0),
	CONSTRAINT ck_collection_provenance_index_snapshots_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_773ccd413216bc02 CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_snapshots_journal ON collection_provenance_index_snapshots (journal_id, prefix_sha256)
    """.strip(),
    """
CREATE TABLE collection_provenance_journal_agents (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	agent_id VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, agent_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_collection_provenance_journal_agents_agent ON collection_provenance_journal_agents (agent_id, collection_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_journal_segments (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	object_id VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, sequence),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_journal_segments_sequence CHECK (length(sequence) = 64 AND lower(sequence) = sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_provenance_journal_segments_offset CHECK (byte_offset >= 0),
	CONSTRAINT ck_provenance_journal_segments_bytes CHECK (bytes > 0),
	CONSTRAINT ck_provenance_journal_segments_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT uq_provenance_journal_segment_offset UNIQUE (collection_id, journal_id, byte_offset),
	CONSTRAINT ck_collection_provenance_journal_segments_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_agents (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	agent_id VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, agent_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_entities (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	entity_type VARCHAR NOT NULL,
	entity_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	document_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, journal_id, entity_type, entity_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_provenance_verification_entities_entry ON collection_provenance_verification_entities (collection_id, journal_id, entry_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_entries (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	json_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, journal_id, entry_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_sha256_10ab1519eb5bc179 CHECK (length(json_sha256) = 64 AND lower(json_sha256) = json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_external_states (
	collection_id BIGINT NOT NULL,
	from_journal_id VARCHAR NOT NULL,
	to_journal_id VARCHAR NOT NULL,
	entry_id VARCHAR NOT NULL,
	state_id VARCHAR NOT NULL,
	entry_json_sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, from_journal_id, to_journal_id, entry_id, state_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_sha256_5bae1ac3001e4f72 CHECK (length(entry_json_sha256) = 64 AND lower(entry_json_sha256) = entry_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(entry_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_verification_external_states_target ON collection_provenance_verification_external_states (collection_id, to_journal_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_verification_reachability (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	expanded BOOLEAN DEFAULT false NOT NULL,
	after_to_journal_id VARCHAR,
	after_entry_id VARCHAR,
	after_state_id VARCHAR,
	PRIMARY KEY (collection_id, journal_id),
	FOREIGN KEY(collection_id) REFERENCES collection_provenance_verifications (collection_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_provenance_verification_reachability_work ON collection_provenance_verification_reachability (collection_id, expanded, journal_id)
    """.strip(),
    """
CREATE TABLE collection_tag_mutation_node_references (
	collection_id BIGINT NOT NULL,
	operation_id VARCHAR NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, operation_id, node_digest),
	FOREIGN KEY(collection_id, operation_id) REFERENCES collection_tag_mutations (collection_id, operation_id) ON DELETE CASCADE,
	FOREIGN KEY(node_digest) REFERENCES collection_tag_nodes (digest),
	CONSTRAINT ck_collection_tag_mutation_node_references_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_mutation_node_references_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_mutation_node_references_digest ON collection_tag_mutation_node_references (node_digest, collection_id, operation_id)
    """.strip(),
    """
CREATE TABLE collection_tag_publications (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	desired_revision BIGINT NOT NULL,
	desired_tag_set_identity VARCHAR(64) NOT NULL,
	desired_head_identity VARCHAR(64) NOT NULL,
	published_revision BIGINT NOT NULL,
	published_tag_set_identity VARCHAR(64) NOT NULL,
	published_head_identity VARCHAR(64),
	state VARCHAR NOT NULL,
	next_attempt_at VARCHAR,
	failure TEXT,
	head_object_path VARCHAR,
	head_provider_revision VARCHAR,
	head_stored_bytes BIGINT,
	head_stored_sha256 VARCHAR(64),
	published_at VARCHAR,
	PRIMARY KEY (collection_id, store),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_publications_desired_revision CHECK (desired_revision >= 1 AND desired_revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_publications_published_revision CHECK (published_revision >= 0 AND published_revision <= 9007199254740991),
	CONSTRAINT ck_collection_tag_publications_state CHECK (state IN ('pending','publishing_nodes','publishing_head','published','retry_wait')),
	CONSTRAINT ck_collection_tag_publications_desired_set_identity CHECK (length(desired_tag_set_identity) = 64 AND lower(desired_tag_set_identity) = desired_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publications_desired_head_identity CHECK (length(desired_head_identity) = 64 AND lower(desired_head_identity) = desired_head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publications_published_set_identity CHECK (length(published_tag_set_identity) = 64 AND lower(published_tag_set_identity) = published_tag_set_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publications_desired_tag_set_identity_hex CHECK (length(desired_tag_set_identity) = 64 AND lower(desired_tag_set_identity) = desired_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_publications_desired_head_identity_hex CHECK (length(desired_head_identity) = 64 AND lower(desired_head_identity) = desired_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(desired_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_9da01d6c5fd7290f CHECK (length(published_tag_set_identity) = 64 AND lower(published_tag_set_identity) = published_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_publications_published_head_identity_hex CHECK (published_head_identity IS NULL OR length(published_head_identity) = 64 AND lower(published_head_identity) = published_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(published_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_publications_head_stored_sha256_hex CHECK (head_stored_sha256 IS NULL OR length(head_stored_sha256) = 64 AND lower(head_stored_sha256) = head_stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_publications_due ON collection_tag_publications (state, next_attempt_at, collection_id, store)
    """.strip(),
    """
CREATE TABLE collection_tag_published_nodes (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	object_path VARCHAR NOT NULL,
	provider_revision VARCHAR,
	stored_bytes BIGINT NOT NULL,
	stored_sha256 VARCHAR(64) NOT NULL,
	published_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, store, node_digest),
	FOREIGN KEY(collection_id, store) REFERENCES collection_archive_copies (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_published_nodes_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_published_nodes_bytes CHECK (stored_bytes > 0),
	CONSTRAINT ck_collection_tag_published_nodes_stored_sha256 CHECK (length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_published_nodes_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_published_nodes_stored_sha256_hex CHECK (length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_published_nodes_digest ON collection_tag_published_nodes (node_digest)
    """.strip(),
    """
CREATE TABLE collection_upload_artifacts (
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	artifact_order BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	raw_part_plaintext_bytes BIGINT,
	raw_part_count BIGINT,
	raw_part_ordered_sha256 VARCHAR(64),
	raw_parts_accepted BIGINT DEFAULT 0 NOT NULL,
	raw_part_commitment_sha256 VARCHAR(64),
	payload_sealed_at VARCHAR,
	custody_receipt_json TEXT,
	custody_schedule_stage INTEGER DEFAULT 0 NOT NULL,
	registration_id VARCHAR(64),
	PRIMARY KEY (collection_id, artifact_id),
	CONSTRAINT ck_upload_members_custody_schedule CHECK (custody_schedule_stage IN (0,1,2)),
	CONSTRAINT ck_upload_members_registration CHECK (length(registration_id) = 64 AND lower(registration_id) = registration_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_upload_artifacts_order CHECK (artifact_order >= 0),
	CONSTRAINT ck_collection_upload_artifacts_bytes CHECK (bytes >= 0 AND bytes < 9223372036854775808),
	CONSTRAINT ck_collection_upload_artifacts_raw_parts CHECK (raw_parts_accepted >= 0),
	CONSTRAINT ck_collection_upload_artifacts_id CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_artifacts_sha256 CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_artifacts_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_artifacts_raw_part_ordered_sha256_hex CHECK (raw_part_ordered_sha256 IS NULL OR length(raw_part_ordered_sha256) = 64 AND lower(raw_part_ordered_sha256) = raw_part_ordered_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(raw_part_ordered_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_ca35dbfa303620e0 CHECK (raw_part_commitment_sha256 IS NULL OR length(raw_part_commitment_sha256) = 64 AND lower(raw_part_commitment_sha256) = raw_part_commitment_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(raw_part_commitment_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_artifacts_registration_id_hex CHECK (registration_id IS NULL OR length(registration_id) = 64 AND lower(registration_id) = registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_upload_members_registration ON collection_upload_artifacts (collection_id, registration_id, artifact_order)
    """.strip(),
    """
CREATE INDEX idx_collection_upload_artifacts_collection_id ON collection_upload_artifacts (collection_id, artifact_id)
    """.strip(),
    """
CREATE UNIQUE INDEX ux_collection_upload_artifacts_order ON collection_upload_artifacts (collection_id, artifact_order)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_archive_volumes (
	collection_id BIGINT NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	document_json TEXT NOT NULL,
	payload_receipt_json TEXT NOT NULL,
	metadata_receipt_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, sequence),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_provenance_archive_volumes_sequence CHECK (length(sequence) = 64 AND lower(sequence) = sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_archive_volumes_kind CHECK (kind IN ('bindings','journal'))
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_journals (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	history_dependency BOOLEAN DEFAULT false NOT NULL,
	accepted_bytes BIGINT DEFAULT 0 NOT NULL,
	next_chunk_ordinal VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	content_hash_state TEXT NOT NULL,
	validation_byte_offset BIGINT DEFAULT 0 NOT NULL,
	validation_sequence BIGINT DEFAULT 0 NOT NULL,
	capture_attempt_id VARCHAR,
	capture_directory_id VARCHAR,
	capture_algorithm VARCHAR,
	capture_source_sha256 VARCHAR(64),
	capture_source_bytes BIGINT,
	capture_version VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	capture_phase VARCHAR DEFAULT 'pending' NOT NULL,
	capture_byte_offset BIGINT DEFAULT 0 NOT NULL,
	capture_frame_start BIGINT,
	capture_frame_count VARCHAR(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000' NOT NULL,
	capture_failure TEXT,
	validation_previous_entry_id VARCHAR,
	validation_previous_json_sha256 VARCHAR(64),
	primary_lineage_id VARCHAR,
	entity_counts_json TEXT DEFAULT '{}' NOT NULL,
	failure TEXT,
	terminal_entry_id VARCHAR,
	terminal_sequence BIGINT,
	terminal_json_sha256 VARCHAR(64),
	PRIMARY KEY (collection_id, journal_id),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_provenance_journals_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_upload_provenance_journals_capture_phase CHECK (capture_phase IN ('pending','extending','scanning','complete','deferred')),
	CONSTRAINT ck_upload_provenance_journals_capture_offset CHECK (capture_byte_offset >= 0 AND capture_byte_offset <= accepted_bytes),
	CONSTRAINT ck_upload_provenance_journals_capture_start CHECK (capture_frame_start IS NULL OR capture_frame_start >= 0 AND capture_frame_start < capture_byte_offset),
	CONSTRAINT ck_upload_provenance_journals_capture_source_bytes CHECK (capture_source_bytes IS NULL OR capture_source_bytes >= 0),
	CONSTRAINT ck_upload_provenance_journals_capture_version CHECK (length(capture_version) = 64 AND lower(capture_version) = capture_version AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(capture_version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_journals_capture_count CHECK (length(capture_frame_count) = 64 AND lower(capture_frame_count) = capture_frame_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(capture_frame_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_journals_accepted_bytes CHECK (accepted_bytes >= 0 AND accepted_bytes <= bytes),
	CONSTRAINT ck_upload_provenance_journals_next_chunk_ordinal CHECK (length(next_chunk_ordinal) = 64 AND lower(next_chunk_ordinal) = next_chunk_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(next_chunk_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_journals_validation_offset CHECK (validation_byte_offset >= 0 AND validation_byte_offset <= accepted_bytes),
	CONSTRAINT ck_upload_provenance_journals_validation_sequence CHECK (validation_sequence >= 0),
	CONSTRAINT ck_upload_provenance_journals_state CHECK (state IN ('accepting','generating','validating','sealed','failed')),
	CONSTRAINT ck_upload_provenance_journals_terminal_sequence CHECK (terminal_sequence IS NULL OR terminal_sequence >= 0),
	CONSTRAINT ck_upload_provenance_journals_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_upload_provenance_journals_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_35103bcbafcadf05 CHECK (capture_source_sha256 IS NULL OR length(capture_source_sha256) = 64 AND lower(capture_source_sha256) = capture_source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(capture_source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_164241c9bc3b84b3 CHECK (validation_previous_json_sha256 IS NULL OR length(validation_previous_json_sha256) = 64 AND lower(validation_previous_json_sha256) = validation_previous_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(validation_previous_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_079f7a2aeed5fb0d CHECK (terminal_json_sha256 IS NULL OR length(terminal_json_sha256) = 64 AND lower(terminal_json_sha256) = terminal_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_frames (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	directory_id VARCHAR NOT NULL,
	ordinal VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	json_bytes BIGINT NOT NULL,
	epoch_attempt_id VARCHAR,
	epoch_ordinal VARCHAR(64),
	epoch_entry_kind VARCHAR,
	epoch_json_sha256 VARCHAR(64),
	PRIMARY KEY (collection_id, journal_id, directory_id, ordinal),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_provenance_frames_ordinal CHECK (length(ordinal) = 64 AND lower(ordinal) = ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_frames_offset CHECK (byte_offset >= 0),
	CONSTRAINT ck_upload_provenance_frames_epoch CHECK (length(epoch_ordinal) = 64 AND lower(epoch_ordinal) = epoch_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_frames_epoch_binding CHECK (epoch_attempt_id IS NULL AND epoch_ordinal IS NULL AND epoch_entry_kind IS NULL AND epoch_json_sha256 IS NULL OR epoch_attempt_id IS NOT NULL AND epoch_ordinal IS NOT NULL AND epoch_json_sha256 IS NOT NULL AND epoch_entry_kind IS NOT NULL AND epoch_entry_kind IN ('journal_init','assertion','correction','checkpoint')),
	CONSTRAINT ck_upload_provenance_frames_json_bytes CHECK (json_bytes >= 0 AND json_bytes <= 8388608),
	CONSTRAINT ck_collection_upload_provenance_frames_epoch_json_sha256_hex CHECK (epoch_json_sha256 IS NULL OR length(epoch_json_sha256) = 64 AND lower(epoch_json_sha256) = epoch_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_upload_provenance_journals_validation ON collection_upload_provenance_journals (state, collection_id, journal_id)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_structure (
	collection_id BIGINT NOT NULL,
	object_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	relative_path VARCHAR NOT NULL,
	content BYTEA NOT NULL,
	receipt_json TEXT,
	PRIMARY KEY (collection_id, object_id),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT uq_upload_provenance_structure_path UNIQUE (collection_id, relative_path),
	CONSTRAINT ck_upload_structure_kind CHECK (kind IN ('history','record-page','source-proof')),
	CONSTRAINT ck_upload_structure_bytes CHECK (length(content) > 0 AND length(content) <= 4194304)
)
    """.strip(),
    """
CREATE INDEX ix_upload_structure_publication ON collection_upload_provenance_structure (collection_id, object_id) WHERE (receipt_json IS NULL)
    """.strip(),
    """
CREATE TABLE collection_upload_tag_node_references (
	collection_id BIGINT NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, node_digest),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	FOREIGN KEY(node_digest) REFERENCES collection_tag_nodes (digest) ON DELETE RESTRICT,
	CONSTRAINT ck_collection_upload_tag_node_references_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_tag_node_references_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_upload_tag_node_references_digest ON collection_upload_tag_node_references (node_digest, collection_id)
    """.strip(),
    """
CREATE TABLE collection_upload_tag_publication_frontier (
	collection_id BIGINT NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	expanded BOOLEAN DEFAULT false NOT NULL,
	published BOOLEAN DEFAULT false NOT NULL,
	object_path VARCHAR,
	provider_revision VARCHAR,
	stored_bytes BIGINT,
	stored_sha256 VARCHAR(64),
	published_at VARCHAR,
	PRIMARY KEY (collection_id, node_digest),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_upload_tag_frontier_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_tag_frontier_receipt CHECK (published = false AND object_path IS NULL AND stored_bytes IS NULL AND stored_sha256 IS NULL AND published_at IS NULL OR published = true AND object_path IS NOT NULL AND stored_bytes > 0 AND stored_sha256 IS NOT NULL AND published_at IS NOT NULL),
	CONSTRAINT ck_sha256_a9a6767f54e4c1ef CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_6acac9b414fb5e15 CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_upload_tag_frontier_receipts ON collection_upload_tag_publication_frontier (collection_id, node_digest) WHERE published IS true
    """.strip(),
    """
CREATE INDEX ix_upload_tag_frontier_expand_pending ON collection_upload_tag_publication_frontier (collection_id, node_digest) WHERE expanded IS false
    """.strip(),
    """
CREATE INDEX ix_upload_tag_frontier_publish_pending ON collection_upload_tag_publication_frontier (collection_id, node_digest) WHERE published IS false
    """.strip(),
    """
CREATE TABLE collection_upload_tags (
	collection_id BIGINT NOT NULL,
	tag_sha256 VARCHAR(64) NOT NULL,
	tag TEXT NOT NULL,
	added_at VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, tag_sha256),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_upload_tags_bytes CHECK (octet_length(tag) > 0 AND octet_length(tag) <= 65536),
	CONSTRAINT ck_collection_upload_tags_sha256 CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT uq_collection_upload_tags_value UNIQUE (collection_id, tag),
	CONSTRAINT ck_collection_upload_tags_tag_sha256_hex CHECK (length(tag_sha256) = 64 AND lower(tag_sha256) = tag_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE retrieval_cache_accounting_reconciliations (
	cache_store VARCHAR NOT NULL,
	generation BIGINT NOT NULL,
	after_source_store VARCHAR,
	after_collection_id BIGINT,
	after_object_id VARCHAR,
	accumulated_bytes BIGINT DEFAULT 0 NOT NULL,
	started_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (cache_store),
	FOREIGN KEY(cache_store) REFERENCES retrieval_cache_store_accounting (cache_store) ON DELETE CASCADE,
	CONSTRAINT ck_cache_accounting_reconciliations_generation CHECK (generation >= 0),
	CONSTRAINT ck_cache_accounting_reconciliations_bytes CHECK (accumulated_bytes >= 0)
)
    """.strip(),
    """
CREATE TABLE retrieval_cache_population_claims (
	owner VARCHAR NOT NULL,
	source_store VARCHAR NOT NULL,
	collection_id BIGINT NOT NULL,
	object_id VARCHAR NOT NULL,
	created_at VARCHAR NOT NULL,
	PRIMARY KEY (owner, source_store, collection_id, object_id),
	FOREIGN KEY(source_store, collection_id, object_id) REFERENCES retrieval_cache_populations (source_store, collection_id, object_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_population_claims_object ON retrieval_cache_population_claims (source_store, collection_id, object_id, owner)
    """.strip(),
    """
CREATE TABLE retrieval_plan_artifacts (
	plan_id VARCHAR NOT NULL,
	artifact_order INTEGER NOT NULL,
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	requires_restore BOOLEAN NOT NULL,
	PRIMARY KEY (plan_id, artifact_order),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(plan_id) REFERENCES retrieval_plans (id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_artifacts (collection_id, artifact_id),
	UNIQUE (plan_id, collection_id, artifact_id),
	CONSTRAINT ck_retrieval_plan_artifacts_order CHECK (artifact_order >= 0),
	CONSTRAINT ck_retrieval_plan_artifacts_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_retrieval_plan_artifacts_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_retrieval_plan_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_artifacts_collection ON retrieval_plan_artifacts (collection_id, plan_id)
    """.strip(),
    """
CREATE TABLE archive_copy_object_uploads (
	collection_id BIGINT NOT NULL,
	destination_store VARCHAR NOT NULL,
	object_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	object_path VARCHAR NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	sha256 VARCHAR(64),
	write_token VARCHAR,
	expected_stored_bytes BIGINT,
	uploaded_bytes BIGINT NOT NULL,
	uploaded_segments BIGINT NOT NULL,
	total_segments BIGINT NOT NULL,
	PRIMARY KEY (collection_id, destination_store, object_id),
	FOREIGN KEY(collection_id, destination_store) REFERENCES archive_copy_jobs (collection_id, destination_store) ON DELETE CASCADE,
	CONSTRAINT ck_archive_copy_uploads_plaintext CHECK (plaintext_bytes >= 0),
	CONSTRAINT ck_archive_copy_uploads_uploaded_bytes CHECK (uploaded_bytes >= 0),
	CONSTRAINT ck_archive_copy_uploads_uploaded_segments CHECK (uploaded_segments >= 0),
	CONSTRAINT ck_archive_copy_uploads_total_segments CHECK (total_segments >= 0),
	CONSTRAINT ck_archive_copy_uploads_segment_progress CHECK (uploaded_segments <= total_segments),
	CONSTRAINT ck_archive_copy_object_uploads_sha256_hex CHECK (sha256 IS NULL OR length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_archive_artifact_objects (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	sequence BIGINT NOT NULL,
	object_id VARCHAR NOT NULL,
	artifact_offset BIGINT NOT NULL,
	object_offset BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	member VARCHAR,
	PRIMARY KEY (collection_id, store, artifact_id, sequence),
	FOREIGN KEY(collection_id, store, object_id) REFERENCES collection_archive_objects (collection_id, store, object_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_archive_artifact_objects_sequence CHECK (sequence >= 0),
	CONSTRAINT ck_archive_artifact_objects_offset CHECK (artifact_offset >= 0),
	CONSTRAINT ck_archive_artifact_objects_object_offset CHECK (object_offset >= 0),
	CONSTRAINT ck_archive_artifact_objects_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_collection_archive_artifact_objects_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX idx_collection_archive_artifact_objects_object ON collection_archive_artifact_objects (collection_id, store, object_id)
    """.strip(),
    """
CREATE TABLE collection_processing_capability_artifacts (
	capability_id VARCHAR(32) NOT NULL,
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR NOT NULL,
	artifact_order BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (capability_id, collection_id, artifact_id),
	CONSTRAINT ck_capability_artifacts_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_capability_artifacts_order CHECK (artifact_order >= 0),
	CONSTRAINT ck_capability_artifacts_sha256 CHECK (length(sha256) = 64),
	FOREIGN KEY(capability_id) REFERENCES collection_processing_capabilities (id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_processing_capability_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_capability_artifacts_collection ON collection_processing_capability_artifacts (collection_id, artifact_id, capability_id)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_collection_processing_capability_artifacts_order ON collection_processing_capability_artifacts (capability_id, artifact_order)
    """.strip(),
    """
CREATE TABLE collection_processing_claim_artifacts (
	claim_id VARCHAR(64) NOT NULL,
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR NOT NULL,
	artifact_order BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (claim_id, collection_id, artifact_id),
	FOREIGN KEY(claim_id, collection_id) REFERENCES collection_processing_claim_inputs (claim_id, collection_id) ON DELETE CASCADE,
	CONSTRAINT ck_processing_claim_artifacts_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_processing_claim_artifacts_order CHECK (artifact_order >= 0),
	CONSTRAINT ck_processing_claim_artifacts_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_processing_claim_artifacts_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_claim_artifacts_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_processing_claim_artifacts_collection ON collection_processing_claim_artifacts (collection_id, artifact_id, claim_id)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_collection_processing_claim_artifacts_order ON collection_processing_claim_artifacts (claim_id, artifact_order)
    """.strip(),
    """
CREATE TABLE collection_processing_consideration_subjects (
	claim_id VARCHAR(64) NOT NULL,
	evidence_sha256 VARCHAR(64) NOT NULL,
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR NOT NULL,
	bytes BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (claim_id, evidence_sha256, collection_id, artifact_id),
	FOREIGN KEY(claim_id, evidence_sha256) REFERENCES collection_processing_consideration_evidence (claim_id, sha256) ON DELETE CASCADE,
	CONSTRAINT ck_processing_consideration_subject_bytes CHECK (bytes >= 0),
	CONSTRAINT ck_processing_consideration_subject_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_processing_consideration_subjects_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_d466a5fbcfa1bb32 CHECK (length(evidence_sha256) = 64 AND lower(evidence_sha256) = evidence_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(evidence_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_processing_consideration_subjects_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_entries (
	build_id VARCHAR(36) NOT NULL,
	journal_id VARCHAR(45) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	sequence BIGINT NOT NULL,
	entry_id VARCHAR(45) NOT NULL,
	json_sha256 VARCHAR(64) NOT NULL,
	entry_kind VARCHAR NOT NULL,
	PRIMARY KEY (build_id, journal_id, prefix_sha256, sequence),
	FOREIGN KEY(build_id, journal_id, prefix_sha256) REFERENCES collection_provenance_index_snapshots (build_id, journal_id, prefix_sha256) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_entry_sequence CHECK (sequence >= 0),
	CONSTRAINT ck_collection_provenance_index_entries_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_entries_json_sha256_hex CHECK (length(json_sha256) = 64 AND lower(json_sha256) = json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_entries_identity ON collection_provenance_index_entries (build_id, entry_id)
    """.strip(),
    """
CREATE TABLE collection_tag_node_gc (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	incarnation_id VARCHAR(36) NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	expected_head_identity VARCHAR(64) NOT NULL,
	object_path VARCHAR NOT NULL,
	provider_revision VARCHAR,
	state VARCHAR NOT NULL,
	next_attempt_at VARCHAR NOT NULL,
	failure TEXT,
	PRIMARY KEY (collection_id, store, node_digest),
	FOREIGN KEY(incarnation_id, store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, store, node_digest) REFERENCES collection_tag_published_nodes (collection_id, store, node_digest) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_node_gc_digest CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_gc_head CHECK (length(expected_head_identity) = 64 AND lower(expected_head_identity) = expected_head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(expected_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_node_gc_state CHECK (state IN ('pending','deleting','retry_wait')),
	CONSTRAINT ck_collection_tag_node_gc_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_node_gc_expected_head_identity_hex CHECK (length(expected_head_identity) = 64 AND lower(expected_head_identity) = expected_head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(expected_head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_node_gc_due ON collection_tag_node_gc (state, next_attempt_at, collection_id, store, node_digest)
    """.strip(),
    """
CREATE TABLE collection_tag_publication_frontier (
	collection_id BIGINT NOT NULL,
	store VARCHAR NOT NULL,
	head_identity VARCHAR(64) NOT NULL,
	node_digest VARCHAR(64) NOT NULL,
	expanded BOOLEAN DEFAULT false NOT NULL,
	published BOOLEAN DEFAULT false NOT NULL,
	PRIMARY KEY (collection_id, store, head_identity, node_digest),
	FOREIGN KEY(collection_id, store) REFERENCES collection_tag_publications (collection_id, store) ON DELETE CASCADE,
	CONSTRAINT ck_collection_tag_publication_frontier_head CHECK (length(head_identity) = 64 AND lower(head_identity) = head_identity AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publication_frontier_node CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_tag_publication_frontier_head_identity_hex CHECK (length(head_identity) = 64 AND lower(head_identity) = head_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(head_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_tag_publication_frontier_node_digest_hex CHECK (length(node_digest) = 64 AND lower(node_digest) = node_digest AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(node_digest, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_publication_frontier_head ON collection_tag_publication_frontier (head_identity, expanded, collection_id, store)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_publication_frontier_node ON collection_tag_publication_frontier (node_digest)
    """.strip(),
    """
CREATE INDEX ix_collection_tag_publication_frontier_work ON collection_tag_publication_frontier (collection_id, store, head_identity, published, expanded, node_digest)
    """.strip(),
    """
CREATE TABLE collection_upload_artifact_materialization_decisions (
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	hint_json TEXT,
	allow_missing_materialization_hint BOOLEAN NOT NULL,
	PRIMARY KEY (collection_id, artifact_id),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_artifact_materialization_decision_choice CHECK (hint_json IS NULL AND allow_missing_materialization_hint OR hint_json IS NOT NULL AND NOT allow_missing_materialization_hint),
	CONSTRAINT ck_sha256_fb5e4ae93fbc40f2 CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_upload_artifact_provenance_bindings (
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	journal_id VARCHAR NOT NULL,
	through_entry_id VARCHAR NOT NULL,
	through_sequence BIGINT NOT NULL,
	through_json_sha256 VARCHAR(64) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	prefix_bytes BIGINT NOT NULL,
	delivery_association_id VARCHAR NOT NULL,
	completion_output_id VARCHAR,
	history_imports_ref_json TEXT,
	PRIMARY KEY (collection_id, artifact_id),
	CONSTRAINT uq_upload_completion_output UNIQUE (collection_id, completion_output_id),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_artifact_provenance_anchor_extent CHECK (through_sequence >= 0 AND prefix_bytes > 0),
	CONSTRAINT ck_upload_artifact_provenance_hashes CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0 AND length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_sha256_6692855b38445992 CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_2886f44bcd161a5d CHECK (length(through_json_sha256) = 64 AND lower(through_json_sha256) = through_json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(through_json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_5fdbd728eab0df69 CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_upload_artifact_provenance_journal ON collection_upload_artifact_provenance_bindings (collection_id, journal_id)
    """.strip(),
    """
CREATE TABLE collection_upload_artifact_volumes (
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	object_id VARCHAR NOT NULL,
	registration_id VARCHAR(64),
	PRIMARY KEY (collection_id, artifact_id, object_id),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, object_id) REFERENCES collection_archive_object_uploads (collection_id, object_id) ON DELETE CASCADE,
	CONSTRAINT ck_collection_upload_artifact_volumes_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_artifact_volumes_registration_id_hex CHECK (registration_id IS NULL OR length(registration_id) = 64 AND lower(registration_id) = registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_upload_coverage_registration CHECK (length(registration_id) = 64 AND lower(registration_id) = registration_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0)
)
    """.strip(),
    """
CREATE INDEX ix_upload_coverage_registration ON collection_upload_artifact_volumes (collection_id, registration_id, artifact_id, object_id)
    """.strip(),
    """
CREATE INDEX ix_collection_upload_artifact_volumes_object ON collection_upload_artifact_volumes (collection_id, object_id, artifact_id)
    """.strip(),
    """
CREATE TABLE collection_upload_member_histories (
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	history_sha256 VARCHAR(64) NOT NULL,
	history_bytes BIGINT NOT NULL,
	binding_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, artifact_id),
	FOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_history_bytes CHECK (history_bytes > 0 AND history_bytes <= 65536),
	CONSTRAINT ck_upload_history_sha256 CHECK (length(history_sha256) = 64 AND lower(history_sha256) = history_sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(history_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_member_histories_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_member_histories_history_sha256_hex CHECK (length(history_sha256) = 64 AND lower(history_sha256) = history_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(history_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_custody_objects (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	byte_offset BIGINT NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	plaintext_sha256 VARCHAR(64) NOT NULL,
	relative_path VARCHAR NOT NULL,
	receipt_json TEXT NOT NULL,
	PRIMARY KEY (collection_id, journal_id, byte_offset, plaintext_sha256),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_custody_segment_extent CHECK (byte_offset >= 0 AND plaintext_bytes > 0 AND plaintext_bytes <= 8388608),
	CONSTRAINT ck_sha256_f6120500945d5d90 CHECK (length(plaintext_sha256) = 64 AND lower(plaintext_sha256) = plaintext_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plaintext_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_custody_objects_path ON collection_upload_provenance_custody_objects (collection_id, relative_path)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_journal_chunks (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	ordinal VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	content BYTEA NOT NULL,
	PRIMARY KEY (collection_id, journal_id, ordinal),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_provenance_journal_chunks_ordinal CHECK (length(ordinal) = 64 AND lower(ordinal) = ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_provenance_journal_chunks_offset CHECK (byte_offset >= 0),
	CONSTRAINT ck_upload_provenance_journal_chunks_content CHECK (length(content) > 0)
)
    """.strip(),
    """
CREATE UNIQUE INDEX ux_upload_provenance_journal_chunk_offsets ON collection_upload_provenance_journal_chunks (collection_id, journal_id, byte_offset)
    """.strip(),
    """
CREATE TABLE collection_upload_raw_part_digests (
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	part_number BIGINT NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, artifact_id, part_number),
	FOREIGN KEY(collection_id, artifact_id) REFERENCES collection_upload_artifacts (collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_raw_part_digest_number CHECK (part_number >= 0),
	CONSTRAINT ck_upload_raw_part_digest_sha256 CHECK (length(sha256) = 64),
	CONSTRAINT ck_collection_upload_raw_part_digests_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_upload_raw_part_digests_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE retrieval_cache_objects (
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	collection_id BIGINT NOT NULL,
	object_id VARCHAR NOT NULL,
	cache_store VARCHAR NOT NULL,
	cache_incarnation_id VARCHAR(36) NOT NULL,
	object_path VARCHAR NOT NULL,
	revision VARCHAR,
	stored_bytes BIGINT NOT NULL,
	stored_sha256 VARCHAR(64),
	cached_at VARCHAR NOT NULL,
	verified_at VARCHAR NOT NULL,
	state VARCHAR NOT NULL,
	search_text VARCHAR GENERATED ALWAYS AS (lower(source_store || ' ' || cache_store || ' ' || object_id)) STORED NOT NULL,
	PRIMARY KEY (source_store, collection_id, object_id),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(collection_id, source_store, object_id) REFERENCES collection_archive_objects (collection_id, store, object_id) ON DELETE RESTRICT,
	CONSTRAINT ck_retrieval_cache_objects_bytes CHECK (stored_bytes >= 0),
	CONSTRAINT ck_retrieval_cache_objects_sha256 CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64),
	CONSTRAINT ck_retrieval_cache_objects_state CHECK (state IN ('ready','delete_pending','deleting')),
	CONSTRAINT ck_retrieval_cache_objects_stored_sha256_hex CHECK (stored_sha256 IS NULL OR length(stored_sha256) = 64 AND lower(stored_sha256) = stored_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stored_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_bytes ON retrieval_cache_objects (stored_bytes, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_cached ON retrieval_cache_objects (cached_at, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_cleanup ON retrieval_cache_objects (state, cached_at)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_collection ON retrieval_cache_objects (collection_id, source_store, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_object ON retrieval_cache_objects (object_id, collection_id, source_store)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_search_trgm ON retrieval_cache_objects USING gin (search_text gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_store_cleanup ON retrieval_cache_objects (cache_store, state, cached_at, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_objects_verified ON retrieval_cache_objects (verified_at, collection_id, source_store, object_id)
    """.strip(),
    """
CREATE TABLE retrieval_plan_objects (
	plan_id VARCHAR NOT NULL,
	object_order VARCHAR(64) NOT NULL,
	collection_id BIGINT NOT NULL,
	source_store VARCHAR NOT NULL,
	source_incarnation_id VARCHAR(36) NOT NULL,
	object_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	plaintext_bytes BIGINT NOT NULL,
	stored_bytes BIGINT NOT NULL,
	sha256 VARCHAR(64),
	read_mode VARCHAR NOT NULL,
	cache_store VARCHAR,
	cache_incarnation_id VARCHAR(36),
	cache_source_store VARCHAR,
	cache_source_incarnation_id VARCHAR(36),
	retrieval_bytes VARCHAR(64) NOT NULL,
	PRIMARY KEY (plan_id, object_order),
	FOREIGN KEY(source_incarnation_id, source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(cache_source_incarnation_id, cache_source_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(plan_id) REFERENCES retrieval_plans (id) ON DELETE CASCADE,
	FOREIGN KEY(collection_id, source_store, object_id) REFERENCES collection_archive_objects (collection_id, store, object_id),
	UNIQUE (plan_id, collection_id, source_store, object_id),
	CONSTRAINT ck_retrieval_plan_objects_kind CHECK (kind IN ('pack','segment')),
	CONSTRAINT ck_retrieval_plan_objects_read_mode CHECK (read_mode IN ('immediate','restore_required','cache')),
	CONSTRAINT ck_retrieval_plan_objects_plaintext CHECK (plaintext_bytes >= 0),
	CONSTRAINT ck_retrieval_plan_objects_stored CHECK (stored_bytes > 0),
	CONSTRAINT ck_retrieval_plan_objects_cache_identity CHECK (read_mode = 'cache' AND cache_store IS NOT NULL AND cache_incarnation_id IS NOT NULL AND cache_source_store IS NOT NULL AND cache_source_incarnation_id IS NOT NULL OR read_mode <> 'cache' AND cache_store IS NULL AND cache_incarnation_id IS NULL AND cache_source_store IS NULL AND cache_source_incarnation_id IS NULL),
	CONSTRAINT ck_retrieval_plan_objects_sha256_hex CHECK (sha256 IS NULL OR length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_objects_cache_source ON retrieval_plan_objects (collection_id, cache_source_store, plan_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_objects_object ON retrieval_plan_objects (collection_id, object_id, plan_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_objects_copy ON retrieval_plan_objects (collection_id, source_store, plan_id)
    """.strip(),
    """
CREATE TABLE collection_processing_dispositions (
	claim_id VARCHAR(64) NOT NULL,
	collection_id BIGINT NOT NULL,
	artifact_id VARCHAR NOT NULL,
	disposition_order BIGINT,
	status VARCHAR NOT NULL,
	reason_code VARCHAR,
	reason_message TEXT,
	effect_receipt_sha256 VARCHAR(64),
	discard_approval_json TEXT,
	retain_required BOOLEAN NOT NULL,
	PRIMARY KEY (claim_id, collection_id, artifact_id),
	FOREIGN KEY(claim_id, collection_id, artifact_id) REFERENCES collection_processing_claim_artifacts (claim_id, collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_processing_dispositions_status CHECK (status IN ('transformed','preserved','effect-applied','not-carried-forward','omitted','rejected')),
	CONSTRAINT ck_processing_dispositions_effect_receipt_required CHECK (status <> 'effect-applied' OR effect_receipt_sha256 IS NOT NULL),
	CONSTRAINT ck_processing_dispositions_effect_receipt_forbidden CHECK (status = 'effect-applied' OR effect_receipt_sha256 IS NULL),
	CONSTRAINT ck_processing_dispositions_discard_approval_status CHECK (discard_approval_json IS NULL OR status = 'not-carried-forward'),
	CONSTRAINT ck_processing_dispositions_discard_approval_retention CHECK (discard_approval_json IS NULL OR NOT retain_required),
	CONSTRAINT ck_processing_dispositions_order_nonnegative CHECK (disposition_order IS NULL OR disposition_order >= 0),
	CONSTRAINT ck_collection_processing_dispositions_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_0361d4857d1ebd6b CHECK (effect_receipt_sha256 IS NULL OR length(effect_receipt_sha256) = 64 AND lower(effect_receipt_sha256) = effect_receipt_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(effect_receipt_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_processing_dispositions_order ON collection_processing_dispositions (claim_id, disposition_order)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_assertions (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	journal_id VARCHAR(45) NOT NULL,
	prefix_sha256 VARCHAR(64) NOT NULL,
	sequence BIGINT NOT NULL,
	entry_id VARCHAR(45) NOT NULL,
	assertion_id VARCHAR(45) NOT NULL,
	referent_id VARCHAR(45) NOT NULL,
	kind VARCHAR(160) NOT NULL,
	assertion_state VARCHAR NOT NULL,
	assertion_sha256 VARCHAR(64) NOT NULL,
	canonical_json BYTEA NOT NULL,
	PRIMARY KEY (build_id, row_key),
	FOREIGN KEY(build_id, journal_id, prefix_sha256, sequence) REFERENCES collection_provenance_index_entries (build_id, journal_id, prefix_sha256, sequence) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_assertion_state CHECK (assertion_state IN ('effective','retracted')),
	CONSTRAINT ck_collection_provenance_index_assertions_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_assertions_prefix_sha256_hex CHECK (length(prefix_sha256) = 64 AND lower(prefix_sha256) = prefix_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(prefix_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_a8279d5d6a0dd0a0 CHECK (length(assertion_sha256) = 64 AND lower(assertion_sha256) = assertion_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(assertion_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_assertion_identity ON collection_provenance_index_assertions (build_id, assertion_id)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_assertion_kind ON collection_provenance_index_assertions (build_id, kind, assertion_state, row_key)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_assertion_referent ON collection_provenance_index_assertions (build_id, referent_id)
    """.strip(),
    """
CREATE TABLE retrieval_cache_leases (
	owner VARCHAR NOT NULL,
	source_store VARCHAR NOT NULL,
	collection_id BIGINT NOT NULL,
	object_id VARCHAR NOT NULL,
	expires_at VARCHAR NOT NULL,
	PRIMARY KEY (owner, source_store, collection_id, object_id),
	FOREIGN KEY(source_store, collection_id, object_id) REFERENCES retrieval_cache_objects (source_store, collection_id, object_id) ON DELETE CASCADE
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_leases_expiry ON retrieval_cache_leases (expires_at, owner)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_leases_object_expiry ON retrieval_cache_leases (source_store, collection_id, object_id, expires_at, owner)
    """.strip(),
    """
CREATE TABLE retrieval_job_object_progress (
	job_id VARCHAR NOT NULL,
	object_order VARCHAR(64) NOT NULL,
	plan_id VARCHAR NOT NULL,
	state VARCHAR NOT NULL,
	prepare_requested_at VARCHAR,
	next_poll_at VARCHAR NOT NULL,
	cache_store VARCHAR,
	cache_incarnation_id VARCHAR(36),
	PRIMARY KEY (job_id, object_order),
	FOREIGN KEY(cache_incarnation_id, cache_store) REFERENCES storage_incarnations (id, name),
	FOREIGN KEY(job_id, plan_id) REFERENCES retrieval_jobs (id, plan_id) ON DELETE CASCADE,
	FOREIGN KEY(plan_id, object_order) REFERENCES retrieval_plan_objects (plan_id, object_order),
	CONSTRAINT ck_retrieval_job_object_progress_state CHECK (state IN ('preparing','requested','ready'))
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_job_object_progress_due ON retrieval_job_object_progress (state, next_poll_at, job_id)
    """.strip(),
    """
CREATE TABLE retrieval_plan_placements (
	plan_id VARCHAR NOT NULL,
	artifact_order INTEGER NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	object_order VARCHAR(64) NOT NULL,
	artifact_offset BIGINT NOT NULL,
	object_offset BIGINT NOT NULL,
	bytes BIGINT NOT NULL,
	member VARCHAR,
	PRIMARY KEY (plan_id, artifact_order, sequence),
	FOREIGN KEY(plan_id, artifact_order) REFERENCES retrieval_plan_artifacts (plan_id, artifact_order) ON DELETE CASCADE,
	FOREIGN KEY(plan_id, object_order) REFERENCES retrieval_plan_objects (plan_id, object_order),
	CONSTRAINT ck_retrieval_plan_placements_artifact_offset CHECK (artifact_offset >= 0),
	CONSTRAINT ck_retrieval_plan_placements_object_offset CHECK (object_offset >= 0),
	CONSTRAINT ck_retrieval_plan_placements_bytes CHECK (bytes >= 0)
)
    """.strip(),
    """
CREATE INDEX ix_retrieval_plan_placements_object ON retrieval_plan_placements (plan_id, object_order)
    """.strip(),
    """
CREATE TABLE collection_processing_disposition_outputs (
	claim_id VARCHAR(64) NOT NULL,
	output_artifact_id VARCHAR NOT NULL,
	input_collection_id BIGINT NOT NULL,
	input_artifact_id VARCHAR NOT NULL,
	output_order BIGINT,
	PRIMARY KEY (claim_id, output_artifact_id, input_collection_id, input_artifact_id),
	FOREIGN KEY(claim_id, input_collection_id, input_artifact_id) REFERENCES collection_processing_dispositions (claim_id, collection_id, artifact_id) ON DELETE CASCADE,
	CONSTRAINT ck_processing_disposition_outputs_order_nonnegative CHECK (output_order IS NULL OR output_order >= 0),
	CONSTRAINT ck_collection_processing_disposition_outputs_claim_id_hex CHECK (length(claim_id) = 64 AND lower(claim_id) = claim_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(claim_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE UNIQUE INDEX ix_processing_disposition_outputs_order ON collection_processing_disposition_outputs (claim_id, output_order)
    """.strip(),
    """
CREATE INDEX ix_processing_disposition_outputs_source ON collection_processing_disposition_outputs (claim_id, input_collection_id, input_artifact_id, output_artifact_id)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_edges (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	ordinal INTEGER NOT NULL,
	role VARCHAR(80) NOT NULL,
	target_id VARCHAR(45) NOT NULL,
	target_type VARCHAR(80) NOT NULL,
	target_scope VARCHAR(16) NOT NULL,
	exact_foreign_reference_json BYTEA,
	PRIMARY KEY (build_id, row_key, ordinal),
	FOREIGN KEY(build_id, row_key) REFERENCES collection_provenance_index_assertions (build_id, row_key) ON DELETE CASCADE,
	CONSTRAINT ck_collection_provenance_index_edges_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_edge_target ON collection_provenance_index_edges (build_id, target_id, role)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_memberships (
	build_id VARCHAR(36) NOT NULL,
	artifact_id VARCHAR(64) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	scope VARCHAR(24) NOT NULL,
	PRIMARY KEY (build_id, artifact_id, row_key, scope),
	FOREIGN KEY(build_id, artifact_id) REFERENCES collection_provenance_index_members (build_id, artifact_id) ON DELETE CASCADE,
	FOREIGN KEY(build_id, row_key) REFERENCES collection_provenance_index_assertions (build_id, row_key) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_membership_scope CHECK (scope IN ('member','input-history','collection','recorded-history')),
	CONSTRAINT ck_collection_provenance_index_memberships_artifact_id_hex CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_memberships_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_membership_row ON collection_provenance_index_memberships (build_id, row_key, scope)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_profiles (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	pointer VARCHAR(4096) NOT NULL,
	contract_id VARCHAR(1024) NOT NULL,
	contract_sha256 VARCHAR(64) NOT NULL,
	schema_id VARCHAR(1024) NOT NULL,
	PRIMARY KEY (build_id, row_key, pointer),
	FOREIGN KEY(build_id, row_key) REFERENCES collection_provenance_index_assertions (build_id, row_key) ON DELETE CASCADE,
	CONSTRAINT ck_collection_provenance_index_profiles_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_provenance_index_profiles_contract_sha256_hex CHECK (length(contract_sha256) = 64 AND lower(contract_sha256) = contract_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(contract_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_profile_pin ON collection_provenance_index_profiles (build_id, contract_sha256, schema_id, row_key)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_values (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	ordinal INTEGER NOT NULL,
	pointer VARCHAR(4096) NOT NULL,
	representation VARCHAR(32) NOT NULL,
	scalar_type VARCHAR(16) NOT NULL,
	source_value_sha256 VARCHAR(64) NOT NULL,
	exact_json BYTEA NOT NULL,
	text_value TEXT,
	folded_text TEXT,
	PRIMARY KEY (build_id, row_key, ordinal),
	FOREIGN KEY(build_id, row_key) REFERENCES collection_provenance_index_assertions (build_id, row_key) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_value_ordinal CHECK (ordinal >= 0),
	CONSTRAINT ck_provenance_index_value_representation CHECK (representation IN ('json-scalar','declared-text','byte-escape','exact-bytes')),
	CONSTRAINT ck_provenance_index_value_type CHECK (scalar_type IN ('string','integer','boolean','null')),
	CONSTRAINT ck_collection_provenance_index_values_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_779c8bf1303b33c1 CHECK (length(source_value_sha256) = 64 AND lower(source_value_sha256) = source_value_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_value_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_value_pointer ON collection_provenance_index_values (build_id, pointer, representation)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_value_type ON collection_provenance_index_values (build_id, scalar_type, source_value_sha256)
    """.strip(),
    """
CREATE TABLE collection_provenance_index_text_chunks (
	build_id VARCHAR(36) NOT NULL,
	row_key VARCHAR(64) NOT NULL,
	value_ordinal INTEGER NOT NULL,
	chunk_ordinal INTEGER NOT NULL,
	codepoint_offset BIGINT NOT NULL,
	text_chunk TEXT NOT NULL,
	folded_chunk TEXT NOT NULL,
	PRIMARY KEY (build_id, row_key, value_ordinal, chunk_ordinal),
	FOREIGN KEY(build_id, row_key, value_ordinal) REFERENCES collection_provenance_index_values (build_id, row_key, ordinal) ON DELETE CASCADE,
	CONSTRAINT ck_provenance_index_text_ordinal CHECK (chunk_ordinal >= 0),
	CONSTRAINT ck_provenance_index_text_offset CHECK (codepoint_offset >= 0),
	CONSTRAINT ck_collection_provenance_index_text_chunks_row_key_hex CHECK (length(row_key) = 64 AND lower(row_key) = row_key AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(row_key, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_folded_trgm ON collection_provenance_index_text_chunks USING gin (folded_chunk gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_provenance_index_text_trgm ON collection_provenance_index_text_chunks USING gin (text_chunk gin_trgm_ops)
    """.strip(),
    """
CREATE INDEX ix_collection_artifacts_bytes ON collection_artifacts (bytes, collection_id, artifact_id)
""",
    """
CREATE INDEX ix_collection_artifacts_id ON collection_artifacts (artifact_id, collection_id)
""",
    """
CREATE INDEX ix_collection_artifacts_id_trgm ON collection_artifacts USING gin (artifact_id gin_trgm_ops)
""",
    """
CREATE INDEX ix_collection_artifacts_sha_trgm ON collection_artifacts USING gin (sha256 gin_trgm_ops)
""",
    "CREATE TABLE cache_population_begins (\n\tid VARCHAR(64) NOT NULL,\n\tcollection_id BIGINT NOT NULL,\n\tsource_store VARCHAR NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tpopulation_generation VARCHAR(64) NOT NULL,\n\tcache_store VARCHAR NOT NULL,\n\tcache_incarnation_id VARCHAR(36) NOT NULL,\n\tcompletion_call_id VARCHAR(64),\n\texecutor_id VARCHAR(64) NOT NULL,\n\tdispatch_sha256 VARCHAR(64) NOT NULL,\n\trequest_sha256 VARCHAR(64) NOT NULL,\n\trequest_json TEXT NOT NULL,\n\tstate VARCHAR NOT NULL,\n\tunresolved BOOLEAN NOT NULL,\n\tcontrol_bytes BIGINT NOT NULL,\n\tresult_capacity_bytes BIGINT NOT NULL,\n\tcleanup_capacity_bytes BIGINT NOT NULL,\n\tobservation_json TEXT,\n\tresult_json TEXT,\n\tPRIMARY KEY (id),\n\tCONSTRAINT uq_cache_population_begins_generation UNIQUE (population_generation),\n\tCONSTRAINT ck_cache_population_begins_state CHECK (state IN ('armed','uncertain','settled')),\n\tCONSTRAINT ck_cache_population_begins_capacity CHECK (control_bytes > 0 AND result_capacity_bytes > 0 AND cleanup_capacity_bytes > 0),\n\tCONSTRAINT ck_cache_population_begins_outcome CHECK (state = 'settled' AND unresolved IS false AND result_json IS NOT NULL OR state IN ('armed','uncertain') AND unresolved IS true AND result_json IS NULL),\n\tCONSTRAINT ck_cache_population_begins_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_population_generation_hex CHECK (length(population_generation) = 64 AND lower(population_generation) = population_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(population_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_completion_call_id_hex CHECK (completion_call_id IS NULL OR length(completion_call_id) = 64 AND lower(completion_call_id) = completion_call_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(completion_call_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_executor_id_hex CHECK (length(executor_id) = 64 AND lower(executor_id) = executor_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(executor_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_dispatch_sha256_hex CHECK (length(dispatch_sha256) = 64 AND lower(dispatch_sha256) = dispatch_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dispatch_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_begins_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)".strip(),
    """
CREATE INDEX ix_cache_population_begins_capacity ON cache_population_begins (collection_id, id)
    """.strip(),
    """
CREATE INDEX ix_cache_population_begins_object ON cache_population_begins (source_store, collection_id, object_id)
    """.strip(),
    """
CREATE INDEX ix_cache_population_begins_pending ON cache_population_begins (collection_id, unresolved, id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_populations_reap ON retrieval_cache_populations (begin_call_id, updated_at, source_store, collection_id, object_id)
    """.strip(),
    """
CREATE INDEX ix_retrieval_cache_populations_source_reap ON retrieval_cache_populations (begin_call_id, source_store, collection_id, object_id)
    """.strip(),
    """
CREATE INDEX ix_upload_members_custody_history ON collection_upload_artifacts (collection_id, artifact_id) WHERE custody_schedule_stage = 2
    """.strip(),
    """
CREATE INDEX ix_upload_members_custody_primary ON collection_upload_artifacts (collection_id, artifact_id) WHERE custody_schedule_stage >= 1
    """.strip(),
)

SQLITE_DDL += (
    "CREATE INDEX ix_collection_processing_capability_scope_owner ON collection_processing_capabilities (artifact_scope_capability_id, id)",
)

POSTGRESQL_DDL += (
    "CREATE INDEX ix_collection_processing_capability_scope_owner ON collection_processing_capabilities (artifact_scope_capability_id, id)",
)

SQLITE_DDL += (
    """
CREATE TABLE collection_upload_provenance_capture_segments (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	directory_id VARCHAR NOT NULL,
	ordinal VARCHAR(64) NOT NULL,
	content BLOB NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, journal_id, directory_id, ordinal),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_capture_segments_ordinal CHECK (length(ordinal) = 64 AND lower(ordinal) = ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_capture_segments_extent CHECK (length(content) > 0 AND length(content) <= 65536),
	CONSTRAINT ck_upload_capture_segments_digest CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_provenance_capture_segments_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
)

POSTGRESQL_DDL += (
    """
CREATE TABLE collection_upload_provenance_capture_segments (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	directory_id VARCHAR NOT NULL,
	ordinal VARCHAR(64) NOT NULL,
	content BYTEA NOT NULL,
	sha256 VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, journal_id, directory_id, ordinal),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_capture_segments_ordinal CHECK (length(ordinal) = 64 AND lower(ordinal) = ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_capture_segments_extent CHECK (length(content) > 0 AND length(content) <= 65536),
	CONSTRAINT ck_upload_capture_segments_digest CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_upload_provenance_capture_segments_sha256_hex CHECK (length(sha256) = 64 AND lower(sha256) = sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
)

SQLITE_DDL += (
    """
CREATE TABLE collection_upload_provenance_epoch_scans (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	directory_id VARCHAR NOT NULL,
	algorithm VARCHAR NOT NULL,
	version VARCHAR(64) NOT NULL,
	next_frame VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	topology_algorithm VARCHAR NOT NULL,
	topology_next_frame VARCHAR(64) NOT NULL,
	topology_state VARCHAR NOT NULL,
	topology_cursor_json TEXT NOT NULL,
	union_algorithm VARCHAR NOT NULL,
	union_next_frame VARCHAR(64) NOT NULL,
	union_state VARCHAR NOT NULL,
	union_cursor_json TEXT NOT NULL,
	rank_algorithm VARCHAR NOT NULL,
	rank_state VARCHAR NOT NULL,
	rank_cursor_json TEXT NOT NULL,
	replay_binding_json TEXT,
	PRIMARY KEY (collection_id, journal_id),
	CONSTRAINT ck_upload_rank_state CHECK (rank_state IN ('ranking','complete')),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_epoch_version CHECK (length(version) = 64 AND lower(version) = version AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_frame CHECK (length(next_frame) = 64 AND lower(next_frame) = next_frame AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(next_frame, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_ordinal CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_offset CHECK (byte_offset >= 0),
	CONSTRAINT ck_upload_union_frame CHECK (length(union_next_frame) = 64 AND lower(union_next_frame) = union_next_frame AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(union_next_frame, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_union_state CHECK (union_state IN ('building','complete','deferred')),
	CONSTRAINT ck_upload_topology_frame CHECK (length(topology_next_frame) = 64 AND lower(topology_next_frame) = topology_next_frame AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(topology_next_frame, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_topology_state CHECK (topology_state IN ('scanning','complete','deferred')),
	CONSTRAINT ck_upload_epoch_state CHECK (state IN ('scanning','complete','deferred'))
)
    """.strip(),
)

POSTGRESQL_DDL += (
    """
CREATE TABLE collection_upload_provenance_epoch_scans (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	directory_id VARCHAR NOT NULL,
	algorithm VARCHAR NOT NULL,
	version VARCHAR(64) NOT NULL,
	next_frame VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	topology_algorithm VARCHAR NOT NULL,
	topology_next_frame VARCHAR(64) NOT NULL,
	topology_state VARCHAR NOT NULL,
	topology_cursor_json TEXT NOT NULL,
	union_algorithm VARCHAR NOT NULL,
	union_next_frame VARCHAR(64) NOT NULL,
	union_state VARCHAR NOT NULL,
	union_cursor_json TEXT NOT NULL,
	rank_algorithm VARCHAR NOT NULL,
	rank_state VARCHAR NOT NULL,
	rank_cursor_json TEXT NOT NULL,
	replay_binding_json TEXT,
	PRIMARY KEY (collection_id, journal_id),
	CONSTRAINT ck_upload_rank_state CHECK (rank_state IN ('ranking','complete')),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_epoch_version CHECK (length(version) = 64 AND lower(version) = version AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_frame CHECK (length(next_frame) = 64 AND lower(next_frame) = next_frame AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(next_frame, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_ordinal CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_offset CHECK (byte_offset >= 0),
	CONSTRAINT ck_upload_union_frame CHECK (length(union_next_frame) = 64 AND lower(union_next_frame) = union_next_frame AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(union_next_frame, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_union_state CHECK (union_state IN ('building','complete','deferred')),
	CONSTRAINT ck_upload_topology_frame CHECK (length(topology_next_frame) = 64 AND lower(topology_next_frame) = topology_next_frame AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(topology_next_frame, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_topology_state CHECK (topology_state IN ('scanning','complete','deferred')),
	CONSTRAINT ck_upload_epoch_state CHECK (state IN ('scanning','complete','deferred'))
)
    """.strip(),
)


SQLITE_DDL += (
    """
CREATE TABLE collection_upload_provenance_topology_facts (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	frame_ordinal VARCHAR(64) NOT NULL,
	array_kind VARCHAR NOT NULL,
	item_ordinal VARCHAR(64) NOT NULL,
	directory_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	json_bytes BIGINT NOT NULL,
	json_sha256 VARCHAR(64) NOT NULL,
	assertion_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	source_id VARCHAR,
	target_id VARCHAR,
	PRIMARY KEY (collection_id, journal_id, attempt_id, frame_ordinal, array_kind, item_ordinal),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_topology_fact_frame CHECK (length(frame_ordinal) = 64 AND lower(frame_ordinal) = frame_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(frame_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_topology_fact_item CHECK (length(item_ordinal) = 64 AND lower(item_ordinal) = item_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(item_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_topology_fact_epoch CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_topology_fact_extent CHECK (byte_offset >= 0 AND json_bytes > 0 AND json_bytes <= 8388608),
	CONSTRAINT ck_upload_topology_fact_array CHECK (array_kind IN ('retracts','relations')),
	CONSTRAINT ck_upload_topology_fact_binding CHECK (kind = 'retraction' AND array_kind = 'retracts' AND source_id IS NULL AND target_id IS NULL OR kind IN ('derivation','specialization') AND array_kind = 'relations' AND source_id IS NOT NULL AND target_id IS NOT NULL),
	CONSTRAINT ck_sha256_7a53648bf3dd0cbd CHECK (length(json_sha256) = 64 AND lower(json_sha256) = json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
)


POSTGRESQL_DDL += (
    """
CREATE TABLE collection_upload_provenance_topology_facts (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	frame_ordinal VARCHAR(64) NOT NULL,
	array_kind VARCHAR NOT NULL,
	item_ordinal VARCHAR(64) NOT NULL,
	directory_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	byte_offset BIGINT NOT NULL,
	json_bytes BIGINT NOT NULL,
	json_sha256 VARCHAR(64) NOT NULL,
	assertion_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	source_id VARCHAR,
	target_id VARCHAR,
	PRIMARY KEY (collection_id, journal_id, attempt_id, frame_ordinal, array_kind, item_ordinal),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_topology_fact_frame CHECK (length(frame_ordinal) = 64 AND lower(frame_ordinal) = frame_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(frame_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_topology_fact_item CHECK (length(item_ordinal) = 64 AND lower(item_ordinal) = item_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(item_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_topology_fact_epoch CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_topology_fact_extent CHECK (byte_offset >= 0 AND json_bytes > 0 AND json_bytes <= 8388608),
	CONSTRAINT ck_upload_topology_fact_array CHECK (array_kind IN ('retracts','relations')),
	CONSTRAINT ck_upload_topology_fact_binding CHECK (kind = 'retraction' AND array_kind = 'retracts' AND source_id IS NULL AND target_id IS NULL OR kind IN ('derivation','specialization') AND array_kind = 'relations' AND source_id IS NOT NULL AND target_id IS NOT NULL),
	CONSTRAINT ck_sha256_7a53648bf3dd0cbd CHECK (length(json_sha256) = 64 AND lower(json_sha256) = json_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(json_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
)


SQLITE_DDL += (
    """
CREATE TABLE collection_upload_provenance_active_edges (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	assertion_id VARCHAR NOT NULL,
	frame_ordinal VARCHAR(64) NOT NULL,
	item_ordinal VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	source_id VARCHAR NOT NULL,
	target_id VARCHAR NOT NULL,
	active BOOLEAN NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, assertion_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_active_edge_frame CHECK (length(frame_ordinal) = 64 AND lower(frame_ordinal) = frame_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(frame_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_active_edge_item CHECK (length(item_ordinal) = 64 AND lower(item_ordinal) = item_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(item_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_active_edge_kind CHECK (kind IN ('derivation','specialization'))
)
    """.strip(),
    """
CREATE INDEX ix_upload_active_edge_seed ON collection_upload_provenance_active_edges (collection_id, journal_id, attempt_id, active, assertion_id)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_epoch_graphs (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	vertex_count VARCHAR(64) NOT NULL,
	arc_count VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_epoch_graph_ordinal CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_graph_vertices CHECK (length(vertex_count) = 64 AND lower(vertex_count) = vertex_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(vertex_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_graph_arcs CHECK (length(arc_count) = 64 AND lower(arc_count) = arc_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(arc_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_graph_kind CHECK (kind IN ('derivation','specialization')),
	CONSTRAINT ck_upload_epoch_graph_state CHECK (state IN ('building','complete'))
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_epoch_arcs (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	source_id VARCHAR NOT NULL,
	target_id VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind, source_id, target_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_epoch_arc_ordinal CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_arc_kind CHECK (kind IN ('derivation','specialization'))
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_epoch_vertices (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	vertex_id VARCHAR NOT NULL,
	indegree VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind, vertex_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_epoch_vertex_ordinal CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_vertex_degree CHECK (length(indegree) = 64 AND lower(indegree) = indegree AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(indegree, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_vertex_kind CHECK (kind IN ('derivation','specialization'))
)
    """.strip(),
)


POSTGRESQL_DDL += (
    """
CREATE TABLE collection_upload_provenance_active_edges (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	assertion_id VARCHAR NOT NULL,
	frame_ordinal VARCHAR(64) NOT NULL,
	item_ordinal VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	source_id VARCHAR NOT NULL,
	target_id VARCHAR NOT NULL,
	active BOOLEAN NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, assertion_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_active_edge_frame CHECK (length(frame_ordinal) = 64 AND lower(frame_ordinal) = frame_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(frame_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_active_edge_item CHECK (length(item_ordinal) = 64 AND lower(item_ordinal) = item_ordinal AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(item_ordinal, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_active_edge_kind CHECK (kind IN ('derivation','specialization'))
)
    """.strip(),
    """
CREATE INDEX ix_upload_active_edge_seed ON collection_upload_provenance_active_edges (collection_id, journal_id, attempt_id, active, assertion_id)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_epoch_graphs (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	vertex_count VARCHAR(64) NOT NULL,
	arc_count VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_epoch_graph_ordinal CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_graph_vertices CHECK (length(vertex_count) = 64 AND lower(vertex_count) = vertex_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(vertex_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_graph_arcs CHECK (length(arc_count) = 64 AND lower(arc_count) = arc_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(arc_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_graph_kind CHECK (kind IN ('derivation','specialization')),
	CONSTRAINT ck_upload_epoch_graph_state CHECK (state IN ('building','complete'))
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_epoch_arcs (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	source_id VARCHAR NOT NULL,
	target_id VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind, source_id, target_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_epoch_arc_ordinal CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_arc_kind CHECK (kind IN ('derivation','specialization'))
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_epoch_vertices (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	vertex_id VARCHAR NOT NULL,
	indegree VARCHAR(64) NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind, vertex_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_epoch_vertex_ordinal CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_vertex_degree CHECK (length(indegree) = 64 AND lower(indegree) = indegree AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(indegree, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_epoch_vertex_kind CHECK (kind IN ('derivation','specialization'))
)
    """.strip(),
)

SQLITE_DDL += (
    """
CREATE TABLE collection_upload_provenance_epoch_rank_graphs (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	vertex_count VARCHAR(64) NOT NULL,
	arc_count VARCHAR(64) NOT NULL,
	settled_vertices VARCHAR(64) NOT NULL,
	visited_arcs VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_rank_graph_epoch CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_vertices CHECK (length(vertex_count) = 64 AND lower(vertex_count) = vertex_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(vertex_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_arcs CHECK (length(arc_count) = 64 AND lower(arc_count) = arc_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(arc_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_settled CHECK (length(settled_vertices) = 64 AND lower(settled_vertices) = settled_vertices AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(settled_vertices, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_visited CHECK (length(visited_arcs) = 64 AND lower(visited_arcs) = visited_arcs AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(visited_arcs, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_kind CHECK (kind IN ('derivation','specialization')),
	CONSTRAINT ck_upload_rank_graph_state CHECK (state IN ('acyclic','cyclic'))
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_epoch_rank_vertices (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	vertex_id VARCHAR NOT NULL,
	remaining_degree VARCHAR(64) NOT NULL,
	rank VARCHAR(64),
	ready BOOLEAN NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind, vertex_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_rank_vertex_epoch CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_vertex_degree CHECK (length(remaining_degree) = 64 AND lower(remaining_degree) = remaining_degree AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(remaining_degree, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_vertex_rank CHECK (rank IS NULL OR length(rank) = 64 AND lower(rank) = rank AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(rank, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_vertex_kind CHECK (kind IN ('derivation','specialization'))
)
    """.strip(),
    """
CREATE INDEX ix_upload_epoch_rank_ready ON collection_upload_provenance_epoch_rank_vertices (collection_id, journal_id, attempt_id, epoch, kind, ready, vertex_id)
    """.strip(),
)

POSTGRESQL_DDL += (
    """
CREATE TABLE collection_upload_provenance_epoch_rank_graphs (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	vertex_count VARCHAR(64) NOT NULL,
	arc_count VARCHAR(64) NOT NULL,
	settled_vertices VARCHAR(64) NOT NULL,
	visited_arcs VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_rank_graph_epoch CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_vertices CHECK (length(vertex_count) = 64 AND lower(vertex_count) = vertex_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(vertex_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_arcs CHECK (length(arc_count) = 64 AND lower(arc_count) = arc_count AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(arc_count, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_settled CHECK (length(settled_vertices) = 64 AND lower(settled_vertices) = settled_vertices AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(settled_vertices, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_visited CHECK (length(visited_arcs) = 64 AND lower(visited_arcs) = visited_arcs AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(visited_arcs, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_graph_kind CHECK (kind IN ('derivation','specialization')),
	CONSTRAINT ck_upload_rank_graph_state CHECK (state IN ('acyclic','cyclic'))
)
    """.strip(),
    """
CREATE TABLE collection_upload_provenance_epoch_rank_vertices (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	attempt_id VARCHAR NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	kind VARCHAR NOT NULL,
	vertex_id VARCHAR NOT NULL,
	remaining_degree VARCHAR(64) NOT NULL,
	rank VARCHAR(64),
	ready BOOLEAN NOT NULL,
	PRIMARY KEY (collection_id, journal_id, attempt_id, epoch, kind, vertex_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_rank_vertex_epoch CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_vertex_degree CHECK (length(remaining_degree) = 64 AND lower(remaining_degree) = remaining_degree AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(remaining_degree, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_vertex_rank CHECK (rank IS NULL OR length(rank) = 64 AND lower(rank) = rank AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(rank, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_rank_vertex_kind CHECK (kind IN ('derivation','specialization'))
)
    """.strip(),
    """
CREATE INDEX ix_upload_epoch_rank_ready ON collection_upload_provenance_epoch_rank_vertices (collection_id, journal_id, attempt_id, epoch, kind, ready, vertex_id)
    """.strip(),
)


SQLITE_DDL += (
    """
CREATE TABLE collection_upload_provenance_retired_preparations (
	collection_id INTEGER NOT NULL,
	journal_id VARCHAR NOT NULL,
	retired_attempt_id VARCHAR NOT NULL,
	directory_id VARCHAR NOT NULL,
	algorithm VARCHAR NOT NULL,
	version VARCHAR(64) NOT NULL,
	phase INTEGER NOT NULL,
	PRIMARY KEY (collection_id, journal_id, retired_attempt_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_retired_preparation_version CHECK (length(version) = 64 AND lower(version) = version AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_retired_preparation_phase CHECK (phase >= 0 AND phase < 7)
)
    """.strip(),
)


POSTGRESQL_DDL += (
    """
CREATE TABLE collection_upload_provenance_retired_preparations (
	collection_id BIGINT NOT NULL,
	journal_id VARCHAR NOT NULL,
	retired_attempt_id VARCHAR NOT NULL,
	directory_id VARCHAR NOT NULL,
	algorithm VARCHAR NOT NULL,
	version VARCHAR(64) NOT NULL,
	phase INTEGER NOT NULL,
	PRIMARY KEY (collection_id, journal_id, retired_attempt_id),
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE CASCADE,
	CONSTRAINT ck_upload_retired_preparation_version CHECK (length(version) = 64 AND lower(version) = version AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_upload_retired_preparation_phase CHECK (phase >= 0 AND phase < 7)
)
    """.strip(),
)

SQLITE_DDL += (
    """
CREATE TABLE journal_validation_jobs (
	workspace_id VARCHAR(32) NOT NULL, 
	collection_id INTEGER, 
	journal_id VARCHAR(45), 
	attempt_id VARCHAR NOT NULL, 
	source_binding_json TEXT NOT NULL, 
	certificate_binding_json TEXT NOT NULL, 
	worker_epoch BIGINT NOT NULL, 
	version VARCHAR(64) NOT NULL, 
	state VARCHAR NOT NULL, 
	progress_json TEXT, 
	outcome_json TEXT, 
	failure TEXT, 
	PRIMARY KEY (workspace_id), 
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE SET NULL, 
	CONSTRAINT ck_journal_validation_source_link CHECK ((collection_id IS NULL) = (journal_id IS NULL)), 
	CONSTRAINT ck_journal_validation_retired_source CHECK (state NOT IN ('retiring','directory') OR collection_id IS NULL), 
	CONSTRAINT ck_journal_validation_worker_epoch CHECK (worker_epoch >= 0), 
	CONSTRAINT ck_journal_validation_state CHECK (state IN ('opening','active','complete','failed','lost','retiring','directory')), 
	CONSTRAINT ck_journal_validation_workspace CHECK (length(workspace_id) = 32 AND lower(workspace_id) = workspace_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(workspace_id, '0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0), 
	CONSTRAINT ck_journal_validation_outcome CHECK (state NOT IN ('complete','failed') OR outcome_json IS NOT NULL), 
	CONSTRAINT ck_journal_validation_jobs_version_hex CHECK (length(version) = 64 AND lower(version) = version AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_journal_validation_orphan_workspace ON journal_validation_jobs (workspace_id) WHERE collection_id IS NULL AND state NOT IN ('retiring','directory')
    """.strip(),
    """
CREATE INDEX ix_journal_validation_state_workspace ON journal_validation_jobs (state, workspace_id)
    """.strip(),
    """
CREATE UNIQUE INDEX uq_journal_validation_source ON journal_validation_jobs (collection_id, journal_id) WHERE collection_id IS NOT NULL
    """.strip(),
)

POSTGRESQL_DDL += (
    """
CREATE TABLE journal_validation_jobs (
	workspace_id VARCHAR(32) NOT NULL, 
	collection_id BIGINT, 
	journal_id VARCHAR(45), 
	attempt_id VARCHAR NOT NULL, 
	source_binding_json TEXT NOT NULL, 
	certificate_binding_json TEXT NOT NULL, 
	worker_epoch BIGINT NOT NULL, 
	version VARCHAR(64) NOT NULL, 
	state VARCHAR NOT NULL, 
	progress_json TEXT, 
	outcome_json TEXT, 
	failure TEXT, 
	PRIMARY KEY (workspace_id), 
	FOREIGN KEY(collection_id, journal_id) REFERENCES collection_upload_provenance_journals (collection_id, journal_id) ON DELETE SET NULL, 
	CONSTRAINT ck_journal_validation_source_link CHECK ((collection_id IS NULL) = (journal_id IS NULL)), 
	CONSTRAINT ck_journal_validation_retired_source CHECK (state NOT IN ('retiring','directory') OR collection_id IS NULL), 
	CONSTRAINT ck_journal_validation_worker_epoch CHECK (worker_epoch >= 0), 
	CONSTRAINT ck_journal_validation_state CHECK (state IN ('opening','active','complete','failed','lost','retiring','directory')), 
	CONSTRAINT ck_journal_validation_workspace CHECK (length(workspace_id) = 32 AND lower(workspace_id) = workspace_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(workspace_id, '0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0), 
	CONSTRAINT ck_journal_validation_outcome CHECK (state NOT IN ('complete','failed') OR outcome_json IS NOT NULL), 
	CONSTRAINT ck_journal_validation_jobs_version_hex CHECK (length(version) = 64 AND lower(version) = version AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_journal_validation_orphan_workspace ON journal_validation_jobs (workspace_id) WHERE collection_id IS NULL AND state NOT IN ('retiring','directory')
    """.strip(),
    """
CREATE INDEX ix_journal_validation_state_workspace ON journal_validation_jobs (state, workspace_id)
    """.strip(),
    """
CREATE UNIQUE INDEX uq_journal_validation_source ON journal_validation_jobs (collection_id, journal_id) WHERE collection_id IS NOT NULL
    """.strip(),
)

SQLITE_DDL += (
    """
CREATE TABLE discovery_validation_jobs (
	workspace_id VARCHAR(32) NOT NULL,
	build_id VARCHAR(36),
	original_build_id VARCHAR(36) NOT NULL,
	attempt_id VARCHAR(32) NOT NULL,
	admission_sha256 VARCHAR(64) NOT NULL,
	archive_generation VARCHAR(64) NOT NULL,
	archive_root_sha256 VARCHAR(64) NOT NULL,
	provenance_identity VARCHAR(64) NOT NULL,
	artifact_set_identity VARCHAR(64) NOT NULL,
	journal_count TEXT NOT NULL,
	build_epoch BIGINT NOT NULL,
	policy_sha256 VARCHAR(64) NOT NULL,
	catalog_sha256 VARCHAR(64) NOT NULL,
	worker_epoch BIGINT NOT NULL,
	version VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	source_manifest_sha256 VARCHAR(64),
	source_count TEXT,
	selection_manifest_sha256 VARCHAR(64),
	selection_count TEXT,
	failure TEXT,
	reclamation_phase VARCHAR,
	storage_state VARCHAR NOT NULL,
	reclamation_journal_id TEXT,
	reclamation_directory_id VARCHAR(32),
	PRIMARY KEY (workspace_id),
	FOREIGN KEY(build_id) REFERENCES collection_provenance_index_generations (build_id) ON DELETE SET NULL,
	CONSTRAINT ck_discovery_validation_original_build CHECK (build_id IS NULL OR build_id = original_build_id),
	CONSTRAINT ck_discovery_validation_build_epoch CHECK (build_epoch >= 1),
	CONSTRAINT ck_discovery_validation_worker_epoch CHECK (worker_epoch >= 0),
	CONSTRAINT ck_discovery_validation_state CHECK (state IN ('preparing','seeding','ready','active','lost','retiring','directory')),
	CONSTRAINT ck_discovery_validation_retired CHECK (state NOT IN ('retiring','directory') OR build_id IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_live_phase CHECK (state IN ('retiring','directory') OR reclamation_phase IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_retired_phase CHECK (state NOT IN ('retiring','directory') OR reclamation_phase IS NOT NULL),
	CONSTRAINT ck_discovery_validation_reclamation_phase CHECK (reclamation_phase IS NULL OR reclamation_phase IN ('children','child_directory','corpus','journals_root','metadata','directory')),
	CONSTRAINT ck_discovery_validation_reclamation_directory CHECK (state != 'directory' OR reclamation_phase = 'directory'),
	CONSTRAINT ck_discovery_validation_reclamation_files CHECK (state != 'retiring' OR reclamation_phase != 'directory'),
	CONSTRAINT ck_discovery_validation_reclamation_confirmed CHECK (reclamation_phase IS NULL OR storage_state = 'confirmed' OR reclamation_phase IN ('metadata','directory')),
	CONSTRAINT ck_discovery_validation_reclamation_live_journal CHECK (state IN ('retiring','directory') OR reclamation_journal_id IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_live_child CHECK (state IN ('retiring','directory') OR reclamation_directory_id IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_child_journal CHECK (reclamation_phase IS NULL OR reclamation_phase != 'child_directory' OR reclamation_journal_id IS NOT NULL),
	CONSTRAINT ck_discovery_validation_reclamation_child_identity CHECK (reclamation_phase IS NULL OR reclamation_phase != 'child_directory' OR reclamation_directory_id IS NOT NULL),
	CONSTRAINT ck_discovery_validation_reclamation_child_nonempty CHECK (reclamation_phase IS NULL OR reclamation_phase != 'child_directory' OR length(reclamation_journal_id) > 0),
	CONSTRAINT ck_discovery_validation_reclamation_unselected_journal CHECK (reclamation_phase = 'child_directory' OR reclamation_journal_id IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_unselected_child CHECK (reclamation_phase = 'child_directory' OR reclamation_directory_id IS NULL),
	CONSTRAINT ck_discovery_validation_storage CHECK (storage_state IN ('unconfirmed','confirmed')),
	CONSTRAINT ck_discovery_validation_storage_preparing CHECK (state != 'preparing' OR storage_state = 'unconfirmed'),
	CONSTRAINT ck_discovery_validation_storage_confirmed CHECK (state NOT IN ('seeding','ready','active') OR storage_state = 'confirmed'),
	CONSTRAINT ck_discovery_validation_pinned_inputs CHECK (source_manifest_sha256 IS NULL AND source_count IS NULL AND selection_manifest_sha256 IS NULL AND selection_count IS NULL OR source_manifest_sha256 IS NOT NULL AND source_count IS NOT NULL AND selection_manifest_sha256 IS NOT NULL AND selection_count IS NOT NULL),
	CONSTRAINT ck_discovery_validation_ready_inputs CHECK (state NOT IN ('ready','active') OR source_manifest_sha256 IS NOT NULL),
	CONSTRAINT ck_discovery_validation_lost_reason CHECK (state != 'lost' OR failure IS NOT NULL),
	CONSTRAINT ck_discovery_validation_workspace_id CHECK (length(workspace_id) = 32 AND lower(workspace_id) = workspace_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(workspace_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_discovery_validation_attempt_id CHECK (length(attempt_id) = 32 AND lower(attempt_id) = attempt_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(attempt_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_discovery_validation_reclamation_directory_id CHECK (length(reclamation_directory_id) = 32 AND lower(reclamation_directory_id) = reclamation_directory_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(reclamation_directory_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_discovery_validation_jobs_admission_sha256_hex CHECK (length(admission_sha256) = 64 AND lower(admission_sha256) = admission_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(admission_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_archive_generation_hex CHECK (length(archive_generation) = 64 AND lower(archive_generation) = archive_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_archive_root_sha256_hex CHECK (length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_provenance_identity_hex CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_artifact_set_identity_hex CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_policy_sha256_hex CHECK (length(policy_sha256) = 64 AND lower(policy_sha256) = policy_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(policy_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_catalog_sha256_hex CHECK (length(catalog_sha256) = 64 AND lower(catalog_sha256) = catalog_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(catalog_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_version_hex CHECK (length(version) = 64 AND lower(version) = version AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_source_manifest_sha256_hex CHECK (source_manifest_sha256 IS NULL OR length(source_manifest_sha256) = 64 AND lower(source_manifest_sha256) = source_manifest_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_manifest_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_selection_manifest_sha256_hex CHECK (selection_manifest_sha256 IS NULL OR length(selection_manifest_sha256) = 64 AND lower(selection_manifest_sha256) = selection_manifest_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(selection_manifest_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_discovery_validation_orphan_workspace ON discovery_validation_jobs (workspace_id) WHERE build_id IS NULL AND state NOT IN ('retiring','directory')
    """.strip(),
    """
CREATE INDEX ix_discovery_validation_state_workspace ON discovery_validation_jobs (state, workspace_id)
    """.strip(),
    """
CREATE UNIQUE INDEX uq_discovery_validation_build ON discovery_validation_jobs (build_id) WHERE build_id IS NOT NULL
    """.strip(),
)

POSTGRESQL_DDL += (
    """
CREATE TABLE discovery_validation_jobs (
	workspace_id VARCHAR(32) NOT NULL,
	build_id VARCHAR(36),
	original_build_id VARCHAR(36) NOT NULL,
	attempt_id VARCHAR(32) NOT NULL,
	admission_sha256 VARCHAR(64) NOT NULL,
	archive_generation VARCHAR(64) NOT NULL,
	archive_root_sha256 VARCHAR(64) NOT NULL,
	provenance_identity VARCHAR(64) NOT NULL,
	artifact_set_identity VARCHAR(64) NOT NULL,
	journal_count TEXT NOT NULL,
	build_epoch BIGINT NOT NULL,
	policy_sha256 VARCHAR(64) NOT NULL,
	catalog_sha256 VARCHAR(64) NOT NULL,
	worker_epoch BIGINT NOT NULL,
	version VARCHAR(64) NOT NULL,
	state VARCHAR NOT NULL,
	source_manifest_sha256 VARCHAR(64),
	source_count TEXT,
	selection_manifest_sha256 VARCHAR(64),
	selection_count TEXT,
	failure TEXT,
	reclamation_phase VARCHAR,
	storage_state VARCHAR NOT NULL,
	reclamation_journal_id TEXT,
	reclamation_directory_id VARCHAR(32),
	PRIMARY KEY (workspace_id),
	FOREIGN KEY(build_id) REFERENCES collection_provenance_index_generations (build_id) ON DELETE SET NULL,
	CONSTRAINT ck_discovery_validation_original_build CHECK (build_id IS NULL OR build_id = original_build_id),
	CONSTRAINT ck_discovery_validation_build_epoch CHECK (build_epoch >= 1),
	CONSTRAINT ck_discovery_validation_worker_epoch CHECK (worker_epoch >= 0),
	CONSTRAINT ck_discovery_validation_state CHECK (state IN ('preparing','seeding','ready','active','lost','retiring','directory')),
	CONSTRAINT ck_discovery_validation_retired CHECK (state NOT IN ('retiring','directory') OR build_id IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_live_phase CHECK (state IN ('retiring','directory') OR reclamation_phase IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_retired_phase CHECK (state NOT IN ('retiring','directory') OR reclamation_phase IS NOT NULL),
	CONSTRAINT ck_discovery_validation_reclamation_phase CHECK (reclamation_phase IS NULL OR reclamation_phase IN ('children','child_directory','corpus','journals_root','metadata','directory')),
	CONSTRAINT ck_discovery_validation_reclamation_directory CHECK (state != 'directory' OR reclamation_phase = 'directory'),
	CONSTRAINT ck_discovery_validation_reclamation_files CHECK (state != 'retiring' OR reclamation_phase != 'directory'),
	CONSTRAINT ck_discovery_validation_reclamation_confirmed CHECK (reclamation_phase IS NULL OR storage_state = 'confirmed' OR reclamation_phase IN ('metadata','directory')),
	CONSTRAINT ck_discovery_validation_reclamation_live_journal CHECK (state IN ('retiring','directory') OR reclamation_journal_id IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_live_child CHECK (state IN ('retiring','directory') OR reclamation_directory_id IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_child_journal CHECK (reclamation_phase IS NULL OR reclamation_phase != 'child_directory' OR reclamation_journal_id IS NOT NULL),
	CONSTRAINT ck_discovery_validation_reclamation_child_identity CHECK (reclamation_phase IS NULL OR reclamation_phase != 'child_directory' OR reclamation_directory_id IS NOT NULL),
	CONSTRAINT ck_discovery_validation_reclamation_child_nonempty CHECK (reclamation_phase IS NULL OR reclamation_phase != 'child_directory' OR length(reclamation_journal_id) > 0),
	CONSTRAINT ck_discovery_validation_reclamation_unselected_journal CHECK (reclamation_phase = 'child_directory' OR reclamation_journal_id IS NULL),
	CONSTRAINT ck_discovery_validation_reclamation_unselected_child CHECK (reclamation_phase = 'child_directory' OR reclamation_directory_id IS NULL),
	CONSTRAINT ck_discovery_validation_storage CHECK (storage_state IN ('unconfirmed','confirmed')),
	CONSTRAINT ck_discovery_validation_storage_preparing CHECK (state != 'preparing' OR storage_state = 'unconfirmed'),
	CONSTRAINT ck_discovery_validation_storage_confirmed CHECK (state NOT IN ('seeding','ready','active') OR storage_state = 'confirmed'),
	CONSTRAINT ck_discovery_validation_pinned_inputs CHECK (source_manifest_sha256 IS NULL AND source_count IS NULL AND selection_manifest_sha256 IS NULL AND selection_count IS NULL OR source_manifest_sha256 IS NOT NULL AND source_count IS NOT NULL AND selection_manifest_sha256 IS NOT NULL AND selection_count IS NOT NULL),
	CONSTRAINT ck_discovery_validation_ready_inputs CHECK (state NOT IN ('ready','active') OR source_manifest_sha256 IS NOT NULL),
	CONSTRAINT ck_discovery_validation_lost_reason CHECK (state != 'lost' OR failure IS NOT NULL),
	CONSTRAINT ck_discovery_validation_workspace_id CHECK (length(workspace_id) = 32 AND lower(workspace_id) = workspace_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(workspace_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_discovery_validation_attempt_id CHECK (length(attempt_id) = 32 AND lower(attempt_id) = attempt_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(attempt_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_discovery_validation_reclamation_directory_id CHECK (length(reclamation_directory_id) = 32 AND lower(reclamation_directory_id) = reclamation_directory_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(reclamation_directory_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_discovery_validation_jobs_admission_sha256_hex CHECK (length(admission_sha256) = 64 AND lower(admission_sha256) = admission_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(admission_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_archive_generation_hex CHECK (length(archive_generation) = 64 AND lower(archive_generation) = archive_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_archive_root_sha256_hex CHECK (length(archive_root_sha256) = 64 AND lower(archive_root_sha256) = archive_root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(archive_root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_provenance_identity_hex CHECK (length(provenance_identity) = 64 AND lower(provenance_identity) = provenance_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(provenance_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_artifact_set_identity_hex CHECK (length(artifact_set_identity) = 64 AND lower(artifact_set_identity) = artifact_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(artifact_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_policy_sha256_hex CHECK (length(policy_sha256) = 64 AND lower(policy_sha256) = policy_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(policy_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_catalog_sha256_hex CHECK (length(catalog_sha256) = 64 AND lower(catalog_sha256) = catalog_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(catalog_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_version_hex CHECK (length(version) = 64 AND lower(version) = version AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_source_manifest_sha256_hex CHECK (source_manifest_sha256 IS NULL OR length(source_manifest_sha256) = 64 AND lower(source_manifest_sha256) = source_manifest_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_manifest_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_discovery_validation_jobs_selection_manifest_sha256_hex CHECK (selection_manifest_sha256 IS NULL OR length(selection_manifest_sha256) = 64 AND lower(selection_manifest_sha256) = selection_manifest_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(selection_manifest_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_discovery_validation_orphan_workspace ON discovery_validation_jobs (workspace_id) WHERE build_id IS NULL AND state NOT IN ('retiring','directory')
    """.strip(),
    """
CREATE INDEX ix_discovery_validation_state_workspace ON discovery_validation_jobs (state, workspace_id)
    """.strip(),
    """
CREATE UNIQUE INDEX uq_discovery_validation_build ON discovery_validation_jobs (build_id) WHERE build_id IS NOT NULL
    """.strip(),
)


SQLITE_DDL += (
    """
CREATE TABLE collection_registrations (
	id VARCHAR(64) NOT NULL,
	collection_id INTEGER NOT NULL,
	principal_id VARCHAR NOT NULL,
	construction_json TEXT NOT NULL,
	request_sha256 VARCHAR(64) NOT NULL,
	request_json TEXT NOT NULL,
	new_members_json TEXT NOT NULL,
	base_checkpoint_json TEXT NOT NULL,
	base_revision TEXT NOT NULL,
	stage_frontier_json TEXT NOT NULL,
	verify_frontier_json TEXT NOT NULL,
	stage_chain VARCHAR(64) NOT NULL,
	verify_chain VARCHAR(64) NOT NULL,
	stage_totals_json TEXT NOT NULL,
	verify_totals_json TEXT NOT NULL,
	coverage_audit_after_artifact_id VARCHAR(64),
	coverage_audit_after_object_id VARCHAR,
	coverage_audited_rows TEXT NOT NULL,
	phase VARCHAR NOT NULL,
	execution_epoch VARCHAR(64) NOT NULL,
	authorized_tag_set_identity VARCHAR(64) NOT NULL,
	key_id VARCHAR,
	key_app VARCHAR,
	key_generation VARCHAR(64),
	claim_id VARCHAR,
	acknowledgement_json TEXT,
	failure_json TEXT,
	disposition_json TEXT,
	cleanup_phase VARCHAR,
	due_at VARCHAR,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT ck_collection_registrations_phase CHECK (phase IN ('staging','verifying','auditing','ready','published','paused','cleaning','disposed','failed')),
	CONSTRAINT ck_collection_registrations_key CHECK (key_id IS NULL AND key_app IS NULL AND key_generation IS NULL OR key_id IS NOT NULL AND key_app IS NOT NULL AND key_generation IS NOT NULL),
	CONSTRAINT ck_collection_registrations_ack CHECK (phase <> 'published' OR acknowledgement_json IS NOT NULL),
	CONSTRAINT ck_collection_registrations_published CHECK (acknowledgement_json IS NULL OR phase = 'published'),
	CONSTRAINT ck_collection_registrations_cleanup CHECK (cleanup_phase IS NULL OR cleanup_phase IN ('coverage','plans','members','summaries','finish','done')),
	CONSTRAINT ck_collection_registrations_disposition CHECK (phase NOT IN ('cleaning','disposed') OR disposition_json IS NOT NULL),
	CONSTRAINT ck_collection_registrations_cleanup_required CHECK (phase NOT IN ('cleaning','disposed') OR cleanup_phase IS NOT NULL),
	CONSTRAINT ck_collection_registrations_disposed CHECK (phase <> 'disposed' OR cleanup_phase = 'done'),
	CONSTRAINT ck_collection_registrations_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_stage_chain_hex CHECK (length(stage_chain) = 64 AND lower(stage_chain) = stage_chain AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stage_chain, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_verify_chain_hex CHECK (length(verify_chain) = 64 AND lower(verify_chain) = verify_chain AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(verify_chain, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_57c49f0cfe6bea1d CHECK (coverage_audit_after_artifact_id IS NULL OR length(coverage_audit_after_artifact_id) = 64 AND lower(coverage_audit_after_artifact_id) = coverage_audit_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(coverage_audit_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_execution_epoch_hex CHECK (length(execution_epoch) = 64 AND lower(execution_epoch) = execution_epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_authorized_tag_set_identity_hex CHECK (length(authorized_tag_set_identity) = 64 AND lower(authorized_tag_set_identity) = authorized_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(authorized_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_key_generation_hex CHECK (key_generation IS NULL OR length(key_generation) = 64 AND lower(key_generation) = key_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(key_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_registrations_collection ON collection_registrations (collection_id, id)
    """.strip(),
    """
CREATE INDEX ix_collection_registrations_due ON collection_registrations (phase, due_at, collection_id, id)
    """.strip(),
    """
CREATE INDEX ix_collection_registrations_request ON collection_registrations (collection_id, request_sha256)
    """.strip(),
    """
CREATE TABLE collection_registration_volumes (
	registration_id VARCHAR(64) NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	object_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	PRIMARY KEY (registration_id, sequence),
	FOREIGN KEY(registration_id) REFERENCES collection_registrations (id),
	CONSTRAINT ck_collection_registration_volumes_sequence CHECK (length(sequence) = 64 AND lower(sequence) = sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_registration_volumes_kind CHECK (kind IN ('pack','segment')),
	CONSTRAINT ck_collection_registration_volumes_registration_id_hex CHECK (length(registration_id) = 64 AND lower(registration_id) = registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
)


POSTGRESQL_DDL += (
    """
CREATE TABLE collection_registrations (
	id VARCHAR(64) NOT NULL,
	collection_id BIGINT NOT NULL,
	principal_id VARCHAR NOT NULL,
	construction_json TEXT NOT NULL,
	request_sha256 VARCHAR(64) NOT NULL,
	request_json TEXT NOT NULL,
	new_members_json TEXT NOT NULL,
	base_checkpoint_json TEXT NOT NULL,
	base_revision TEXT NOT NULL,
	stage_frontier_json TEXT NOT NULL,
	verify_frontier_json TEXT NOT NULL,
	stage_chain VARCHAR(64) NOT NULL,
	verify_chain VARCHAR(64) NOT NULL,
	stage_totals_json TEXT NOT NULL,
	verify_totals_json TEXT NOT NULL,
	coverage_audit_after_artifact_id VARCHAR(64),
	coverage_audit_after_object_id VARCHAR,
	coverage_audited_rows TEXT NOT NULL,
	phase VARCHAR NOT NULL,
	execution_epoch VARCHAR(64) NOT NULL,
	authorized_tag_set_identity VARCHAR(64) NOT NULL,
	key_id VARCHAR,
	key_app VARCHAR,
	key_generation VARCHAR(64),
	claim_id VARCHAR,
	acknowledgement_json TEXT,
	failure_json TEXT,
	disposition_json TEXT,
	cleanup_phase VARCHAR,
	due_at VARCHAR,
	created_at VARCHAR NOT NULL,
	updated_at VARCHAR NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT ck_collection_registrations_phase CHECK (phase IN ('staging','verifying','auditing','ready','published','paused','cleaning','disposed','failed')),
	CONSTRAINT ck_collection_registrations_key CHECK (key_id IS NULL AND key_app IS NULL AND key_generation IS NULL OR key_id IS NOT NULL AND key_app IS NOT NULL AND key_generation IS NOT NULL),
	CONSTRAINT ck_collection_registrations_ack CHECK (phase <> 'published' OR acknowledgement_json IS NOT NULL),
	CONSTRAINT ck_collection_registrations_published CHECK (acknowledgement_json IS NULL OR phase = 'published'),
	CONSTRAINT ck_collection_registrations_cleanup CHECK (cleanup_phase IS NULL OR cleanup_phase IN ('coverage','plans','members','summaries','finish','done')),
	CONSTRAINT ck_collection_registrations_disposition CHECK (phase NOT IN ('cleaning','disposed') OR disposition_json IS NOT NULL),
	CONSTRAINT ck_collection_registrations_cleanup_required CHECK (phase NOT IN ('cleaning','disposed') OR cleanup_phase IS NOT NULL),
	CONSTRAINT ck_collection_registrations_disposed CHECK (phase <> 'disposed' OR cleanup_phase = 'done'),
	CONSTRAINT ck_collection_registrations_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_stage_chain_hex CHECK (length(stage_chain) = 64 AND lower(stage_chain) = stage_chain AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(stage_chain, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_verify_chain_hex CHECK (length(verify_chain) = 64 AND lower(verify_chain) = verify_chain AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(verify_chain, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_sha256_57c49f0cfe6bea1d CHECK (coverage_audit_after_artifact_id IS NULL OR length(coverage_audit_after_artifact_id) = 64 AND lower(coverage_audit_after_artifact_id) = coverage_audit_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(coverage_audit_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_execution_epoch_hex CHECK (length(execution_epoch) = 64 AND lower(execution_epoch) = execution_epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(execution_epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_authorized_tag_set_identity_hex CHECK (length(authorized_tag_set_identity) = 64 AND lower(authorized_tag_set_identity) = authorized_tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(authorized_tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_collection_registrations_key_generation_hex CHECK (key_generation IS NULL OR length(key_generation) = 64 AND lower(key_generation) = key_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(key_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_collection_registrations_collection ON collection_registrations (collection_id, id)
    """.strip(),
    """
CREATE INDEX ix_collection_registrations_due ON collection_registrations (phase, due_at, collection_id, id)
    """.strip(),
    """
CREATE INDEX ix_collection_registrations_request ON collection_registrations (collection_id, request_sha256)
    """.strip(),
    """
CREATE TABLE collection_registration_volumes (
	registration_id VARCHAR(64) NOT NULL,
	sequence VARCHAR(64) NOT NULL,
	object_id VARCHAR NOT NULL,
	kind VARCHAR NOT NULL,
	PRIMARY KEY (registration_id, sequence),
	FOREIGN KEY(registration_id) REFERENCES collection_registrations (id),
	CONSTRAINT ck_collection_registration_volumes_sequence CHECK (length(sequence) = 64 AND lower(sequence) = sequence AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(sequence, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '')) = 0),
	CONSTRAINT ck_collection_registration_volumes_kind CHECK (kind IN ('pack','segment')),
	CONSTRAINT ck_collection_registration_volumes_registration_id_hex CHECK (length(registration_id) = 64 AND lower(registration_id) = registration_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(registration_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
)

SQLITE_DDL += (
    """
CREATE TABLE archive_write_controls (
	collection_id INTEGER NOT NULL,
	construction_json TEXT NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	gate VARCHAR NOT NULL,
	next_call TEXT NOT NULL,
	custody_revision TEXT DEFAULT '0' NOT NULL,
	terminal_id VARCHAR(64),
	custody_primary_count BIGINT DEFAULT 0 NOT NULL,
	custody_history_count BIGINT DEFAULT 0 NOT NULL,
	custody_due_count BIGINT DEFAULT 0 NOT NULL,
	custody_requires_history BOOLEAN DEFAULT false NOT NULL,
	custody_after_artifact_id VARCHAR(64),
	PRIMARY KEY (collection_id),
	CONSTRAINT ck_archive_write_controls_gate CHECK (gate IN ('open','closed')),
	CONSTRAINT ck_archive_write_controls_custody_schedule CHECK (custody_primary_count >= 0 AND custody_history_count >= 0 AND custody_history_count <= custody_primary_count AND custody_due_count >= 0 AND custody_due_count <= custody_primary_count),
	CONSTRAINT ck_archive_write_controls_terminal CHECK (terminal_id IS NULL OR gate = 'closed'),
	CONSTRAINT ck_archive_write_controls_epoch_hex CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_archive_write_controls_terminal_id_hex CHECK (terminal_id IS NULL OR length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_archive_write_controls_custody_after_artifact_id_hex CHECK (custody_after_artifact_id IS NULL OR length(custody_after_artifact_id) = 64 AND lower(custody_after_artifact_id) = custody_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(custody_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """,
    "CREATE TABLE archive_write_preparations (\n\tcollection_id INTEGER NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tidentity_json TEXT NOT NULL,\n\tpreparation_json TEXT NOT NULL,\n\tPRIMARY KEY (collection_id, object_id),\n\tFOREIGN KEY(collection_id) REFERENCES archive_write_controls (collection_id)\n)",
    "CREATE TABLE archive_write_effects (\n\tid VARCHAR(64) NOT NULL,\n\tcollection_id INTEGER NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tsequence TEXT NOT NULL,\n\tepoch VARCHAR(64) NOT NULL,\n\texecutor_id VARCHAR(64) NOT NULL,\n\tdispatch_sha256 VARCHAR(64) NOT NULL,\n\trequest_sha256 VARCHAR(64) NOT NULL,\n\trequest_json TEXT NOT NULL,\n\tresource VARCHAR NOT NULL,\n\tkind VARCHAR NOT NULL,\n\tstate VARCHAR NOT NULL,\n\tunresolved BOOLEAN NOT NULL,\n\tcontrol_bytes BIGINT NOT NULL,\n\tresult_capacity_bytes BIGINT NOT NULL,\n\tobservation_json TEXT,\n\tresult_json TEXT,\n\tPRIMARY KEY (id),\n\tFOREIGN KEY(collection_id, object_id) REFERENCES archive_write_preparations (collection_id, object_id),\n\tCONSTRAINT ck_archive_write_effects_kind CHECK (kind IN ('begin','part','complete','lookup','put')),\n\tCONSTRAINT ck_archive_write_effects_state CHECK (state IN ('armed','uncertain','settled')),\n\tCONSTRAINT ck_archive_write_effects_bytes CHECK (control_bytes > 0 AND result_capacity_bytes > 0),\n\tCONSTRAINT ck_archive_write_effects_result CHECK (state <> 'settled' OR result_json IS NOT NULL),\n\tCONSTRAINT ck_archive_write_effects_unsettled CHECK (state = 'settled' OR result_json IS NULL),\n\tCONSTRAINT ck_archive_write_effects_unresolved CHECK (state = 'settled' AND unresolved IS false OR state IN ('armed','uncertain') AND unresolved IS true),\n\tCONSTRAINT ck_archive_write_effects_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_write_effects_epoch_hex CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_write_effects_executor_id_hex CHECK (length(executor_id) = 64 AND lower(executor_id) = executor_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(executor_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_write_effects_dispatch_sha256_hex CHECK (length(dispatch_sha256) = 64 AND lower(dispatch_sha256) = dispatch_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dispatch_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_write_effects_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_archive_write_effects_capacity ON archive_write_effects (collection_id, id)",
    "CREATE INDEX ix_archive_write_effects_pending ON archive_write_effects (collection_id, unresolved, id)",
    "CREATE INDEX ix_archive_write_effects_volume ON archive_write_effects (collection_id, object_id, unresolved, resource)",
    "CREATE TABLE archive_upload_terminals (\n\tid VARCHAR(64) NOT NULL,\n\tcollection_id INTEGER NOT NULL,\n\trequest_json TEXT NOT NULL,\n\tprincipal_id VARCHAR NOT NULL,\n\tkey_id VARCHAR,\n\tkind VARCHAR NOT NULL,\n\tphase VARCHAR NOT NULL,\n\tfrontier TEXT NOT NULL,\n\toriginal_epoch VARCHAR(64) NOT NULL,\n\tcustody_revision TEXT DEFAULT '0' NOT NULL,\n\tdrain_next_attempt_at VARCHAR DEFAULT '1970-01-01T00:00:00.000000000Z' NOT NULL,\n\texecution_next_attempt_at VARCHAR DEFAULT '1970-01-01T00:00:00.000000000Z',\n\tcontrol_capacity_bytes BIGINT NOT NULL,\n\tresult_preparation_json TEXT,\n\toriginal_result_json TEXT,\n\tresult_json TEXT,\n\tCONSTRAINT ck_archive_upload_terminals_execution_due CHECK (execution_next_attempt_at IS NOT NULL OR phase IN ('refused-sealed','needs-reconfirmation','done')),\n\tPRIMARY KEY (id),\n\tFOREIGN KEY(collection_id) REFERENCES archive_write_controls (collection_id),\n\tCONSTRAINT ck_archive_upload_terminals_control_capacity CHECK (control_capacity_bytes > 0),\n\tCONSTRAINT ck_archive_upload_terminals_kind CHECK (kind IN ('cancel','discard')),\n\tCONSTRAINT ck_archive_upload_terminals_phase CHECK (phase IN ('draining','refused-sealed','needs-reconfirmation','cleanup-ready','cleaning','done')),\n\tCONSTRAINT ck_archive_upload_terminals_result CHECK (phase <> 'done' OR result_json IS NOT NULL AND original_result_json IS NULL),\n\tCONSTRAINT ck_archive_upload_terminals_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_upload_terminals_original_epoch_hex CHECK (length(original_epoch) = 64 AND lower(original_epoch) = original_epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(original_epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_archive_upload_terminals_collection ON archive_upload_terminals (collection_id, id)",
    "CREATE INDEX ix_archive_write_controls_custody_due ON archive_write_controls (collection_id) WHERE gate = 'open' AND custody_due_count > 0",
)

POSTGRESQL_DDL += (
    """
CREATE TABLE archive_write_controls (
	collection_id BIGINT NOT NULL,
	construction_json TEXT NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	gate VARCHAR NOT NULL,
	next_call TEXT NOT NULL,
	custody_revision TEXT DEFAULT '0' NOT NULL,
	terminal_id VARCHAR(64),
	custody_primary_count BIGINT DEFAULT 0 NOT NULL,
	custody_history_count BIGINT DEFAULT 0 NOT NULL,
	custody_due_count BIGINT DEFAULT 0 NOT NULL,
	custody_requires_history BOOLEAN DEFAULT false NOT NULL,
	custody_after_artifact_id VARCHAR(64),
	PRIMARY KEY (collection_id),
	CONSTRAINT ck_archive_write_controls_gate CHECK (gate IN ('open','closed')),
	CONSTRAINT ck_archive_write_controls_custody_schedule CHECK (custody_primary_count >= 0 AND custody_history_count >= 0 AND custody_history_count <= custody_primary_count AND custody_due_count >= 0 AND custody_due_count <= custody_primary_count),
	CONSTRAINT ck_archive_write_controls_terminal CHECK (terminal_id IS NULL OR gate = 'closed'),
	CONSTRAINT ck_archive_write_controls_epoch_hex CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_archive_write_controls_terminal_id_hex CHECK (terminal_id IS NULL OR length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_archive_write_controls_custody_after_artifact_id_hex CHECK (custody_after_artifact_id IS NULL OR length(custody_after_artifact_id) = 64 AND lower(custody_after_artifact_id) = custody_after_artifact_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(custody_after_artifact_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """,
    "CREATE TABLE archive_write_preparations (\n\tcollection_id BIGINT NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tidentity_json TEXT NOT NULL,\n\tpreparation_json TEXT NOT NULL,\n\tPRIMARY KEY (collection_id, object_id),\n\tFOREIGN KEY(collection_id) REFERENCES archive_write_controls (collection_id)\n)",
    "CREATE TABLE archive_write_effects (\n\tid VARCHAR(64) NOT NULL,\n\tcollection_id BIGINT NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tsequence TEXT NOT NULL,\n\tepoch VARCHAR(64) NOT NULL,\n\texecutor_id VARCHAR(64) NOT NULL,\n\tdispatch_sha256 VARCHAR(64) NOT NULL,\n\trequest_sha256 VARCHAR(64) NOT NULL,\n\trequest_json TEXT NOT NULL,\n\tresource VARCHAR NOT NULL,\n\tkind VARCHAR NOT NULL,\n\tstate VARCHAR NOT NULL,\n\tunresolved BOOLEAN NOT NULL,\n\tcontrol_bytes BIGINT NOT NULL,\n\tresult_capacity_bytes BIGINT NOT NULL,\n\tobservation_json TEXT,\n\tresult_json TEXT,\n\tPRIMARY KEY (id),\n\tFOREIGN KEY(collection_id, object_id) REFERENCES archive_write_preparations (collection_id, object_id),\n\tCONSTRAINT ck_archive_write_effects_kind CHECK (kind IN ('begin','part','complete','lookup','put')),\n\tCONSTRAINT ck_archive_write_effects_state CHECK (state IN ('armed','uncertain','settled')),\n\tCONSTRAINT ck_archive_write_effects_bytes CHECK (control_bytes > 0 AND result_capacity_bytes > 0),\n\tCONSTRAINT ck_archive_write_effects_result CHECK (state <> 'settled' OR result_json IS NOT NULL),\n\tCONSTRAINT ck_archive_write_effects_unsettled CHECK (state = 'settled' OR result_json IS NULL),\n\tCONSTRAINT ck_archive_write_effects_unresolved CHECK (state = 'settled' AND unresolved IS false OR state IN ('armed','uncertain') AND unresolved IS true),\n\tCONSTRAINT ck_archive_write_effects_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_write_effects_epoch_hex CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_write_effects_executor_id_hex CHECK (length(executor_id) = 64 AND lower(executor_id) = executor_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(executor_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_write_effects_dispatch_sha256_hex CHECK (length(dispatch_sha256) = 64 AND lower(dispatch_sha256) = dispatch_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dispatch_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_write_effects_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_archive_write_effects_capacity ON archive_write_effects (collection_id, id)",
    "CREATE INDEX ix_archive_write_effects_pending ON archive_write_effects (collection_id, unresolved, id)",
    "CREATE INDEX ix_archive_write_effects_volume ON archive_write_effects (collection_id, object_id, unresolved, resource)",
    "CREATE TABLE archive_upload_terminals (\n\tid VARCHAR(64) NOT NULL,\n\tcollection_id BIGINT NOT NULL,\n\trequest_json TEXT NOT NULL,\n\tprincipal_id VARCHAR NOT NULL,\n\tkey_id VARCHAR,\n\tkind VARCHAR NOT NULL,\n\tphase VARCHAR NOT NULL,\n\tfrontier TEXT NOT NULL,\n\toriginal_epoch VARCHAR(64) NOT NULL,\n\tcustody_revision TEXT DEFAULT '0' NOT NULL,\n\tdrain_next_attempt_at VARCHAR DEFAULT '1970-01-01T00:00:00.000000000Z' NOT NULL,\n\texecution_next_attempt_at VARCHAR DEFAULT '1970-01-01T00:00:00.000000000Z',\n\tcontrol_capacity_bytes BIGINT NOT NULL,\n\tresult_preparation_json TEXT,\n\toriginal_result_json TEXT,\n\tresult_json TEXT,\n\tCONSTRAINT ck_archive_upload_terminals_execution_due CHECK (execution_next_attempt_at IS NOT NULL OR phase IN ('refused-sealed','needs-reconfirmation','done')),\n\tPRIMARY KEY (id),\n\tFOREIGN KEY(collection_id) REFERENCES archive_write_controls (collection_id),\n\tCONSTRAINT ck_archive_upload_terminals_control_capacity CHECK (control_capacity_bytes > 0),\n\tCONSTRAINT ck_archive_upload_terminals_kind CHECK (kind IN ('cancel','discard')),\n\tCONSTRAINT ck_archive_upload_terminals_phase CHECK (phase IN ('draining','refused-sealed','needs-reconfirmation','cleanup-ready','cleaning','done')),\n\tCONSTRAINT ck_archive_upload_terminals_result CHECK (phase <> 'done' OR result_json IS NOT NULL AND original_result_json IS NULL),\n\tCONSTRAINT ck_archive_upload_terminals_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_upload_terminals_original_epoch_hex CHECK (length(original_epoch) = 64 AND lower(original_epoch) = original_epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(original_epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_archive_upload_terminals_collection ON archive_upload_terminals (collection_id, id)",
    "CREATE INDEX ix_archive_write_controls_custody_due ON archive_write_controls (collection_id) WHERE ((gate) = 'open') AND (custody_due_count > 0)",
)

SQLITE_DDL += (
    "CREATE TABLE collection_archive_object_upload_units (\n\tcollection_id INTEGER NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tunit INTEGER NOT NULL,\n\tPRIMARY KEY (collection_id, object_id, unit),\n\tFOREIGN KEY(collection_id, object_id) REFERENCES collection_archive_object_uploads (collection_id, object_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_archive_object_upload_units_unit CHECK (unit >= 0)\n)",
)

POSTGRESQL_DDL += (
    "CREATE TABLE collection_archive_object_upload_units (\n\tcollection_id BIGINT NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tunit INTEGER NOT NULL,\n\tPRIMARY KEY (collection_id, object_id, unit),\n\tFOREIGN KEY(collection_id, object_id) REFERENCES collection_archive_object_uploads (collection_id, object_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_archive_object_upload_units_unit CHECK (unit >= 0)\n)",
)


SQLITE_DDL += (
    "CREATE TABLE cache_population_write_effects (\n\tid VARCHAR(64) NOT NULL,\n\tcollection_id INTEGER NOT NULL,\n\tsource_store VARCHAR NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tpopulation_generation VARCHAR(64) NOT NULL,\n\tcache_store VARCHAR NOT NULL,\n\tcache_incarnation_id VARCHAR(36) NOT NULL,\n\tbegin_call_id VARCHAR(64) NOT NULL,\n\tkind VARCHAR NOT NULL,\n\tresource VARCHAR NOT NULL,\n\texecutor_id VARCHAR(64) NOT NULL,\n\tdispatch_sha256 VARCHAR(64) NOT NULL,\n\trequest_sha256 VARCHAR(64) NOT NULL,\n\trequest_json TEXT NOT NULL,\n\tstate VARCHAR NOT NULL,\n\tunresolved BOOLEAN NOT NULL,\n\tcontrol_bytes BIGINT NOT NULL,\n\tresult_capacity_bytes BIGINT NOT NULL,\n\tcleanup_capacity_bytes BIGINT NOT NULL,\n\tobservation_json TEXT,\n\tresult_json TEXT,\n\tPRIMARY KEY (id),\n\tCONSTRAINT ck_cache_write_effects_kind CHECK (kind IN ('part','complete')),\n\tCONSTRAINT ck_cache_write_effects_state CHECK (state IN ('armed','uncertain','settled')),\n\tCONSTRAINT ck_cache_write_effects_capacity CHECK (control_bytes > 0 AND result_capacity_bytes > 0 AND cleanup_capacity_bytes > 0),\n\tCONSTRAINT ck_cache_write_effects_outcome CHECK (state = 'settled' AND unresolved IS false AND result_json IS NOT NULL OR state IN ('armed','uncertain') AND unresolved IS true AND result_json IS NULL),\n\tCONSTRAINT ck_cache_population_write_effects_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_population_generation_hex CHECK (length(population_generation) = 64 AND lower(population_generation) = population_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(population_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_begin_call_id_hex CHECK (length(begin_call_id) = 64 AND lower(begin_call_id) = begin_call_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(begin_call_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_executor_id_hex CHECK (length(executor_id) = 64 AND lower(executor_id) = executor_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(executor_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_dispatch_sha256_hex CHECK (length(dispatch_sha256) = 64 AND lower(dispatch_sha256) = dispatch_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dispatch_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_cache_write_effects_capacity ON cache_population_write_effects (collection_id, id)",
    "CREATE INDEX ix_cache_write_effects_pending ON cache_population_write_effects (collection_id, unresolved, id)",
    "CREATE INDEX ix_cache_write_effects_session ON cache_population_write_effects (begin_call_id, unresolved, resource, id)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE cache_population_write_effects (\n\tid VARCHAR(64) NOT NULL,\n\tcollection_id BIGINT NOT NULL,\n\tsource_store VARCHAR NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tpopulation_generation VARCHAR(64) NOT NULL,\n\tcache_store VARCHAR NOT NULL,\n\tcache_incarnation_id VARCHAR(36) NOT NULL,\n\tbegin_call_id VARCHAR(64) NOT NULL,\n\tkind VARCHAR NOT NULL,\n\tresource VARCHAR NOT NULL,\n\texecutor_id VARCHAR(64) NOT NULL,\n\tdispatch_sha256 VARCHAR(64) NOT NULL,\n\trequest_sha256 VARCHAR(64) NOT NULL,\n\trequest_json TEXT NOT NULL,\n\tstate VARCHAR NOT NULL,\n\tunresolved BOOLEAN NOT NULL,\n\tcontrol_bytes BIGINT NOT NULL,\n\tresult_capacity_bytes BIGINT NOT NULL,\n\tcleanup_capacity_bytes BIGINT NOT NULL,\n\tobservation_json TEXT,\n\tresult_json TEXT,\n\tPRIMARY KEY (id),\n\tCONSTRAINT ck_cache_write_effects_kind CHECK (kind IN ('part','complete')),\n\tCONSTRAINT ck_cache_write_effects_state CHECK (state IN ('armed','uncertain','settled')),\n\tCONSTRAINT ck_cache_write_effects_capacity CHECK (control_bytes > 0 AND result_capacity_bytes > 0 AND cleanup_capacity_bytes > 0),\n\tCONSTRAINT ck_cache_write_effects_outcome CHECK (state = 'settled' AND unresolved IS false AND result_json IS NOT NULL OR state IN ('armed','uncertain') AND unresolved IS true AND result_json IS NULL),\n\tCONSTRAINT ck_cache_population_write_effects_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_population_generation_hex CHECK (length(population_generation) = 64 AND lower(population_generation) = population_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(population_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_begin_call_id_hex CHECK (length(begin_call_id) = 64 AND lower(begin_call_id) = begin_call_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(begin_call_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_executor_id_hex CHECK (length(executor_id) = 64 AND lower(executor_id) = executor_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(executor_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_dispatch_sha256_hex CHECK (length(dispatch_sha256) = 64 AND lower(dispatch_sha256) = dispatch_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dispatch_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_cache_population_write_effects_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_cache_write_effects_capacity ON cache_population_write_effects (collection_id, id)",
    "CREATE INDEX ix_cache_write_effects_pending ON cache_population_write_effects (collection_id, unresolved, id)",
    "CREATE INDEX ix_cache_write_effects_session ON cache_population_write_effects (begin_call_id, unresolved, resource, id)",
)


SQLITE_DDL += (
    "CREATE INDEX ix_cache_write_effects_object ON cache_population_write_effects (source_store, collection_id, object_id)",
)


POSTGRESQL_DDL += (
    "CREATE INDEX ix_cache_write_effects_object ON cache_population_write_effects (source_store, collection_id, object_id)",
)


SQLITE_DDL += (
    "CREATE TABLE collection_upload_provenance_journal_publications (\n\tcollection_id INTEGER NOT NULL,\n\tplaintext_sha256 VARCHAR(64) NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tPRIMARY KEY (collection_id, plaintext_sha256),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_journal_publication_source CHECK (length(source_json) > 0),\n\tCONSTRAINT ck_sha256_b2d44a0b6ebd9697 CHECK (length(plaintext_sha256) = 64 AND lower(plaintext_sha256) = plaintext_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plaintext_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_565b9cec51421e53 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE collection_upload_provenance_journal_publications (\n\tcollection_id BIGINT NOT NULL,\n\tplaintext_sha256 VARCHAR(64) NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tPRIMARY KEY (collection_id, plaintext_sha256),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_journal_publication_source CHECK (length(source_json) > 0),\n\tCONSTRAINT ck_sha256_b2d44a0b6ebd9697 CHECK (length(plaintext_sha256) = 64 AND lower(plaintext_sha256) = plaintext_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plaintext_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_565b9cec51421e53 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


SQLITE_DDL += (
    "CREATE TABLE collection_upload_provenance_volume_publications (\n\tcollection_id INTEGER NOT NULL,\n\tsequence VARCHAR(64) NOT NULL,\n\tdocument_json TEXT NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\tbinding_payload_sha256 VARCHAR(64),\n\tpayload_receipt_json TEXT,\n\tmetadata_receipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id, sequence),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT uq_provenance_volume_publication_binding_payload UNIQUE (collection_id, binding_payload_sha256),\n\tCONSTRAINT ck_provenance_volume_publication_source CHECK (length(document_json) > 0 AND length(source_json) > 0),\n\tCONSTRAINT ck_sha256_b1573a8532a0665b CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_749d13725ffed583 CHECK (binding_payload_sha256 IS NULL OR length(binding_payload_sha256) = 64 AND lower(binding_payload_sha256) = binding_payload_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(binding_payload_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE collection_upload_provenance_volume_publications (\n\tcollection_id BIGINT NOT NULL,\n\tsequence VARCHAR(64) NOT NULL,\n\tdocument_json TEXT NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\tbinding_payload_sha256 VARCHAR(64),\n\tpayload_receipt_json TEXT,\n\tmetadata_receipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id, sequence),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT uq_provenance_volume_publication_binding_payload UNIQUE (collection_id, binding_payload_sha256),\n\tCONSTRAINT ck_provenance_volume_publication_source CHECK (length(document_json) > 0 AND length(source_json) > 0),\n\tCONSTRAINT ck_sha256_b1573a8532a0665b CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_749d13725ffed583 CHECK (binding_payload_sha256 IS NULL OR length(binding_payload_sha256) = 64 AND lower(binding_payload_sha256) = binding_payload_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(binding_payload_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


SQLITE_DDL += (
    "CREATE TABLE collection_upload_provenance_authority_publications (\n\tcollection_id INTEGER NOT NULL,\n\trole VARCHAR NOT NULL,\n\tdocument_json TEXT NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id, role),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_authority_role CHECK (role IN ('terminal','root')),\n\tCONSTRAINT ck_provenance_authority_source CHECK (length(document_json) > 0 AND length(source_json) > 0),\n\tCONSTRAINT ck_sha256_12eb1cba1c399936 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE collection_upload_provenance_authority_publications (\n\tcollection_id BIGINT NOT NULL,\n\trole VARCHAR NOT NULL,\n\tdocument_json TEXT NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id, role),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_authority_role CHECK (role IN ('terminal','root')),\n\tCONSTRAINT ck_provenance_authority_source CHECK (length(document_json) > 0 AND length(source_json) > 0),\n\tCONSTRAINT ck_sha256_12eb1cba1c399936 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


SQLITE_DDL += (
    "CREATE TABLE collection_upload_initial_descriptions (\n\tcollection_id INTEGER NOT NULL,\n\tdocument_json TEXT,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_initial_description_source CHECK (length(source_json) > 0),\n\tCONSTRAINT ck_initial_description_physical_receipt CHECK (document_json IS NOT NULL OR receipt_json IS NULL),\n\tCONSTRAINT ck_collection_upload_initial_descriptions_source_sha256_hex CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE collection_upload_initial_descriptions (\n\tcollection_id BIGINT NOT NULL,\n\tdocument_json TEXT,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_initial_description_source CHECK (length(source_json) > 0),\n\tCONSTRAINT ck_initial_description_physical_receipt CHECK (document_json IS NOT NULL OR receipt_json IS NULL),\n\tCONSTRAINT ck_collection_upload_initial_descriptions_source_sha256_hex CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


SQLITE_DDL += (
    "CREATE TABLE collection_upload_initial_tag_publications (\n\tcollection_id INTEGER NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\trole VARCHAR NOT NULL,\n\tdocument_bytes BLOB NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id, object_id),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_initial_tag_publication_source CHECK (role IN ('state','expand','node','head') AND length(document_bytes) > 0 AND length(source_json) > 0),\n\tCONSTRAINT ck_initial_tag_physical_receipt CHECK (role IN ('node','head') OR receipt_json IS NULL),\n\tCONSTRAINT ck_sha256_2ea99c99b63cd9a9 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE collection_upload_initial_tag_publications (\n\tcollection_id BIGINT NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\trole VARCHAR NOT NULL,\n\tdocument_bytes BYTEA NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id, object_id),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_initial_tag_publication_source CHECK (role IN ('state','expand','node','head') AND length(document_bytes) > 0 AND length(source_json) > 0),\n\tCONSTRAINT ck_initial_tag_physical_receipt CHECK (role IN ('node','head') OR receipt_json IS NULL),\n\tCONSTRAINT ck_sha256_2ea99c99b63cd9a9 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


SQLITE_DDL += (
    "CREATE INDEX ix_archive_upload_terminals_draining_due ON archive_upload_terminals (drain_next_attempt_at, id) WHERE phase = 'draining'",
)

POSTGRESQL_DDL += (
    "CREATE INDEX ix_archive_upload_terminals_draining_due ON archive_upload_terminals (drain_next_attempt_at, id) WHERE phase = 'draining'",
)


SQLITE_DDL += (
    """
CREATE TABLE object_cleanup_pages (
	scope_id VARCHAR(64) NOT NULL,
	terminal_id VARCHAR(64) NOT NULL,
	request_sha256 VARCHAR(64) NOT NULL,
	inventory_call_id VARCHAR(64) NOT NULL,
	inventory_request_json TEXT NOT NULL,
	request_json TEXT NOT NULL,
	disposed_json TEXT NOT NULL,
	PRIMARY KEY (scope_id),
	FOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),
	CONSTRAINT ck_object_cleanup_pages_scope_id_hex CHECK (length(scope_id) = 64 AND lower(scope_id) = scope_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(scope_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_pages_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_pages_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_pages_inventory_call_id_hex CHECK (length(inventory_call_id) = 64 AND lower(inventory_call_id) = inventory_call_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(inventory_call_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE object_cleanup_attempts (
	id VARCHAR(64) NOT NULL,
	terminal_id VARCHAR(64) NOT NULL,
	scope_id VARCHAR(64) NOT NULL,
	page_sha256 VARCHAR(64),
	dispatch_sha256 VARCHAR(64) NOT NULL,
	invocation_json TEXT NOT NULL,
	unresolved BOOLEAN NOT NULL,
	control_bytes TEXT NOT NULL,
	provider_requests TEXT NOT NULL,
	in_flight TEXT NOT NULL,
	response_json TEXT,
	PRIMARY KEY (id),
	FOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),
	CONSTRAINT ck_object_cleanup_attempts_closed CHECK (unresolved IS true OR response_json IS NOT NULL),
	CONSTRAINT ck_object_cleanup_attempts_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_attempts_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_attempts_scope_id_hex CHECK (length(scope_id) = 64 AND lower(scope_id) = scope_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(scope_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_attempts_page_sha256_hex CHECK (page_sha256 IS NULL OR length(page_sha256) = 64 AND lower(page_sha256) = page_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(page_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_attempts_dispatch_sha256_hex CHECK (length(dispatch_sha256) = 64 AND lower(dispatch_sha256) = dispatch_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dispatch_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    "CREATE INDEX ix_object_cleanup_attempts_terminal ON object_cleanup_attempts (terminal_id, id)",
)


POSTGRESQL_DDL += (
    """
CREATE TABLE object_cleanup_pages (
	scope_id VARCHAR(64) NOT NULL,
	terminal_id VARCHAR(64) NOT NULL,
	request_sha256 VARCHAR(64) NOT NULL,
	inventory_call_id VARCHAR(64) NOT NULL,
	inventory_request_json TEXT NOT NULL,
	request_json TEXT NOT NULL,
	disposed_json TEXT NOT NULL,
	PRIMARY KEY (scope_id),
	FOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),
	CONSTRAINT ck_object_cleanup_pages_scope_id_hex CHECK (length(scope_id) = 64 AND lower(scope_id) = scope_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(scope_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_pages_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_pages_request_sha256_hex CHECK (length(request_sha256) = 64 AND lower(request_sha256) = request_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(request_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_pages_inventory_call_id_hex CHECK (length(inventory_call_id) = 64 AND lower(inventory_call_id) = inventory_call_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(inventory_call_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE TABLE object_cleanup_attempts (
	id VARCHAR(64) NOT NULL,
	terminal_id VARCHAR(64) NOT NULL,
	scope_id VARCHAR(64) NOT NULL,
	page_sha256 VARCHAR(64),
	dispatch_sha256 VARCHAR(64) NOT NULL,
	invocation_json TEXT NOT NULL,
	unresolved BOOLEAN NOT NULL,
	control_bytes TEXT NOT NULL,
	provider_requests TEXT NOT NULL,
	in_flight TEXT NOT NULL,
	response_json TEXT,
	PRIMARY KEY (id),
	FOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),
	CONSTRAINT ck_object_cleanup_attempts_closed CHECK (unresolved IS true OR response_json IS NOT NULL),
	CONSTRAINT ck_object_cleanup_attempts_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_attempts_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_attempts_scope_id_hex CHECK (length(scope_id) = 64 AND lower(scope_id) = scope_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(scope_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_attempts_page_sha256_hex CHECK (page_sha256 IS NULL OR length(page_sha256) = 64 AND lower(page_sha256) = page_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(page_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_object_cleanup_attempts_dispatch_sha256_hex CHECK (length(dispatch_sha256) = 64 AND lower(dispatch_sha256) = dispatch_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(dispatch_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    "CREATE INDEX ix_object_cleanup_attempts_terminal ON object_cleanup_attempts (terminal_id, id)",
)


_SEALED_PAYLOAD_INDEX = (
    "CREATE INDEX ix_collection_archive_object_uploads_sealed "
    "ON collection_archive_object_uploads (collection_id, object_id) WHERE state = 'sealed'",
)
SQLITE_DDL += _SEALED_PAYLOAD_INDEX
POSTGRESQL_DDL += _SEALED_PAYLOAD_INDEX


SQLITE_DDL += (
    "CREATE TABLE archive_upload_terminal_tags (\n\tterminal_id VARCHAR(64) NOT NULL,\n\troot_sha256 VARCHAR(64),\n\ttag_set_identity VARCHAR(64) NOT NULL,\n\tPRIMARY KEY (terminal_id),\n\tFOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),\n\tFOREIGN KEY(root_sha256) REFERENCES collection_tag_nodes (digest) ON DELETE RESTRICT,\n\tCONSTRAINT ck_archive_upload_terminal_tags_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_upload_terminal_tags_root_sha256_hex CHECK (root_sha256 IS NULL OR length(root_sha256) = 64 AND lower(root_sha256) = root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_upload_terminal_tags_tag_set_identity_hex CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_archive_upload_terminal_tags_root ON archive_upload_terminal_tags (root_sha256, terminal_id)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE archive_upload_terminal_tags (\n\tterminal_id VARCHAR(64) NOT NULL,\n\troot_sha256 VARCHAR(64),\n\ttag_set_identity VARCHAR(64) NOT NULL,\n\tPRIMARY KEY (terminal_id),\n\tFOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),\n\tFOREIGN KEY(root_sha256) REFERENCES collection_tag_nodes (digest) ON DELETE RESTRICT,\n\tCONSTRAINT ck_archive_upload_terminal_tags_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_upload_terminal_tags_root_sha256_hex CHECK (root_sha256 IS NULL OR length(root_sha256) = 64 AND lower(root_sha256) = root_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(root_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_archive_upload_terminal_tags_tag_set_identity_hex CHECK (length(tag_set_identity) = 64 AND lower(tag_set_identity) = tag_set_identity AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(tag_set_identity, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_archive_upload_terminal_tags_root ON archive_upload_terminal_tags (root_sha256, terminal_id)",
)


SQLITE_DDL += (
    "CREATE INDEX ix_collection_archive_object_uploads_receiving ON collection_archive_object_uploads (collection_id, sequence) WHERE state = 'sealed' AND sealed_receipt_json IS NULL",
)

POSTGRESQL_DDL += (
    "CREATE INDEX ix_collection_archive_object_uploads_receiving ON collection_archive_object_uploads (collection_id, sequence) WHERE ((state) = 'sealed') AND sealed_receipt_json IS NULL",
)


SQLITE_DDL += (
    "CREATE TABLE terminal_cleanup_capacity (\n\tterminal_id VARCHAR(64) NOT NULL,\n\tcalls TEXT NOT NULL,\n\tcontrol_bytes TEXT NOT NULL,\n\tprovider_requests TEXT NOT NULL,\n\tin_flight TEXT NOT NULL,\n\tPRIMARY KEY (terminal_id),\n\tFOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),\n\tCONSTRAINT ck_terminal_cleanup_capacity_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE terminal_cleanup_capacity (\n\tterminal_id VARCHAR(64) NOT NULL,\n\tcalls TEXT NOT NULL,\n\tcontrol_bytes TEXT NOT NULL,\n\tprovider_requests TEXT NOT NULL,\n\tin_flight TEXT NOT NULL,\n\tPRIMARY KEY (terminal_id),\n\tFOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),\n\tCONSTRAINT ck_terminal_cleanup_capacity_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


SQLITE_DDL += (
    "CREATE INDEX ix_object_cleanup_attempts_scope ON object_cleanup_attempts (scope_id, id)",
    "CREATE INDEX ix_object_cleanup_pages_terminal ON object_cleanup_pages (terminal_id, scope_id)",
)


POSTGRESQL_DDL += (
    "CREATE INDEX ix_object_cleanup_attempts_scope ON object_cleanup_attempts (scope_id, id)",
    "CREATE INDEX ix_object_cleanup_pages_terminal ON object_cleanup_pages (terminal_id, scope_id)",
)


SQLITE_DDL += (
    """
CREATE TABLE cache_population_dispositions (
	id VARCHAR(64) NOT NULL,
	terminal_id VARCHAR(64) NOT NULL,
	source_store VARCHAR NOT NULL,
	collection_id INTEGER NOT NULL,
	object_id VARCHAR NOT NULL,
	population_generation VARCHAR(64) NOT NULL,
	receipt_json TEXT NOT NULL,
	outcome_json TEXT NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),
	CONSTRAINT uq_cache_population_dispositions_original UNIQUE (source_store, collection_id, object_id, terminal_id),
	CONSTRAINT ck_cache_population_dispositions_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_cache_population_dispositions_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_cache_population_dispositions_population_generation_hex CHECK (length(population_generation) = 64 AND lower(population_generation) = population_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(population_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    "CREATE INDEX ix_cache_population_dispositions_terminal ON cache_population_dispositions (terminal_id, id)",
)


POSTGRESQL_DDL += (
    """
CREATE TABLE cache_population_dispositions (
	id VARCHAR(64) NOT NULL,
	terminal_id VARCHAR(64) NOT NULL,
	source_store VARCHAR NOT NULL,
	collection_id BIGINT NOT NULL,
	object_id VARCHAR NOT NULL,
	population_generation VARCHAR(64) NOT NULL,
	receipt_json TEXT NOT NULL,
	outcome_json TEXT NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(terminal_id) REFERENCES archive_upload_terminals (id),
	CONSTRAINT uq_cache_population_dispositions_original UNIQUE (source_store, collection_id, object_id, terminal_id),
	CONSTRAINT ck_cache_population_dispositions_id_hex CHECK (length(id) = 64 AND lower(id) = id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_cache_population_dispositions_terminal_id_hex CHECK (length(terminal_id) = 64 AND lower(terminal_id) = terminal_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(terminal_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),
	CONSTRAINT ck_cache_population_dispositions_population_generation_hex CHECK (length(population_generation) = 64 AND lower(population_generation) = population_generation AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(population_generation, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    "CREATE INDEX ix_cache_population_dispositions_terminal ON cache_population_dispositions (terminal_id, id)",
)


SQLITE_DDL += (
    "CREATE INDEX ix_retrieval_cache_populations_native_cleanup_due ON retrieval_cache_populations (updated_at, source_store, collection_id, object_id) WHERE state = 'abandoning' AND abandonment_receipt_json IS NOT NULL",
)


POSTGRESQL_DDL += (
    "CREATE INDEX ix_retrieval_cache_populations_native_cleanup_due ON retrieval_cache_populations (updated_at, source_store, collection_id, object_id) WHERE ((state) = 'abandoning') AND abandonment_receipt_json IS NOT NULL",
)

_TERMINAL_EXECUTION_DUE_INDEX = (
    "CREATE INDEX ix_archive_upload_terminals_execution_due ON archive_upload_terminals (execution_next_attempt_at, id) WHERE execution_next_attempt_at IS NOT NULL AND phase <> 'done'",
)
SQLITE_DDL += _TERMINAL_EXECUTION_DUE_INDEX
POSTGRESQL_DDL += _TERMINAL_EXECUTION_DUE_INDEX


_TERMINAL_METADATA_RETIREMENT_INDEXES = (
    "CREATE INDEX ix_collection_upload_copy_intents_terminal_cleanup ON collection_upload_copy_intents (collection_id, state, destination_store)",
    "CREATE INDEX ix_provenance_index_generations_retirement ON collection_provenance_index_generations (collection_id, build_id)",
    "CREATE INDEX ix_collection_processing_claims_output ON collection_processing_claims (output_collection_id, id)",
)
SQLITE_DDL += _TERMINAL_METADATA_RETIREMENT_INDEXES
POSTGRESQL_DDL += _TERMINAL_METADATA_RETIREMENT_INDEXES


SQLITE_DDL += (
    """
CREATE TABLE primary_facts_jobs (
	workspace_id VARCHAR(32) NOT NULL,
	collection_id INTEGER NOT NULL,
	construction TEXT NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	owner_id VARCHAR(32) NOT NULL,
	root_identity TEXT NOT NULL,
	namespace_identity TEXT,
	state VARCHAR NOT NULL,
	version VARCHAR(32) NOT NULL,
	failure TEXT,
	PRIMARY KEY (workspace_id),
	CONSTRAINT ck_primary_facts_state CHECK (state IN ('allocated','pinned','corpus','memo','directory')),
	CONSTRAINT ck_primary_facts_unconfirmed CHECK (state != 'allocated' OR namespace_identity IS NULL),
	CONSTRAINT ck_primary_facts_confirmed CHECK (state != 'pinned' OR namespace_identity IS NOT NULL),
	CONSTRAINT ck_primary_facts_workspace_id CHECK (length(workspace_id) = 32 AND lower(workspace_id) = workspace_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(workspace_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_primary_facts_owner_id CHECK (length(owner_id) = 32 AND lower(owner_id) = owner_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(owner_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_primary_facts_version CHECK (length(version) = 32 AND lower(version) = version AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_primary_facts_jobs_epoch_hex CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_primary_facts_state_owner_workspace ON primary_facts_jobs (state, owner_id, workspace_id)
    """.strip(),
    """
CREATE INDEX ix_primary_facts_state_workspace ON primary_facts_jobs (state, workspace_id)
    """.strip(),
    """
CREATE UNIQUE INDEX uq_primary_facts_collection ON primary_facts_jobs (collection_id)
    """.strip(),
)


POSTGRESQL_DDL += (
    """
CREATE TABLE primary_facts_jobs (
	workspace_id VARCHAR(32) NOT NULL,
	collection_id BIGINT NOT NULL,
	construction TEXT NOT NULL,
	epoch VARCHAR(64) NOT NULL,
	owner_id VARCHAR(32) NOT NULL,
	root_identity TEXT NOT NULL,
	namespace_identity TEXT,
	state VARCHAR NOT NULL,
	version VARCHAR(32) NOT NULL,
	failure TEXT,
	PRIMARY KEY (workspace_id),
	CONSTRAINT ck_primary_facts_state CHECK (state IN ('allocated','pinned','corpus','memo','directory')),
	CONSTRAINT ck_primary_facts_unconfirmed CHECK (state != 'allocated' OR namespace_identity IS NULL),
	CONSTRAINT ck_primary_facts_confirmed CHECK (state != 'pinned' OR namespace_identity IS NOT NULL),
	CONSTRAINT ck_primary_facts_workspace_id CHECK (length(workspace_id) = 32 AND lower(workspace_id) = workspace_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(workspace_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_primary_facts_owner_id CHECK (length(owner_id) = 32 AND lower(owner_id) = owner_id AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(owner_id,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_primary_facts_version CHECK (length(version) = 32 AND lower(version) = version AND length(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(version,'0',''),'1',''),'2',''),'3',''),'4',''),'5',''),'6',''),'7',''),'8',''),'9',''),'a',''),'b',''),'c',''),'d',''),'e',''),'f','')) = 0),
	CONSTRAINT ck_primary_facts_jobs_epoch_hex CHECK (length(epoch) = 64 AND lower(epoch) = epoch AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(epoch, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')
)
    """.strip(),
    """
CREATE INDEX ix_primary_facts_state_owner_workspace ON primary_facts_jobs (state, owner_id, workspace_id)
    """.strip(),
    """
CREATE INDEX ix_primary_facts_state_workspace ON primary_facts_jobs (state, workspace_id)
    """.strip(),
    """
CREATE UNIQUE INDEX uq_primary_facts_collection ON primary_facts_jobs (collection_id)
    """.strip(),
)


SQLITE_DDL += (
    "CREATE TABLE collection_upload_provenance_pack_publications (\n\tcollection_id INTEGER NOT NULL,\n\tpack_id VARCHAR(64) NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tPRIMARY KEY (collection_id, pack_id),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_pack_publication_source CHECK (length(source_json) > 0),\n\tCONSTRAINT ck_sha256_61872b8fb93e2910 CHECK (length(pack_id) = 64 AND lower(pack_id) = pack_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(pack_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_a3a882678965f1ec CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE collection_upload_provenance_pack_publications (\n\tcollection_id BIGINT NOT NULL,\n\tpack_id VARCHAR(64) NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tPRIMARY KEY (collection_id, pack_id),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_pack_publication_source CHECK (length(source_json) > 0),\n\tCONSTRAINT ck_sha256_61872b8fb93e2910 CHECK (length(pack_id) = 64 AND lower(pack_id) = pack_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(pack_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_a3a882678965f1ec CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


SQLITE_DDL += (
    "CREATE TABLE collection_upload_provenance_packed_objects (\n\tcollection_id INTEGER NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tpack_id VARCHAR(64) NOT NULL,\n\trelative_path VARCHAR NOT NULL,\n\tplaintext_offset INTEGER NOT NULL,\n\tplaintext_bytes INTEGER NOT NULL,\n\tplaintext_sha256 VARCHAR(64) NOT NULL,\n\tPRIMARY KEY (collection_id, object_id),\n\tFOREIGN KEY(collection_id, pack_id) REFERENCES collection_upload_provenance_pack_publications (collection_id, pack_id) ON DELETE CASCADE,\n\tCONSTRAINT uq_provenance_packed_logical_path UNIQUE (collection_id, relative_path),\n\tCONSTRAINT ck_provenance_packed_logical_extent CHECK (plaintext_offset >= 0 AND plaintext_bytes > 0 AND (plaintext_offset + plaintext_bytes) <= 8388608),\n\tCONSTRAINT ck_collection_upload_provenance_packed_objects_pack_id_hex CHECK (length(pack_id) = 64 AND lower(pack_id) = pack_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(pack_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_0a497049c6b76869 CHECK (length(plaintext_sha256) = 64 AND lower(plaintext_sha256) = plaintext_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plaintext_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)


POSTGRESQL_DDL += (
    "CREATE TABLE collection_upload_provenance_packed_objects (\n\tcollection_id BIGINT NOT NULL,\n\tobject_id VARCHAR NOT NULL,\n\tpack_id VARCHAR(64) NOT NULL,\n\trelative_path VARCHAR NOT NULL,\n\tplaintext_offset INTEGER NOT NULL,\n\tplaintext_bytes INTEGER NOT NULL,\n\tplaintext_sha256 VARCHAR(64) NOT NULL,\n\tPRIMARY KEY (collection_id, object_id),\n\tFOREIGN KEY(collection_id, pack_id) REFERENCES collection_upload_provenance_pack_publications (collection_id, pack_id) ON DELETE CASCADE,\n\tCONSTRAINT uq_provenance_packed_logical_path UNIQUE (collection_id, relative_path),\n\tCONSTRAINT ck_provenance_packed_logical_extent CHECK (plaintext_offset >= 0 AND plaintext_bytes > 0 AND (plaintext_offset + plaintext_bytes) <= 8388608),\n\tCONSTRAINT ck_collection_upload_provenance_packed_objects_pack_id_hex CHECK (length(pack_id) = 64 AND lower(pack_id) = pack_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(pack_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_0a497049c6b76869 CHECK (length(plaintext_sha256) = 64 AND lower(plaintext_sha256) = plaintext_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(plaintext_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
)

SQLITE_DDL += (
    "CREATE TABLE collection_upload_provenance_pack_directories (\n\tcollection_id INTEGER NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\tnext_sequence VARCHAR(64) NOT NULL,\n\tafter_pack_id VARCHAR(64),\n\thash_state TEXT NOT NULL,\n\tlast_progress_sha256 VARCHAR(64),\n\tcompletion_json TEXT,\n\tPRIMARY KEY (collection_id),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_pack_directory_source CHECK (length(source_json) > 0),\n\tCONSTRAINT ck_sha256_afa4ba56de5263e7 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_96726c65733153e9 CHECK (after_pack_id IS NULL OR length(after_pack_id) = 64 AND lower(after_pack_id) = after_pack_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(after_pack_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_afcbe4b9e0d7bda0 CHECK (last_progress_sha256 IS NULL OR length(last_progress_sha256) = 64 AND lower(last_progress_sha256) = last_progress_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(last_progress_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE TABLE collection_upload_provenance_pack_index_publications (\n\tcollection_id INTEGER NOT NULL,\n\tsequence VARCHAR(64) NOT NULL,\n\tdocument_json TEXT NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id, sequence),\n\tFOREIGN KEY(collection_id) REFERENCES collection_upload_provenance_pack_directories (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_pack_index_source CHECK (length(document_json) > 0 AND length(source_json) > 0),\n\tCONSTRAINT ck_sha256_3a6163e4f844e230 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_provenance_pack_pending ON collection_upload_provenance_pack_publications (collection_id, pack_id) WHERE receipt_json IS NULL",
)

POSTGRESQL_DDL += (
    "CREATE TABLE collection_upload_provenance_pack_directories (\n\tcollection_id BIGINT NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\tnext_sequence VARCHAR(64) NOT NULL,\n\tafter_pack_id VARCHAR(64),\n\thash_state TEXT NOT NULL,\n\tlast_progress_sha256 VARCHAR(64),\n\tcompletion_json TEXT,\n\tPRIMARY KEY (collection_id),\n\tFOREIGN KEY(collection_id) REFERENCES collection_uploads (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_pack_directory_source CHECK (length(source_json) > 0),\n\tCONSTRAINT ck_sha256_afa4ba56de5263e7 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_96726c65733153e9 CHECK (after_pack_id IS NULL OR length(after_pack_id) = 64 AND lower(after_pack_id) = after_pack_id AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(after_pack_id, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = ''),\n\tCONSTRAINT ck_sha256_afcbe4b9e0d7bda0 CHECK (last_progress_sha256 IS NULL OR length(last_progress_sha256) = 64 AND lower(last_progress_sha256) = last_progress_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(last_progress_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE TABLE collection_upload_provenance_pack_index_publications (\n\tcollection_id BIGINT NOT NULL,\n\tsequence VARCHAR(64) NOT NULL,\n\tdocument_json TEXT NOT NULL,\n\tsource_json TEXT NOT NULL,\n\tsource_sha256 VARCHAR(64) NOT NULL,\n\treceipt_json TEXT,\n\tprogress_receipt_json TEXT,\n\tPRIMARY KEY (collection_id, sequence),\n\tFOREIGN KEY(collection_id) REFERENCES collection_upload_provenance_pack_directories (collection_id) ON DELETE CASCADE,\n\tCONSTRAINT ck_provenance_pack_index_source CHECK (length(document_json) > 0 AND length(source_json) > 0),\n\tCONSTRAINT ck_sha256_3a6163e4f844e230 CHECK (length(source_sha256) = 64 AND lower(source_sha256) = source_sha256 AND replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(source_sha256, '0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', ''), 'a', ''), 'b', ''), 'c', ''), 'd', ''), 'e', ''), 'f', '') = '')\n)",
    "CREATE INDEX ix_provenance_pack_pending ON collection_upload_provenance_pack_publications (collection_id, pack_id) WHERE receipt_json IS NULL",
)
