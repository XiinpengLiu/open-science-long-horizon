PRAGMA foreign_keys = ON;
CREATE TABLE campaigns(
 id TEXT PRIMARY KEY, project_id TEXT NOT NULL, spec_json TEXT NOT NULL,
 state TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 0,
 next_wake INTEGER, graph_version INTEGER NOT NULL);
CREATE TABLE experiments(
 id TEXT PRIMARY KEY, campaign TEXT NOT NULL REFERENCES campaigns(id),
 spec_hash TEXT NOT NULL, spec_json TEXT NOT NULL, UNIQUE(campaign,spec_hash));
CREATE TABLE attempts(
 id TEXT PRIMARY KEY, experiment TEXT NOT NULL REFERENCES experiments(id),
 attempt_no INTEGER NOT NULL CHECK(attempt_no>0), state TEXT NOT NULL,
 cluster TEXT, job_id TEXT, submitted_at INTEGER, receipt_json TEXT,
 UNIQUE(experiment,attempt_no));
CREATE TABLE actions(
 id TEXT PRIMARY KEY, campaign TEXT NOT NULL REFERENCES campaigns(id),
 attempt TEXT REFERENCES attempts(id), kind TEXT NOT NULL,
 dedup_key TEXT NOT NULL UNIQUE, payload_hash TEXT NOT NULL,
 state TEXT NOT NULL, remote_id TEXT, result_json TEXT, updated_at INTEGER NOT NULL);
CREATE TABLE reservations(
 action TEXT PRIMARY KEY REFERENCES actions(id),
 gpu_seconds INTEGER NOT NULL CHECK(gpu_seconds>=0),
 model_calls INTEGER NOT NULL CHECK(model_calls>=0),
 state TEXT NOT NULL, actual_json TEXT);
CREATE TABLE approvals(
 id TEXT PRIMARY KEY, action TEXT NOT NULL REFERENCES actions(id),
 scope_hash TEXT NOT NULL, actor TEXT NOT NULL, decision TEXT NOT NULL,
 expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL);
CREATE TABLE artifacts(
 id TEXT PRIMARY KEY, attempt TEXT NOT NULL REFERENCES attempts(id),
 uri TEXT NOT NULL, sha256 TEXT NOT NULL, role TEXT NOT NULL,
 validation_json TEXT NOT NULL, UNIQUE(attempt,uri,sha256));
CREATE TABLE claims(
 id TEXT PRIMARY KEY, campaign TEXT NOT NULL REFERENCES campaigns(id),
 statement TEXT NOT NULL, status TEXT NOT NULL, scope_json TEXT NOT NULL);
CREATE TABLE evidence(
 claim_id TEXT NOT NULL REFERENCES claims(id),
 artifact TEXT NOT NULL REFERENCES artifacts(id),
 relation TEXT NOT NULL CHECK(relation IN ('supports','contradicts','inconclusive')),
 review_json TEXT NOT NULL, PRIMARY KEY(claim_id,artifact));
CREATE TABLE events(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, campaign TEXT NOT NULL REFERENCES campaigns(id),
 event_key TEXT NOT NULL UNIQUE, kind TEXT NOT NULL,
 body_json TEXT NOT NULL, created_at INTEGER NOT NULL);
CREATE INDEX due_campaigns ON campaigns(state,next_wake);
CREATE INDEX campaign_events ON events(campaign,seq);
CREATE INDEX pending_actions ON actions(campaign,state);
