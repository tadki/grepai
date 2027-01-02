package mcp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite" // pure-Go sqlite driver (FTS5 enabled)
)

// wtChunksFtsDDL is the lexical table the worktree lexical file is created
// with — byte-identical to litellm-gateway's _vendor/hybrid_search.py
// _open_db statement, so both builders produce interchangeable tables and the
// fts5 query path cannot tell them apart.
const wtChunksFtsDDL = "CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED, project UNINDEXED, content, tokenize='trigram')"

// wtFTSPathFor derives the shared worktree lexical file from the baseline
// lexical path: same directory, fixed file name (§SEE-1808 D4 — the path is
// never configured, so no workspace.yaml change is needed).
func wtFTSPathFor(baselineSqlitePath string) string {
	return filepath.Join(filepath.Dir(baselineSqlitePath), "worktrees_fts.sqlite")
}

// worktreeFTSSyncer maintains worktrees_fts.sqlite from the dedicated
// worktree tables: a per-second digest of chunk_version in
// grepai_worktree_registry detects which scopes changed, and only changed
// scopes are re-read and applied in small WAL transactions keyed by rowid
// (§SEE-1808 D5). The digest is persisted inside the SQLite file so a restart
// never triggers a full resync. After each sync pass the loop runs a bounded
// space-maintenance step so retired postings and free pages cannot grow the
// file without bound.
type worktreeFTSSyncer struct {
	dsn          string
	dbPath       string
	pollInterval time.Duration

	mu       sync.Mutex // serializes open/syncOnce/maintenance/stop
	db       *sql.DB    // long-lived write connection (rowid bookkeeping)
	pool     *pgxpool.Pool
	digest   map[string]wtFTSDigest
	stopChan chan struct{}
	stopOnce sync.Once // closes stopChan once, before stop waits for mu
	stopped  bool
	started  bool
	done     chan struct{}

	// healPending marks a lexical file written before the current ledger
	// generation: its first sync pass repairs the wt_fts_meta ledger, then
	// records the generation so a plain restart never re-scans (§SEE-1812
	// H3 §SPEC-030).
	healPending bool

	compactFloorStaleBytes int64           // zero falls back to the package defaults
	compactRatioPermille   int64           // zero falls back to the package default
	maint                  wtFTSMaintState // space maintenance state (poll loop goroutine)
}

// wtFtsLedgerGeneration is the current wt_fts_meta ledger generation. A file
// written before the §SPEC-030 fix carried ledger rows whose rowids dangled
// or had been reused by other scopes' rows; bumping the generation makes the
// first sync pass reconcile that damage exactly once.
const wtFtsLedgerGeneration = 2

type wtFTSDigest struct {
	version int64 // registry chunk_version; the sole change signal (small-table read)
}

func newWorktreeFTSSyncer(dsn, dbPath string) *worktreeFTSSyncer {
	return &worktreeFTSSyncer{
		dsn:                    dsn,
		dbPath:                 dbPath,
		pollInterval:           time.Second,
		digest:                 map[string]wtFTSDigest{},
		stopChan:               make(chan struct{}),
		done:                   make(chan struct{}),
		compactFloorStaleBytes: wtFTSCompactFloorStaleBytes,
		compactRatioPermille:   wtFTSCompactRatioPermille,
	}
}

// open creates the SQLite file (WAL + vendor-shaped schema + bookkeeping
// tables), loads the persisted digest, and connects to Postgres.
func (s *worktreeFTSSyncer) open(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db != nil {
		return nil
	}

	db, err := openWorktreeLexicalFile(ctx, s.dbPath)
	if err != nil {
		return err
	}

	pool, err := pgxpool.New(ctx, s.dsn)
	if err != nil {
		db.Close()
		return fmt.Errorf("failed to connect to postgres for lexical sync: %w", err)
	}

	s.db = db
	s.pool = pool
	if err := s.loadDigestAndLedgerLocked(ctx); err != nil {
		s.pool.Close()
		s.db.Close()
		s.db = nil
		return err
	}
	return nil
}

// openWorktreeLexicalFile opens (creating when missing) the lexical SQLite file
// with its WAL mode, vendor-shaped table and bookkeeping tables, without needing
// Postgres. Callers own the returned handle. A brand-new file is switched to
// incremental auto-vacuum before its first table exists, so maintenance can
// hand freed pages back to the filesystem; an existing file is never rewritten
// here.
// wtLexicalFileDSN is how the lexical file is opened. busy_timeout lets a
// writer wait out another connection's brief WAL write lock instead of failing
// the sync pass outright; the WAL size limit keeps a merge or vacuum pass from
// leaving a multi-gigabyte -wal file.
func wtLexicalFileDSN(dbPath string) string {
	return "file:" + dbPath + "?_pragma=busy_timeout(3000)&_pragma=journal_size_limit(" + strconv.FormatInt(wtFTSWalSizeLimitBytes, 10) + ")"
}

// wtLexicalBootstrapStmts brings a lexical file up to the current schema.
// WAL from the very first moment: writers never block readers (§D4).
func wtLexicalBootstrapStmts(isNew bool) []string {
	stmts := []string{`PRAGMA journal_mode=wal`}
	if isNew {
		stmts = []string{`PRAGMA auto_vacuum=INCREMENTAL`, `PRAGMA journal_mode=wal`}
	}
	return append(stmts,
		wtChunksFtsDDL,
		`CREATE TABLE IF NOT EXISTS wt_fts_meta (chunk_key TEXT PRIMARY KEY, project_id TEXT NOT NULL, rowid INTEGER NOT NULL, sha TEXT NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS idx_wt_fts_meta_project ON wt_fts_meta(project_id)`,
		`CREATE TABLE IF NOT EXISTS wt_sync_digest (project_id TEXT PRIMARY KEY, chunk_version INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS wt_fts_ledger (id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER NOT NULL)`,
		wtFTSSpaceDDL,
		`INSERT OR IGNORE INTO wt_fts_space (id) VALUES (1)`,
	)
}

func openWorktreeLexicalFile(ctx context.Context, dbPath string) (*sql.DB, error) {
	// The lexical file lives next to the baseline one; create the directory
	// if it is missing so first use does not depend on deployment history.
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o750); err != nil {
		return nil, fmt.Errorf("failed to create lexical file directory for %s: %w", dbPath, err)
	}
	isNew, err := wtFTSFileIsNewOrEmpty(dbPath)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", wtLexicalFileDSN(dbPath))
	if err != nil {
		return nil, fmt.Errorf("failed to open worktree lexical file %s: %w", dbPath, err)
	}
	// auto_vacuum only reaches the file header when the tables are created on
	// the same connection that set it, so the whole bootstrap runs pinned.
	conn, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to pin lexical bootstrap connection for %s: %w", dbPath, err)
	}
	for _, stmt := range wtLexicalBootstrapStmts(isNew) {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			_ = conn.Close()
			db.Close()
			return nil, fmt.Errorf("failed to initialize worktree lexical file %s: %w", dbPath, err)
		}
	}
	_ = conn.Close()

	// R1 reshaped wt_sync_digest; a file written before that would fail every
	// digest query. Detect the old shape and rebuild the bookkeeping table —
	// losing only the skip-unchanged optimization for one pass, never any
	// lexical data (§SEE-1808 R2 LOW-4).
	if err := migrateWtSyncDigestSchema(ctx, db, dbPath); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// loadDigestAndLedgerLocked loads the persisted digest and the ledger heal state.
func (s *worktreeFTSSyncer) loadDigestAndLedgerLocked(ctx context.Context) error {
	if err := s.loadDigestLocked(ctx); err != nil {
		return err
	}
	generation, err := s.loadLedgerGenerationLocked(ctx)
	if err != nil {
		return err
	}
	s.healPending = generation < wtFtsLedgerGeneration
	return nil
}

// loadLedgerGenerationLocked reads the persisted ledger generation; a file
// without a recorded generation predates the ledger bookkeeping (generation 0).
func (s *worktreeFTSSyncer) loadLedgerGenerationLocked(ctx context.Context) (int, error) {
	var generation int
	err := s.db.QueryRowContext(ctx, `SELECT generation FROM wt_fts_ledger WHERE id = 1`).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to read lexical ledger generation from %s: %w", s.dbPath, err)
	}
	return generation, nil
}

// healWtFtsLedgerLocked repairs a pre-generation ledger exactly once: ledger
// rows whose rowid no longer points at their own project's live lexical row
// (dangling rowids from pre-§SPEC-030 deletes, rowids reused by other scopes'
// rows) are dropped, and the persisted digest is cleared so every scope runs
// one full delta afterwards — whatever the ledger lost is re-read from
// Postgres by content hash. The generation marker then keeps plain restarts
// from ever re-scanning (§SEE-1808 §SPEC-007).
func (s *worktreeFTSSyncer) healWtFtsLedgerLocked(ctx context.Context) error {
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM wt_fts_meta WHERE rowid IN (
			SELECT m.rowid FROM wt_fts_meta m
			LEFT JOIN chunks_fts c ON c.rowid = m.rowid AND c.project = m.project_id
			WHERE c.rowid IS NULL
		)`)
	if err != nil {
		return fmt.Errorf("failed to heal wt_fts_meta ledger in %s: %w", s.dbPath, err)
	}
	if removed, _ := res.RowsAffected(); removed > 0 {
		log.Printf("worktree lexical syncer: healed wt_fts_meta ledger (generation %d): removed %s stale rows", wtFtsLedgerGeneration, strconv.FormatInt(removed, 10))
	}
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO wt_fts_ledger (id, generation) VALUES (1, ?)
		 ON CONFLICT(id) DO UPDATE SET generation = excluded.generation`, wtFtsLedgerGeneration); err != nil {
		return fmt.Errorf("failed to record lexical ledger generation in %s: %w", s.dbPath, err)
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM wt_sync_digest`); err != nil {
		return fmt.Errorf("failed to clear lexical digest for healing in %s: %w", s.dbPath, err)
	}
	s.digest = map[string]wtFTSDigest{}
	return nil
}

// migrateWtSyncDigestSchema detects a wt_sync_digest written before the R1
// reshape (no chunk_version column), which would fail every digest query,
// and rebuilds the bookkeeping table — losing only the skip-unchanged
// optimization for one pass, never any lexical data (§SEE-1808 R2 LOW-4).
func migrateWtSyncDigestSchema(ctx context.Context, db *sql.DB, dbPath string) error {
	infoRows, err := db.QueryContext(ctx, `PRAGMA table_info(wt_sync_digest)`)
	if err != nil {
		return fmt.Errorf("failed to inspect wt_sync_digest in %s: %w", dbPath, err)
	}
	hasVersion := false
	for infoRows.Next() {
		var cid int
		var name, colType string
		var notNull, pk int
		var dflt sql.NullString
		if err := infoRows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			infoRows.Close()
			return fmt.Errorf("failed to scan wt_sync_digest schema in %s: %w", dbPath, err)
		}
		if name == "chunk_version" {
			hasVersion = true
		}
	}
	infoRows.Close()
	if err := infoRows.Err(); err != nil {
		return fmt.Errorf("failed to iterate wt_sync_digest schema in %s: %w", dbPath, err)
	}
	if !hasVersion {
		if _, err := db.ExecContext(ctx, `DROP TABLE wt_sync_digest`); err != nil {
			return fmt.Errorf("failed to drop outdated wt_sync_digest in %s: %w", dbPath, err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE wt_sync_digest (project_id TEXT PRIMARY KEY, chunk_version INTEGER NOT NULL DEFAULT 0)`); err != nil {
			return fmt.Errorf("failed to rebuild wt_sync_digest in %s: %w", dbPath, err)
		}
		log.Printf("worktree lexical syncer: rebuilt wt_sync_digest from the pre-R1 shape")
	}
	return nil
}

// loadDigestLocked reads the persisted per-scope digest so a restarted
// process skips unchanged scopes instead of resyncing everything.
func (s *worktreeFTSSyncer) loadDigestLocked(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `SELECT project_id, chunk_version FROM wt_sync_digest`)
	if err != nil {
		return fmt.Errorf("failed to load lexical sync digest: %w", err)
	}
	defer rows.Close()
	digest := map[string]wtFTSDigest{}
	for rows.Next() {
		var projectID string
		var d wtFTSDigest
		if err := rows.Scan(&projectID, &d.version); err != nil {
			return fmt.Errorf("failed to scan lexical sync digest: %w", err)
		}
		digest[projectID] = d
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate lexical sync digest: %w", err)
	}
	s.digest = digest
	return nil
}

// start launches the background poll loop (one sync pass per pollInterval).
// It returns immediately; failures inside the loop are logged, never fatal —
// the next tick retries. Maintenance uses a context canceled by stopChan or
// loop exit so stop() interrupts a running VACUUM/merge instead of waiting.
func (s *worktreeFTSSyncer) start() {
	s.mu.Lock()
	if s.stopped || s.db == nil || s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()
	maintCtx, maintCancel := s.newMaintenanceContext()
	go func() {
		defer close(s.done)
		defer maintCancel()
		ticker := time.NewTicker(s.pollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopChan:
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				if err := s.syncOnce(ctx); err != nil {
					log.Printf("worktree lexical sync pass failed: %v", err)
				}
				cancel()
				s.maintainStep(maintCtx)
			}
		}
	}()
}

func (s *worktreeFTSSyncer) stop() {
	// Signal first, without s.mu: maintenance holds the mutex while its
	// context cancellation is what makes it release the lock promptly.
	if s.stopChan != nil {
		s.stopOnce.Do(func() { close(s.stopChan) })
	}
	s.mu.Lock()
	if s.stopped || s.db == nil {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	wasStarted := s.started
	pool, db := s.pool, s.db
	s.mu.Unlock()

	if wasStarted {
		<-s.done // the poll loop exits before its resources are closed
	}
	if pool != nil {
		pool.Close()
	}
	db.Close()
}

func (s *worktreeFTSSyncer) close() error {
	s.stop()
	return nil
}

// syncOnce runs one reconcile pass. The change signal is the per-scope
// chunk_version kept in the small registry table (bumped by every chunk
// write) — the per-second digest therefore never reads the chunk heap
// (§SEE-1808 R1 MEDIUM-3). A failing scope is logged and skipped so one bad
// scope cannot stall the others (R1 LOW); its digest is not recorded, so the
// next pass retries it.
func (s *worktreeFTSSyncer) syncOnce(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return fmt.Errorf("worktree lexical syncer is not open")
	}
	if s.pool == nil {
		return fmt.Errorf("worktree lexical syncer has no postgres pool")
	}

	if s.healPending {
		if err := s.healWtFtsLedgerLocked(ctx); err != nil {
			return err
		}
		s.healPending = false
	}

	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(`SELECT project_id, chunk_version FROM %s`, store.WorktreeRegistryTable))
	if err != nil {
		return fmt.Errorf("failed to read worktree chunk version digest: %w", err)
	}
	current := map[string]wtFTSDigest{}
	for rows.Next() {
		var projectID string
		var d wtFTSDigest
		if err := rows.Scan(&projectID, &d.version); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan worktree chunk version digest: %w", err)
		}
		current[projectID] = d
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate worktree chunk version digest: %w", err)
	}

	// Scopes that vanished from the registry lose their lexical rows.
	for projectID := range s.digest {
		if _, alive := current[projectID]; !alive {
			if err := s.removeScopeLocked(ctx, projectID); err != nil {
				log.Printf("worktree lexical sync: cleanup of vanished scope %q failed: %v", projectID, err)
				continue
			}
			delete(s.digest, projectID)
			if _, err := s.db.ExecContext(ctx, `DELETE FROM wt_sync_digest WHERE project_id = ?`, projectID); err != nil {
				log.Printf("worktree lexical sync: clearing digest row for %q failed: %v", projectID, err)
			}
		}
	}

	for projectID, d := range current {
		prev, seen := s.digest[projectID]
		if seen && prev == d {
			continue
		}
		if err := s.syncScopeLocked(ctx, projectID); err != nil {
			// Record nothing for this scope: the next pass retries it, and
			// the other scopes keep syncing.
			log.Printf("worktree lexical sync: scope %q failed, will retry: %v", projectID, err)
			continue
		}
		s.digest[projectID] = d
		if _, err := s.db.ExecContext(ctx,
			`INSERT INTO wt_sync_digest (project_id, chunk_version) VALUES (?, ?)
			 ON CONFLICT(project_id) DO UPDATE SET chunk_version = excluded.chunk_version`,
			projectID, d.version); err != nil {
			log.Printf("worktree lexical sync: persisting digest for %q failed: %v", projectID, err)
		}
	}
	return nil
}

// syncScopeLocked applies one scope's delta: rows are compared by content
// hash, removals and rewrites go through the bookkept SQLite rowid (never a
// full-scan delete on an UNINDEXED column), and statements commit in
// transactions of at most 500 rows.
func (s *worktreeFTSSyncer) syncScopeLocked(ctx context.Context, projectID string) error {
	desired, err := s.readWorktreeChunkRows(ctx, projectID)
	if err != nil {
		return err
	}
	meta, err := s.readWtFtsMeta(ctx, projectID)
	if err != nil {
		return err
	}
	inserts, updates, deletes := classifyWtFtsDelta(desired, meta)
	return s.applyWtFtsDelta(ctx, projectID, inserts, updates, deletes)
}

// wtFtsRow is one desired lexical row read from the scope's chunk table;
// sha carries the content hash the bookkeeping compares before rewriting.
type wtFtsRow struct {
	id        string
	filePath  string
	startLine int
	endLine   int
	content   string
	sha       string
}

// wtFtsMetaRow is the bookkeeping kept for one live lexical row: the SQLite
// rowid to delete through and the content hash it was written with.
type wtFtsMetaRow struct {
	rowid int64
	sha   string
}

// readWorktreeChunkRows reads the scope's desired rows from its dedicated
// chunk table, each with its content hash.
func (s *worktreeFTSSyncer) readWorktreeChunkRows(ctx context.Context, projectID string) (map[string]wtFtsRow, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, file_path, start_line, end_line, content FROM grepai_worktree_chunks WHERE project_id = $1`, projectID)
	if err != nil {
		return nil, fmt.Errorf("failed to read worktree rows for %q: %w", projectID, err)
	}
	desired := map[string]wtFtsRow{}
	for rows.Next() {
		var r wtFtsRow
		if err := rows.Scan(&r.id, &r.filePath, &r.startLine, &r.endLine, &r.content); err != nil {
			rows.Close()
			return nil, fmt.Errorf("failed to scan worktree row for %q: %w", projectID, err)
		}
		sum := sha256.Sum256([]byte(r.content))
		r.sha = hex.EncodeToString(sum[:])
		desired[r.id] = r
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate worktree rows for %q: %w", projectID, err)
	}
	return desired, nil
}

// readWtFtsMeta reads the bookkeeping for the scope's live lexical rows.
func (s *worktreeFTSSyncer) readWtFtsMeta(ctx context.Context, projectID string) (map[string]wtFtsMetaRow, error) {
	meta := map[string]wtFtsMetaRow{}
	metaRows, err := s.db.QueryContext(ctx, `SELECT chunk_key, rowid, sha FROM wt_fts_meta WHERE project_id = ?`, projectID)
	if err != nil {
		return nil, fmt.Errorf("failed to read lexical meta for %q: %w", projectID, err)
	}
	for metaRows.Next() {
		var key string
		var m wtFtsMetaRow
		if err := metaRows.Scan(&key, &m.rowid, &m.sha); err != nil {
			metaRows.Close()
			return nil, fmt.Errorf("failed to scan lexical meta for %q: %w", projectID, err)
		}
		meta[key] = m
	}
	metaRows.Close()
	if err := metaRows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate lexical meta for %q: %w", projectID, err)
	}
	return meta, nil
}

// classifyWtFtsDelta splits the desired rows against the bookkeeping into
// inserts, rewrites (delete old rowid + insert) and pure deletes, so each
// transaction stays under the batch cap.
func classifyWtFtsDelta(desired map[string]wtFtsRow, meta map[string]wtFtsMetaRow) (inserts, updates []wtFtsRow, deletes []int64) {
	for key, want := range desired {
		m, exists := meta[key]
		if !exists {
			inserts = append(inserts, want)
		} else if m.sha != want.sha {
			updates = append(updates, want)
			deletes = append(deletes, m.rowid)
		}
	}
	for key, m := range meta {
		if _, alive := desired[key]; !alive {
			deletes = append(deletes, m.rowid)
		}
	}
	return inserts, updates, deletes
}

// wtDeleteOwnedLexicalRow deletes one scope's lexical row and its ledger row
// inside the caller's transaction and returns the content byte length of the
// lexical row it removed (0 when nothing was deleted). The rowid is only
// pointed at chunks_fts when the row there still belongs to this project — a
// stale ledger rowid whose slot was reused by another scope's row must never
// delete that other scope's row (§SEE-1812 H3 §SPEC-030); it only drops the
// stale ledger row.
func wtDeleteOwnedLexicalRow(ctx context.Context, tx *sql.Tx, projectID string, rowid int64) (int64, error) {
	var project string
	var contentBytes int64
	err := tx.QueryRowContext(ctx, `SELECT project, octet_length(content) FROM chunks_fts WHERE rowid = ?`, rowid).Scan(&project, &contentBytes)
	deletedBytes := int64(0)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// Dangling ledger rowid: the lexical row is already gone.
	case err != nil:
		return 0, fmt.Errorf("failed to read lexical row owner (rowid %d) for %q: %w", rowid, projectID, err)
	case project == projectID:
		if _, err := tx.ExecContext(ctx, `DELETE FROM chunks_fts WHERE rowid = ?`, rowid); err != nil {
			return 0, fmt.Errorf("failed to delete lexical row (rowid %d) for %q: %w", rowid, projectID, err)
		}
		deletedBytes = contentBytes
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM wt_fts_meta WHERE project_id = ? AND rowid = ?`, projectID, rowid); err != nil {
		return 0, fmt.Errorf("failed to delete lexical ledger row (rowid %d) for %q: %w", rowid, projectID, err)
	}
	return deletedBytes, nil
}

// wtFtsWriteBatchSize bounds the rows one lexical write transaction touches.
const wtFtsWriteBatchSize = 500

// inWtFtsBatches calls fn on consecutive slices of at most wtFtsWriteBatchSize
// items and stops at the first failing batch.
func inWtFtsBatches[T any](items []T, fn func(batch []T) error) error {
	for start := 0; start < len(items); start += wtFtsWriteBatchSize {
		end := min(start+wtFtsWriteBatchSize, len(items))
		if err := fn(items[start:end]); err != nil {
			return err
		}
	}
	return nil
}

// writeLexicalBatch runs fn in one transaction; op names it in errors.
func (s *worktreeFTSSyncer) writeLexicalBatch(ctx context.Context, projectID, op string, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin %s for %q: %w", op, projectID, err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit %s for %q: %w", op, projectID, err)
	}
	return nil
}

// insertWtFtsLexicalRow adds one lexical row and its bookkeeping row.
func insertWtFtsLexicalRow(ctx context.Context, tx *sql.Tx, projectID string, r wtFtsRow) error {
	res, err := tx.ExecContext(ctx,
		`INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		r.id, r.filePath, r.startLine, r.endLine, projectID, r.content)
	if err != nil {
		return fmt.Errorf("failed to insert lexical row %q for %q: %w", r.id, projectID, err)
	}
	rowid, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("failed to read lexical rowid for %q: %w", r.id, err)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?, ?, ?, ?)
		 ON CONFLICT(chunk_key) DO UPDATE SET rowid = excluded.rowid, sha = excluded.sha`,
		r.id, projectID, rowid, r.sha); err != nil {
		return fmt.Errorf("failed to bookkeep lexical row %q for %q: %w", r.id, projectID, err)
	}
	return nil
}

// deleteWtFtsLexicalRows removes one batch of lexical rows by their bookkept
// rowids and accounts the content bytes inside the same transaction.
func deleteWtFtsLexicalRows(ctx context.Context, tx *sql.Tx, projectID string, rowids []int64) error {
	var deletedBytes int64
	for _, rowid := range rowids {
		n, err := wtDeleteOwnedLexicalRow(ctx, tx, projectID, rowid)
		if err != nil {
			return err
		}
		deletedBytes += n
	}
	return wtFTSAccountDeletedTx(ctx, tx, deletedBytes)
}

// applyWtFtsDelta writes the classified delta in transactions of at most 500
// rows. Deletes go first, in rowid batches — a rewrite is delete+insert, so the
// delete pass must land before the insert pass re-adds the key.
func (s *worktreeFTSSyncer) applyWtFtsDelta(ctx context.Context, projectID string, inserts, updates []wtFtsRow, deletes []int64) error {
	if err := inWtFtsBatches(deletes, func(batch []int64) error {
		return s.writeLexicalBatch(ctx, projectID, "lexical batch", func(tx *sql.Tx) error {
			return deleteWtFtsLexicalRows(ctx, tx, projectID, batch)
		})
	}); err != nil {
		return err
	}
	insertBatch := func(batch []wtFtsRow) error {
		return s.writeLexicalBatch(ctx, projectID, "lexical batch", func(tx *sql.Tx) error {
			for _, r := range batch {
				if err := insertWtFtsLexicalRow(ctx, tx, projectID, r); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := inWtFtsBatches(updates, insertBatch); err != nil {
		return err
	}
	return inWtFtsBatches(inserts, insertBatch)
}

// removeScopeLocked deletes every lexical row and meta row of one scope.
func (s *worktreeFTSSyncer) removeScopeLocked(ctx context.Context, projectID string) error {
	metaRows, err := s.db.QueryContext(ctx, `SELECT rowid FROM wt_fts_meta WHERE project_id = ?`, projectID)
	if err != nil {
		return fmt.Errorf("failed to read lexical meta for removed scope %q: %w", projectID, err)
	}
	var rowids []int64
	for metaRows.Next() {
		var rowid int64
		if err := metaRows.Scan(&rowid); err != nil {
			metaRows.Close()
			return fmt.Errorf("failed to scan lexical meta for removed scope %q: %w", projectID, err)
		}
		rowids = append(rowids, rowid)
	}
	metaRows.Close()
	if err := metaRows.Err(); err != nil {
		return fmt.Errorf("failed to iterate lexical meta for removed scope %q: %w", projectID, err)
	}

	if err := inWtFtsBatches(rowids, func(batch []int64) error {
		return s.writeLexicalBatch(ctx, projectID, "lexical cleanup", func(tx *sql.Tx) error {
			if err := deleteWtFtsLexicalRows(ctx, tx, projectID, batch); err != nil {
				return fmt.Errorf("failed to delete lexical rows for removed scope %q: %w", projectID, err)
			}
			return nil
		})
	}); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM wt_fts_meta WHERE project_id = ?`, projectID); err != nil {
		return fmt.Errorf("failed to clear lexical meta for removed scope %q: %w", projectID, err)
	}
	return nil
}

// Process-wide singleton: the first worktree query opens and starts the
// syncer; subsequent queries reuse it (§SEE-1808 D5 — one embedded loop per
// mcp-serve process, lazily started).
var (
	wtFtsMu      sync.Mutex
	wtFtsShared  *worktreeFTSSyncer
	wtFtsStarted bool
)

// ensureWorktreeFTSSyncer returns the process singleton, opening and starting
// it on first use. An error is returned (not cached) so a transient Postgres
// hiccup retries on the next query.
func ensureWorktreeFTSSyncer(dsn, dbPath string) (*worktreeFTSSyncer, error) {
	wtFtsMu.Lock()
	defer wtFtsMu.Unlock()
	if wtFtsStarted {
		return wtFtsShared, nil
	}
	s := newWorktreeFTSSyncer(dsn, dbPath)
	if err := s.open(context.Background()); err != nil {
		return nil, err
	}
	s.start()
	wtFtsShared = s
	wtFtsStarted = true
	return s, nil
}
