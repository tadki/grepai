package store

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"
)

// Worktree indexes live in these dedicated tables of the same Postgres
// database the baseline workspace uses. Keeping worktree rows out of the
// baseline chunks/documents tables is what makes the external hybrid_search
// sync (a filterless full-table pull of `chunks`) permanently blind to
// worktrees, so those two baseline tables must never gain worktree rows or
// DDL from this file.
const (
	WorktreeChunksTable    = "grepai_worktree_chunks"
	WorktreeDocumentsTable = "grepai_worktree_documents"
	WorktreeRegistryTable  = "grepai_worktree_registry"
)

// WorktreePostgresStore is the per-worktree vector store: identical call
// shapes to PostgresStore, but every read and write is scoped to the
// dedicated worktree tables with project_id = the worktree root path.
type WorktreePostgresStore struct {
	pool                    *pgxpool.Pool
	projectID               string
	dimensions              int
	embeddingCacheNamespace string
}

func NewWorktreePostgresStore(ctx context.Context, dsn string, projectID string, vectorDimensions int, embeddingCacheNamespace ...string) (*WorktreePostgresStore, error) {
	store, err := newWorktreePostgresStorePool(ctx, dsn, projectID, vectorDimensions, embeddingCacheNamespace...)
	if err != nil {
		return nil, err
	}
	if err := ensureWorktreeSchemaOnce(ctx, store.pool, vectorDimensions, dsn); err != nil {
		store.pool.Close()
		return nil, err
	}
	return store, nil
}

// NewWorktreePostgresReadStore opens a worktree store for query paths without
// ensureWorktreeSchemaOnce, so even the first query in a process never issues
// worktree DDL. Ping preserves the eager connectivity check for callers.
func NewWorktreePostgresReadStore(ctx context.Context, dsn string, projectID string, vectorDimensions int, embeddingCacheNamespace ...string) (*WorktreePostgresStore, error) {
	store, err := newWorktreePostgresStorePool(ctx, dsn, projectID, vectorDimensions, embeddingCacheNamespace...)
	if err != nil {
		return nil, err
	}
	if err := store.pool.Ping(ctx); err != nil {
		store.pool.Close()
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}
	return store, nil
}

func newWorktreePostgresStorePool(ctx context.Context, dsn string, projectID string, vectorDimensions int, embeddingCacheNamespace ...string) (*WorktreePostgresStore, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}
	cacheNamespace := fmt.Sprintf("embedding-cache-v2:dimensions=%d", vectorDimensions)
	if len(embeddingCacheNamespace) > 0 {
		cacheNamespace = embeddingCacheNamespace[0]
	}
	return &WorktreePostgresStore{
		pool:                    pool,
		projectID:               projectID,
		dimensions:              vectorDimensions,
		embeddingCacheNamespace: cacheNamespace,
	}, nil
}

// wtSchemaKey identifies one worktree schema shape per process: the same DSN
// with the same vector dimensions always gets the same DDL.
type wtSchemaKey struct {
	dsn        string
	dimensions int
}

var (
	wtSchemaEnsureMu sync.Mutex
	wtSchemaEnsured  = map[wtSchemaKey]bool{}
)

// ensureWorktreeSchemaOnce runs ensureWorktreeSchema once per process per
// (DSN, dimensions): every store open used to repeat the DDL round trips —
// and their lock windows against hot tables — with no information gain after
// the first. A failed ensure is never cached, so the next open retries.
func ensureWorktreeSchemaOnce(ctx context.Context, pool *pgxpool.Pool, dimensions int, dsn string) error {
	key := wtSchemaKey{dsn: dsn, dimensions: dimensions}
	wtSchemaEnsureMu.Lock()
	if wtSchemaEnsured[key] {
		wtSchemaEnsureMu.Unlock()
		return nil
	}
	wtSchemaEnsureMu.Unlock()

	if err := ensureWorktreeSchema(ctx, pool, dimensions); err != nil {
		return err
	}
	wtSchemaEnsureMu.Lock()
	wtSchemaEnsured[key] = true
	wtSchemaEnsureMu.Unlock()
	return nil
}

// ensureWorktreeSchema creates the three worktree tables if they are missing.
// It never touches the baseline chunks/documents tables: the CREATE statements
// name only the worktree tables, so the external baseline sync keeps reading a
// pristine corpus.
func ensureWorktreeSchema(ctx context.Context, pool *pgxpool.Pool, dimensions int) error {
	queries := []string{
		`CREATE EXTENSION IF NOT EXISTS vector`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id TEXT NOT NULL,
			project_id TEXT NOT NULL,
			file_path TEXT NOT NULL,
			start_line INTEGER NOT NULL,
			end_line INTEGER NOT NULL,
			content TEXT NOT NULL,
			vector vector(%d),
			hash TEXT NOT NULL,
			content_hash TEXT DEFAULT '',
			embedding_cache_namespace TEXT NOT NULL DEFAULT '',
			updated_at TIMESTAMP NOT NULL,
			PRIMARY KEY (project_id, id)
		)`, WorktreeChunksTable, dimensions),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_%s_project ON %s(project_id)`, WorktreeChunksTable, WorktreeChunksTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_%s_file ON %s(project_id, file_path)`, WorktreeChunksTable, WorktreeChunksTable),
		// Same-shape partial index as the baseline chunks table so the
		// content-hash embedding-cache lookups stop scanning the whole scope
		// (§SEE-1808 H2 §SPEC-022).
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_%s_content_cache ON %s(project_id, content_hash, embedding_cache_namespace) WHERE content_hash != ''`, WorktreeChunksTable, WorktreeChunksTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			path TEXT NOT NULL,
			project_id TEXT NOT NULL,
			hash TEXT NOT NULL,
			mod_time TIMESTAMP NOT NULL,
			chunk_ids TEXT[] NOT NULL,
			PRIMARY KEY (project_id, path)
		)`, WorktreeDocumentsTable),
	}
	for _, query := range queries {
		if _, err := pool.Exec(ctx, query); err != nil {
			return fmt.Errorf("failed to execute worktree schema query: %w", err)
		}
	}
	return ensureWorktreeRegistryTable(ctx, pool)
}

// ensureWorktreeRegistryTable creates only the lifecycle registry table.
func ensureWorktreeRegistryTable(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		project_id TEXT PRIMARY KEY,
		state TEXT NOT NULL,
		last_used_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		chunk_version BIGINT NOT NULL DEFAULT 0
	)`, WorktreeRegistryTable))
	if err != nil {
		return fmt.Errorf("failed to create worktree registry table: %w", err)
	}
	// Upgrade path for tables created before chunk_version existed: the
	// lexical syncer's per-second digest reads this column from the small
	// registry instead of scanning the chunk heap (§SEE-1808 R1 MEDIUM-3).
	if _, err := pool.Exec(ctx, fmt.Sprintf(
		`ALTER TABLE %s ADD COLUMN IF NOT EXISTS chunk_version BIGINT NOT NULL DEFAULT 0`, WorktreeRegistryTable)); err != nil {
		return fmt.Errorf("failed to add chunk_version to worktree registry table: %w", err)
	}
	return nil
}

// DocumentSummary is the per-document metadata the reconcile engine needs to
// decide freshness without a point query per file (§SEE-1808 H2-R1
// §SPEC-025): the stored content hash and the chunk count.
type DocumentSummary struct {
	Hash       string
	ChunkCount int
}

// ListDocumentSummaries returns every document of this scope in one query.
// The reconcile pass loads it once so its per-file decisions cost no point
// queries as the tree grows.
func (s *WorktreePostgresStore) ListDocumentSummaries(ctx context.Context) (map[string]DocumentSummary, error) {
	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(`SELECT path, hash, COALESCE(array_length(chunk_ids, 1), 0) FROM %s WHERE project_id = $1`, WorktreeDocumentsTable),
		s.projectID,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list document summaries: %w", err)
	}
	defer rows.Close()

	out := make(map[string]DocumentSummary)
	for rows.Next() {
		var path string
		var summary DocumentSummary
		if err := rows.Scan(&path, &summary.Hash, &summary.ChunkCount); err != nil {
			return nil, fmt.Errorf("failed to scan document summary: %w", err)
		}
		out[path] = summary
	}
	return out, rows.Err()
}

// Registry returns a registry accessor sharing this store's connection pool.
func (s *WorktreePostgresStore) Registry() *WorktreeRegistry {
	return &WorktreeRegistry{pool: s.pool}
}

// bumpChunkVersion records that this scope's chunk rows changed so the
// lexical syncer's registry-digest (which never reads the chunk heap) picks
// the scope up, in ONE round trip: the upsert creates the registry row for a
// direct store write without prior lifecycle contact ("chunks exist ⇒ digest
// sees the scope"), and for an existing row it touches only chunk_version and
// updated_at — never state or last_used_at, which belong to the lifecycle.
func (s *WorktreePostgresStore) bumpChunkVersion(ctx context.Context, projectID string) error {
	_, err := s.pool.Exec(ctx,
		fmt.Sprintf(`INSERT INTO %s (project_id, state, last_used_at, updated_at, chunk_version)
		VALUES ($1, $2, $3, $3, 1)
		ON CONFLICT (project_id) DO UPDATE SET
			chunk_version = %s.chunk_version + 1,
			updated_at = $3`, WorktreeRegistryTable, WorktreeRegistryTable),
		projectID, WorktreeStatePending, time.Now(),
	)
	if err != nil {
		return fmt.Errorf("failed to bump chunk version for %q: %w", projectID, err)
	}
	return nil
}

func (s *WorktreePostgresStore) SaveChunks(ctx context.Context, chunks []Chunk) error {
	if len(chunks) == 0 {
		return nil
	}

	batch := &pgx.Batch{}

	for _, chunk := range chunks {
		vec := pgvector.NewVector(chunk.Vector)
		batch.Queue(
			fmt.Sprintf(`INSERT INTO %s (id, project_id, file_path, start_line, end_line, content, vector, hash, content_hash, embedding_cache_namespace, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (project_id, id) DO UPDATE SET
				file_path = EXCLUDED.file_path,
				start_line = EXCLUDED.start_line,
				end_line = EXCLUDED.end_line,
				content = EXCLUDED.content,
				vector = EXCLUDED.vector,
				hash = EXCLUDED.hash,
				content_hash = EXCLUDED.content_hash,
				embedding_cache_namespace = EXCLUDED.embedding_cache_namespace,
				updated_at = EXCLUDED.updated_at`, WorktreeChunksTable),
			chunk.ID, s.projectID, chunk.FilePath, chunk.StartLine, chunk.EndLine,
			chunk.Content, vec, chunk.Hash, chunk.ContentHash, s.embeddingCacheNamespace, chunk.UpdatedAt,
		)
	}

	results := s.pool.SendBatch(ctx, batch)
	defer results.Close()

	for range chunks {
		if _, err := results.Exec(); err != nil {
			return fmt.Errorf("failed to save chunk: %w", err)
		}
	}

	return s.bumpChunkVersion(ctx, s.projectID)
}

func (s *WorktreePostgresStore) DeleteByFile(ctx context.Context, filePath string) error {
	_, err := s.pool.Exec(ctx,
		fmt.Sprintf(`DELETE FROM %s WHERE project_id = $1 AND file_path = $2`, WorktreeChunksTable),
		s.projectID, filePath,
	)
	if err != nil {
		return fmt.Errorf("failed to delete chunks: %w", err)
	}
	return s.bumpChunkVersion(ctx, s.projectID)
}

func (s *WorktreePostgresStore) Search(ctx context.Context, queryVector []float32, limit int, opts SearchOptions) ([]SearchResult, error) {
	vec := pgvector.NewVector(queryVector)

	query := fmt.Sprintf(`SELECT id, file_path, start_line, end_line, content, vector, hash, updated_at,
		1 - (vector <=> $1) as score
		FROM %s
		WHERE project_id = $2`, WorktreeChunksTable)

	args := []interface{}{vec, s.projectID}
	nextParam := 3

	if opts.PathPrefix != "" {
		query += ` AND file_path LIKE $` + fmt.Sprintf("%d", nextParam)
		args = append(args, opts.PathPrefix+"%")
		nextParam++
	}

	query += ` ORDER BY vector <=> $1
	LIMIT $` + fmt.Sprintf("%d", nextParam)
	args = append(args, limit)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to search: %w", err)
	}
	defer rows.Close()

	var results []SearchResult
	for rows.Next() {
		var chunk Chunk
		var vec pgvector.Vector
		var score float32

		if err := rows.Scan(
			&chunk.ID, &chunk.FilePath, &chunk.StartLine, &chunk.EndLine,
			&chunk.Content, &vec, &chunk.Hash, &chunk.UpdatedAt, &score,
		); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		chunk.Vector = vec.Slice()
		results = append(results, SearchResult{
			Chunk: chunk,
			Score: score,
		})
	}

	return results, rows.Err()
}

// SubstringSearch implements the optional SubstringSearcher interface with the
// same shape (and SQL) as PostgresStore's, so the hybrid short-term fallback
// channel works unchanged against the dedicated worktree tables.
func (s *WorktreePostgresStore) SubstringSearch(ctx context.Context, terms []string, projects []string, pathPrefix string, limit int) ([]SearchResult, error) {
	if len(terms) == 0 {
		return nil, nil
	}
	if limit <= 0 {
		limit = 10
	}

	args := []interface{}{s.projectID}
	matchConds := make([]string, len(terms))
	scoreConds := make([]string, len(terms))
	for i, term := range terms {
		args = append(args, term)
		ph := fmt.Sprintf("$%d", len(args))
		matchConds[i] = fmt.Sprintf("position(lower(%s) in lower(content)) > 0", ph)
		scoreConds[i] = fmt.Sprintf("(CASE WHEN position(lower(%s) in lower(content)) > 0 THEN 1 ELSE 0 END)", ph)
	}

	query := fmt.Sprintf(
		`SELECT id, file_path, start_line, end_line, content, updated_at, %s AS score
		 FROM %s
		 WHERE project_id = $1 AND (%s)`,
		strings.Join(scoreConds, " + "), WorktreeChunksTable, strings.Join(matchConds, " OR "),
	)

	if len(projects) > 0 {
		placeholders := make([]string, len(projects))
		for i, p := range projects {
			args = append(args, p)
			placeholders[i] = fmt.Sprintf("$%d", len(args))
		}
		query += fmt.Sprintf(" AND split_part(file_path,'/',2) IN (%s)", strings.Join(placeholders, ","))
	}
	if pathPrefix != "" {
		args = append(args, pathPrefix+"%")
		query += fmt.Sprintf(" AND file_path LIKE $%d", len(args))
	}

	args = append(args, limit)
	query += fmt.Sprintf(" ORDER BY score DESC, file_path LIMIT $%d", len(args))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to substring search: %w", err)
	}
	defer rows.Close()

	var results []SearchResult
	for rows.Next() {
		var chunk Chunk
		var score float32
		if err := rows.Scan(
			&chunk.ID, &chunk.FilePath, &chunk.StartLine, &chunk.EndLine,
			&chunk.Content, &chunk.UpdatedAt, &score,
		); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		results = append(results, SearchResult{Chunk: chunk, Score: score})
	}
	return results, rows.Err()
}

func (s *WorktreePostgresStore) GetDocument(ctx context.Context, filePath string) (*Document, error) {
	var doc Document
	var modTime time.Time

	err := s.pool.QueryRow(ctx,
		fmt.Sprintf(`SELECT path, hash, mod_time, chunk_ids FROM %s WHERE project_id = $1 AND path = $2`, WorktreeDocumentsTable),
		s.projectID, filePath,
	).Scan(&doc.Path, &doc.Hash, &modTime, &doc.ChunkIDs)

	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get document: %w", err)
	}

	doc.ModTime = modTime
	return &doc, nil
}

func (s *WorktreePostgresStore) SaveDocument(ctx context.Context, doc Document) error {
	_, err := s.pool.Exec(ctx,
		fmt.Sprintf(`INSERT INTO %s (path, project_id, hash, mod_time, chunk_ids)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (project_id, path) DO UPDATE SET
			hash = EXCLUDED.hash,
			mod_time = EXCLUDED.mod_time,
			chunk_ids = EXCLUDED.chunk_ids`, WorktreeDocumentsTable),
		doc.Path, s.projectID, doc.Hash, doc.ModTime, doc.ChunkIDs,
	)
	if err != nil {
		return fmt.Errorf("failed to save document: %w", err)
	}
	return nil
}

func (s *WorktreePostgresStore) DeleteDocument(ctx context.Context, filePath string) error {
	_, err := s.pool.Exec(ctx,
		fmt.Sprintf(`DELETE FROM %s WHERE project_id = $1 AND path = $2`, WorktreeDocumentsTable),
		s.projectID, filePath,
	)
	if err != nil {
		return fmt.Errorf("failed to delete document: %w", err)
	}
	return nil
}

func (s *WorktreePostgresStore) ListDocuments(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(`SELECT path FROM %s WHERE project_id = $1`, WorktreeDocumentsTable),
		s.projectID,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list documents: %w", err)
	}
	defer rows.Close()

	var paths []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, fmt.Errorf("failed to scan path: %w", err)
		}
		paths = append(paths, path)
	}

	return paths, rows.Err()
}

func (s *WorktreePostgresStore) Load(ctx context.Context) error {
	return nil
}

func (s *WorktreePostgresStore) Persist(ctx context.Context) error {
	return nil
}

func (s *WorktreePostgresStore) Close() error {
	s.pool.Close()
	return nil
}

func (s *WorktreePostgresStore) GetStats(ctx context.Context) (*IndexStats, error) {
	var stats IndexStats

	err := s.pool.QueryRow(ctx,
		fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE project_id = $1`, WorktreeDocumentsTable),
		s.projectID,
	).Scan(&stats.TotalFiles)
	if err != nil {
		return nil, fmt.Errorf("failed to count documents: %w", err)
	}

	err = s.pool.QueryRow(ctx,
		fmt.Sprintf(`SELECT COUNT(*), COALESCE(MAX(updated_at), '1970-01-01'::timestamp) FROM %s WHERE project_id = $1`, WorktreeChunksTable),
		s.projectID,
	).Scan(&stats.TotalChunks, &stats.LastUpdated)
	if err != nil {
		return nil, fmt.Errorf("failed to count chunks: %w", err)
	}

	stats.IndexSize = 0

	return &stats, nil
}

func (s *WorktreePostgresStore) ListFilesWithStats(ctx context.Context) ([]FileStats, error) {
	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(`SELECT path, mod_time, array_length(chunk_ids, 1) FROM %s WHERE project_id = $1`, WorktreeDocumentsTable),
		s.projectID,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list files: %w", err)
	}
	defer rows.Close()

	var files []FileStats
	for rows.Next() {
		var f FileStats
		var chunkCount *int
		if err := rows.Scan(&f.Path, &f.ModTime, &chunkCount); err != nil {
			return nil, fmt.Errorf("failed to scan file: %w", err)
		}
		if chunkCount != nil {
			f.ChunkCount = *chunkCount
		}
		files = append(files, f)
	}

	return files, rows.Err()
}

func (s *WorktreePostgresStore) GetChunksForFile(ctx context.Context, filePath string) ([]Chunk, error) {
	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(`SELECT id, file_path, start_line, end_line, content, hash, updated_at
		FROM %s WHERE project_id = $1 AND file_path = $2
		ORDER BY start_line`, WorktreeChunksTable),
		s.projectID, filePath,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get chunks: %w", err)
	}
	defer rows.Close()

	var chunks []Chunk
	for rows.Next() {
		var c Chunk
		if err := rows.Scan(&c.ID, &c.FilePath, &c.StartLine, &c.EndLine, &c.Content, &c.Hash, &c.UpdatedAt); err != nil {
			return nil, fmt.Errorf("failed to scan chunk: %w", err)
		}
		chunks = append(chunks, c)
	}

	return chunks, rows.Err()
}

func (s *WorktreePostgresStore) GetAllChunks(ctx context.Context) ([]Chunk, error) {
	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(`SELECT id, file_path, start_line, end_line, content, hash, updated_at
		FROM %s WHERE project_id = $1`, WorktreeChunksTable),
		s.projectID,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get all chunks: %w", err)
	}
	defer rows.Close()

	var chunks []Chunk
	for rows.Next() {
		var c Chunk
		if err := rows.Scan(&c.ID, &c.FilePath, &c.StartLine, &c.EndLine, &c.Content, &c.Hash, &c.UpdatedAt); err != nil {
			return nil, fmt.Errorf("failed to scan chunk: %w", err)
		}
		chunks = append(chunks, c)
	}

	return chunks, rows.Err()
}

func (s *WorktreePostgresStore) LookupByContentHash(ctx context.Context, contentHash string) ([]float32, bool, error) {
	if contentHash == "" {
		return nil, false, nil
	}

	var vec pgvector.Vector
	err := s.pool.QueryRow(ctx,
		fmt.Sprintf(`SELECT vector FROM %s WHERE project_id = $1 AND content_hash = $2 AND embedding_cache_namespace = $3 AND vector IS NOT NULL LIMIT 1`, WorktreeChunksTable),
		s.projectID, contentHash, s.embeddingCacheNamespace,
	).Scan(&vec)

	if err == pgx.ErrNoRows {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("failed to lookup by content hash: %w", err)
	}

	return vec.Slice(), true, nil
}

// LookupByContentHashes resolves cached vectors across the given project ids:
// workspace-scoped ids read the baseline chunks table, every other id reads
// the dedicated worktree table. This is what lets a changed file reuse the
// baseline's vectors (seeded or original) without a fresh embedder call.
func (s *WorktreePostgresStore) LookupByContentHashes(ctx context.Context, projectIDs []string, hashes []string) (map[string][]float32, error) {
	out := make(map[string][]float32)
	if len(hashes) == 0 || len(projectIDs) == 0 {
		return out, nil
	}

	var baselineIDs, worktreeIDs []string
	for _, id := range projectIDs {
		if strings.HasPrefix(id, "workspace:") {
			baselineIDs = append(baselineIDs, id)
		} else {
			worktreeIDs = append(worktreeIDs, id)
		}
	}

	if len(baselineIDs) > 0 {
		if err := s.lookupHashesInTable(ctx, "chunks", baselineIDs, hashes, out); err != nil {
			return nil, err
		}
	}
	if len(worktreeIDs) > 0 {
		if err := s.lookupHashesInTable(ctx, WorktreeChunksTable, worktreeIDs, hashes, out); err != nil {
			return nil, err
		}
	}

	return out, nil
}

func (s *WorktreePostgresStore) lookupHashesInTable(ctx context.Context, table string, projectIDs, hashes []string, out map[string][]float32) error {
	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(`SELECT DISTINCT ON (content_hash) content_hash, vector
		 FROM %s
		 WHERE project_id = ANY($1) AND content_hash = ANY($2) AND embedding_cache_namespace = $3
		   AND content_hash != '' AND vector IS NOT NULL`, table),
		projectIDs, hashes, s.embeddingCacheNamespace,
	)
	if err != nil {
		return fmt.Errorf("failed to lookup content hashes: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var hash string
		var vec pgvector.Vector
		if err := rows.Scan(&hash, &vec); err != nil {
			return fmt.Errorf("failed to scan content hash row: %w", err)
		}
		if _, exists := out[hash]; !exists {
			out[hash] = vec.Slice()
		}
	}

	return rows.Err()
}

// DeleteProjectData removes every worktree-table row (chunks, documents and
// the registry row) belonging to one worktree project id. The guards refuse
// empty and workspace-scoped ids so no bug can ever reach the baseline
// through this path; the three deletes share one transaction because a
// half-recycled project (data gone, registry row alive) would leave the
// lifecycle state machine and the query gate disagreeing.
func (s *WorktreePostgresStore) DeleteProjectData(ctx context.Context, projectID string) error {
	if projectID == "" {
		return fmt.Errorf("refusing to delete project data: project id is empty")
	}
	if strings.HasPrefix(projectID, "workspace:") {
		return fmt.Errorf("refusing to delete project data: %q is a workspace-scoped project id", projectID)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin project data deletion for %q: %w", projectID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE project_id = $1`, WorktreeChunksTable), projectID); err != nil {
		return fmt.Errorf("failed to delete project chunks for %q: %w", projectID, err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE project_id = $1`, WorktreeDocumentsTable), projectID); err != nil {
		return fmt.Errorf("failed to delete project documents for %q: %w", projectID, err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE project_id = $1`, WorktreeRegistryTable), projectID); err != nil {
		return fmt.Errorf("failed to delete project registry row for %q: %w", projectID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit project data deletion for %q: %w", projectID, err)
	}
	return nil
}

// RecycleIdleProject implements the 24-hour idle-TTL recycle: it clears the
// scope's data rows and flips its registry row to recycled inside one
// transaction, keeping the row (unlike DeleteProjectData) so a later query or
// task reactivation can rebuild the scope. The recycle only fires when the
// scope is still pending/ready AND its last_used_at is still older than
// expiry — a query that re-armed the scope between the sweep's listing and
// this statement wins, and the scope is left untouched (§SEE-1808 R2 LOW-5).
func (s *WorktreePostgresStore) RecycleIdleProject(ctx context.Context, projectID string, expiry, now time.Time) error {
	if projectID == "" {
		return fmt.Errorf("refusing to recycle project data: project id is empty")
	}
	if strings.HasPrefix(projectID, "workspace:") {
		return fmt.Errorf("refusing to recycle project data: %q is a workspace-scoped project id", projectID)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin idle recycle for %q: %w", projectID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	mark, err := tx.Exec(ctx,
		fmt.Sprintf(`UPDATE %s SET state = $2, updated_at = $3, chunk_version = chunk_version + 1
		WHERE project_id = $1 AND state IN ($4, $5) AND last_used_at < $6`, WorktreeRegistryTable),
		projectID, WorktreeStateRecycled, now, WorktreeStatePending, WorktreeStateReady, expiry,
	)
	if err != nil {
		return fmt.Errorf("failed to mark project %q recycled: %w", projectID, err)
	}
	if mark.RowsAffected() == 0 {
		// The scope was re-armed (or already recycled) since the sweep listed
		// it: nothing to recycle.
		return nil
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE project_id = $1`, WorktreeChunksTable), projectID); err != nil {
		return fmt.Errorf("failed to recycle project chunks for %q: %w", projectID, err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE project_id = $1`, WorktreeDocumentsTable), projectID); err != nil {
		return fmt.Errorf("failed to recycle project documents for %q: %w", projectID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit idle recycle for %q: %w", projectID, err)
	}
	return nil
}

// SeedFromBaseline copies the baseline project's chunks and documents into the
// dedicated worktree tables inside Postgres (INSERT ... SELECT ... ON CONFLICT
// DO NOTHING): vectors move within the 210 database without crossing the
// network or the embedder, and unchanged files later hash-match in
// documents so the first reconcile only indexes real deltas. id / file_path /
// path keep the `<root>/` + relative-suffix shape the worktreePrefixStore
// would have produced; chunk_ids keep the relative form `<rel>_<suffix>` of
// documents the worktreePrefixStore writes. Rows outside the baseline prefix
// are ignored; a prefix with no baseline rows is a silent no-op; re-seeding
// conflicts on existing rows and writes nothing.
func (s *WorktreePostgresStore) SeedFromBaseline(ctx context.Context, baselineProjectID, baselinePathPrefix string) (int64, int64, error) {
	if baselineProjectID == "" {
		return 0, 0, fmt.Errorf("refusing to seed: baseline project id is empty")
	}
	if !strings.HasPrefix(baselineProjectID, "workspace:") {
		return 0, 0, fmt.Errorf("refusing to seed: baseline project id %q is not workspace-scoped", baselineProjectID)
	}
	if baselinePathPrefix == "" {
		return 0, 0, fmt.Errorf("refusing to seed: baseline path prefix is empty")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to begin baseline seed: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	chunkRes, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (id, project_id, file_path, start_line, end_line, content, vector, hash, content_hash, embedding_cache_namespace, updated_at)
		SELECT $2 || '/' || substring(id from length($3) + 1), $2, $2 || '/' || substring(file_path from length($3) + 1),
		       start_line, end_line, content, vector, hash, content_hash, embedding_cache_namespace, updated_at
		FROM chunks
		WHERE project_id = $1 AND file_path LIKE $3 || '%%'
		ON CONFLICT (project_id, id) DO NOTHING`, WorktreeChunksTable),
		baselineProjectID, s.projectID, baselinePathPrefix,
	)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to seed chunks from baseline: %w", err)
	}

	// The baseline documents' chunk_ids hold the indexer's raw per-file chunk
	// ids, which the baseline prefix store never rewrote (its SaveDocument
	// leaves ChunkIDs untouched) — so an element may carry the checkout's
	// relative path, an absolute path, or an already-prefixed path. Blindly
	// slicing off len(prefix) characters mangles them (§SEE-1808 H2
	// §SPEC-022). Worktree documents store the relative form
	// "<rel>_<suffix>" (what worktreePrefixStore-written docs carry), so each
	// element is normalised to exactly that: find the document's relative
	// path inside the id and keep it plus its suffix verbatim; ids that do
	// not contain the relative path are kept as-is. COALESCE guards the
	// array_agg-over-zero-rows NULL for an empty chunk_ids array.
	docRes, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (path, project_id, hash, mod_time, chunk_ids)
		SELECT $2 || '/' || r.rel, $2, doc.hash, doc.mod_time,
		       COALESCE(agg.cids, '{}'::TEXT[])
		FROM documents doc
		CROSS JOIN LATERAL (SELECT substring(doc.path from length($3) + 1) AS rel) r
		CROSS JOIN LATERAL (
			SELECT array_agg(
				CASE WHEN strpos(cid, r.rel) > 0
				     THEN r.rel || substr(cid, strpos(cid, r.rel) + length(r.rel))
				     ELSE cid END) AS cids
			FROM unnest(doc.chunk_ids) AS cid
		) agg
		WHERE doc.project_id = $1 AND doc.path LIKE $3 || '%%'
		ON CONFLICT (project_id, path) DO NOTHING`, WorktreeDocumentsTable),
		baselineProjectID, s.projectID, baselinePathPrefix,
	)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to seed documents from baseline: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, 0, fmt.Errorf("failed to commit baseline seed: %w", err)
	}

	// The seed wrote chunk rows: bump the digest version so the lexical
	// syncer picks the scope up. A failure here must not pass silently — the
	// caller aborts and the idempotent seed converges on the next round.
	if err := s.bumpChunkVersion(ctx, s.projectID); err != nil {
		return 0, 0, fmt.Errorf("failed to bump chunk version after seed: %w", err)
	}

	return chunkRes.RowsAffected(), docRes.RowsAffected(), nil
}
