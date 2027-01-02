package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"
)

type PostgresStore struct {
	pool                    *pgxpool.Pool
	projectID               string
	dimensions              int
	embeddingCacheNamespace string
}

const lookupByContentHashSQL = `SELECT vector FROM chunks WHERE project_id = $1 AND content_hash = $2 AND embedding_cache_namespace = $3 AND vector IS NOT NULL LIMIT 1`

func NewPostgresStore(ctx context.Context, dsn string, projectID string, vectorDimensions int, embeddingCacheNamespace ...string) (*PostgresStore, error) {
	s, err := newPostgresStorePool(ctx, dsn, projectID, vectorDimensions, embeddingCacheNamespace...)
	if err != nil {
		return nil, err
	}
	if err := s.ensureSchema(ctx); err != nil {
		s.pool.Close()
		return nil, err
	}
	return s, nil
}

// NewPostgresReadStore opens a PostgresStore for query paths without running
// ensureSchema: DDL belongs to writers (watch) so a reader never takes ACCESS
// EXCLUSIVE locks on hot tables. Ping keeps the eager connectivity failure that
// callers previously got from ensureSchema.
func NewPostgresReadStore(ctx context.Context, dsn string, projectID string, vectorDimensions int, embeddingCacheNamespace ...string) (*PostgresStore, error) {
	s, err := newPostgresStorePool(ctx, dsn, projectID, vectorDimensions, embeddingCacheNamespace...)
	if err != nil {
		return nil, err
	}
	if err := s.pool.Ping(ctx); err != nil {
		s.pool.Close()
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}
	return s, nil
}

func newPostgresStorePool(ctx context.Context, dsn string, projectID string, vectorDimensions int, embeddingCacheNamespace ...string) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}
	cacheNamespace := fmt.Sprintf("embedding-cache-v2:dimensions=%d", vectorDimensions)
	if len(embeddingCacheNamespace) > 0 {
		cacheNamespace = embeddingCacheNamespace[0]
	}
	return &PostgresStore{
		pool:                    pool,
		projectID:               projectID,
		dimensions:              vectorDimensions,
		embeddingCacheNamespace: cacheNamespace,
	}, nil
}

func (s *PostgresStore) ensureSchema(ctx context.Context) error {
	queries := []string{
		`CREATE EXTENSION IF NOT EXISTS vector`,
		`CREATE TABLE IF NOT EXISTS chunks (
			id TEXT PRIMARY KEY,
			project_id TEXT NOT NULL,
			file_path TEXT NOT NULL,
			start_line INTEGER NOT NULL,
			end_line INTEGER NOT NULL,
			content TEXT NOT NULL,
			vector vector(768),
			hash TEXT NOT NULL,
			updated_at TIMESTAMP NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_chunks_project ON chunks(project_id)`,
		`CREATE INDEX IF NOT EXISTS idx_chunks_file ON chunks(project_id, file_path)`,
		`CREATE TABLE IF NOT EXISTS documents (
			path TEXT NOT NULL,
			project_id TEXT NOT NULL,
			hash TEXT NOT NULL,
			mod_time TIMESTAMP NOT NULL,
			chunk_ids TEXT[] NOT NULL,
			PRIMARY KEY (project_id, path)
		)`,
		`ALTER TABLE chunks ADD COLUMN IF NOT EXISTS content_hash TEXT DEFAULT ''`,
		`ALTER TABLE chunks ADD COLUMN IF NOT EXISTS embedding_cache_namespace TEXT NOT NULL DEFAULT ''`,
		`CREATE INDEX IF NOT EXISTS idx_chunks_project_content_cache ON chunks(project_id, content_hash, embedding_cache_namespace) WHERE content_hash != ''`,
		buildEnsureVectorSQL(s.dimensions),
		// Migrate chunks primary key from (id) to (project_id, id) so that
		// worktrees sharing the same database get their own chunk rows instead
		// of silently overwriting each other via ON CONFLICT (id).
		`DO $$
		BEGIN
			IF EXISTS (
				SELECT 1 FROM pg_constraint
				WHERE conrelid = 'chunks'::regclass
				AND contype = 'p'
				AND array_length(conkey, 1) = 1
			) THEN
				ALTER TABLE chunks DROP CONSTRAINT chunks_pkey;
				ALTER TABLE chunks ADD PRIMARY KEY (project_id, id);
			END IF;
		END $$`,
	}

	for _, query := range queries {
		if _, err := s.pool.Exec(ctx, query); err != nil {
			return fmt.Errorf("failed to execute schema query: %w", err)
		}
	}

	return nil
}

func (s *PostgresStore) SaveChunks(ctx context.Context, chunks []Chunk) error {
	if len(chunks) == 0 {
		return nil
	}

	batch := &pgx.Batch{}

	for _, chunk := range chunks {
		vec := pgvector.NewVector(chunk.Vector)
		batch.Queue(
			`INSERT INTO chunks (id, project_id, file_path, start_line, end_line, content, vector, hash, content_hash, embedding_cache_namespace, updated_at)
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
				updated_at = EXCLUDED.updated_at`,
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

	return nil
}

func (s *PostgresStore) DeleteByFile(ctx context.Context, filePath string) error {
	_, err := s.pool.Exec(ctx,
		`DELETE FROM chunks WHERE project_id = $1 AND file_path = $2`,
		s.projectID, filePath,
	)
	if err != nil {
		return fmt.Errorf("failed to delete chunks: %w", err)
	}
	return nil
}

func (s *PostgresStore) Search(ctx context.Context, queryVector []float32, limit int, opts SearchOptions) ([]SearchResult, error) {
	vec := pgvector.NewVector(queryVector)

	query := `SELECT id, file_path, start_line, end_line, content, vector, hash, updated_at,
		1 - (vector <=> $1) as score
	FROM chunks
	WHERE project_id = $2`

	args := []interface{}{vec, s.projectID}
	nextParam := 3

	// Add path prefix filter if provided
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

// SubstringSearch implements the optional SubstringSearcher interface: a
// case-insensitive position() substring scan for query terms shorter than the
// FTS5 trigram minimum (e.g. 2-char CJK terms). Terms match literally (no LIKE
// wildcards); results are ranked by how many distinct terms they contain.
func (s *PostgresStore) SubstringSearch(ctx context.Context, terms []string, projects []string, pathPrefix string, limit int) ([]SearchResult, error) {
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
		 FROM chunks
		 WHERE project_id = $1 AND (%s)`,
		strings.Join(scoreConds, " + "), strings.Join(matchConds, " OR "),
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

func (s *PostgresStore) GetDocument(ctx context.Context, filePath string) (*Document, error) {
	var doc Document
	var modTime time.Time

	err := s.pool.QueryRow(ctx,
		`SELECT path, hash, mod_time, chunk_ids FROM documents WHERE project_id = $1 AND path = $2`,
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

func (s *PostgresStore) SaveDocument(ctx context.Context, doc Document) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO documents (path, project_id, hash, mod_time, chunk_ids)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (project_id, path) DO UPDATE SET
			hash = EXCLUDED.hash,
			mod_time = EXCLUDED.mod_time,
			chunk_ids = EXCLUDED.chunk_ids`,
		doc.Path, s.projectID, doc.Hash, doc.ModTime, doc.ChunkIDs,
	)
	if err != nil {
		return fmt.Errorf("failed to save document: %w", err)
	}
	return nil
}

func (s *PostgresStore) DeleteDocument(ctx context.Context, filePath string) error {
	_, err := s.pool.Exec(ctx,
		`DELETE FROM documents WHERE project_id = $1 AND path = $2`,
		s.projectID, filePath,
	)
	if err != nil {
		return fmt.Errorf("failed to delete document: %w", err)
	}
	return nil
}

func (s *PostgresStore) ListDocuments(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT path FROM documents WHERE project_id = $1`,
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

func (s *PostgresStore) Load(ctx context.Context) error {
	// No-op for Postgres, data is already persistent
	return nil
}

func (s *PostgresStore) Persist(ctx context.Context) error {
	// No-op for Postgres, data is already persistent
	return nil
}

func (s *PostgresStore) Close() error {
	s.pool.Close()
	return nil
}

func (s *PostgresStore) GetStats(ctx context.Context) (*IndexStats, error) {
	var stats IndexStats

	// Get file count
	err := s.pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM documents WHERE project_id = $1`,
		s.projectID,
	).Scan(&stats.TotalFiles)
	if err != nil {
		return nil, fmt.Errorf("failed to count documents: %w", err)
	}

	// Get chunk count and last updated
	err = s.pool.QueryRow(ctx,
		`SELECT COUNT(*), COALESCE(MAX(updated_at), '1970-01-01'::timestamp) FROM chunks WHERE project_id = $1`,
		s.projectID,
	).Scan(&stats.TotalChunks, &stats.LastUpdated)
	if err != nil {
		return nil, fmt.Errorf("failed to count chunks: %w", err)
	}

	// IndexSize not applicable for Postgres (data stored remotely)
	stats.IndexSize = 0

	return &stats, nil
}

func (s *PostgresStore) ListFilesWithStats(ctx context.Context) ([]FileStats, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT path, mod_time, array_length(chunk_ids, 1) FROM documents WHERE project_id = $1`,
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

func (s *PostgresStore) GetChunksForFile(ctx context.Context, filePath string) ([]Chunk, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, file_path, start_line, end_line, content, hash, updated_at
		FROM chunks WHERE project_id = $1 AND file_path = $2
		ORDER BY start_line`,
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

func (s *PostgresStore) GetAllChunks(ctx context.Context) ([]Chunk, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, file_path, start_line, end_line, content, hash, updated_at
		FROM chunks WHERE project_id = $1`,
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

// LookupByContentHash queries the chunks table for a matching content hash and returns the vector.
func (s *PostgresStore) LookupByContentHash(ctx context.Context, contentHash string) ([]float32, bool, error) {
	if contentHash == "" {
		return nil, false, nil
	}

	var vec pgvector.Vector
	err := s.pool.QueryRow(ctx,
		lookupByContentHashSQL,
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

// DeleteProjectData removes every chunks and documents row belonging to a
// single project id. It is the worktree recycling entry point: the guard
// refuses empty ids and workspace-scoped ids so a bug can never wipe the
// shared workspace baseline through this path. Both deletes run in one
// explicit transaction — a half-recycled project (chunks gone, ready marker
// still present) would defeat the query gate and leak stale BM25 rows.
func (s *PostgresStore) DeleteProjectData(ctx context.Context, projectID string) error {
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

	if _, err := tx.Exec(ctx, `DELETE FROM chunks WHERE project_id = $1`, projectID); err != nil {
		return fmt.Errorf("failed to delete project chunks for %q: %w", projectID, err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM documents WHERE project_id = $1`, projectID); err != nil {
		return fmt.Errorf("failed to delete project documents for %q: %w", projectID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit project data deletion for %q: %w", projectID, err)
	}
	return nil
}

// LookupByContentHashes returns cached embedding vectors for the requested
// content hashes across the given project ids (the workspace baseline plus a
// worktree's own scope in the batch-cache use case). project_id = ANY(...)
// walks the existing (project_id, content_hash, embedding_cache_namespace)
// index; the DISTINCT ON has no ORDER BY, so each hash keeps an arbitrary
// hit row, which is safe because rows sharing a hash and namespace carry
// equivalent vectors.
func (s *PostgresStore) LookupByContentHashes(ctx context.Context, projectIDs []string, hashes []string) (map[string][]float32, error) {
	out := make(map[string][]float32)
	if len(hashes) == 0 || len(projectIDs) == 0 {
		return out, nil
	}

	rows, err := s.pool.Query(ctx,
		`SELECT DISTINCT ON (content_hash) content_hash, vector
		 FROM chunks
		 WHERE project_id = ANY($1) AND content_hash = ANY($2) AND embedding_cache_namespace = $3
		   AND content_hash != '' AND vector IS NOT NULL`,
		projectIDs, hashes, s.embeddingCacheNamespace,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to lookup content hashes: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var hash string
		var vec pgvector.Vector
		if err := rows.Scan(&hash, &vec); err != nil {
			return nil, fmt.Errorf("failed to scan content hash row: %w", err)
		}
		out[hash] = vec.Slice()
	}

	return out, rows.Err()
}

// buildEnsureVectorSQL returns a SQL block that alters the "chunks.vector" column
// only if its current dimension differs from the specified one.
func buildEnsureVectorSQL(dim int) string {
	return fmt.Sprintf(`
DO $$
DECLARE
	current_length int;
BEGIN
	-- pgvector stores the dimension directly in atttypmod (a 768-dim column
	-- reads back 768, verified live against the shared store); the historical
	-- "- 4" was wrong and made every store open run a redundant same-shape
	-- ALTER, and would silently re-dimension an empty column to the config
	-- dim.
	SELECT atttypmod
	INTO current_length
	FROM pg_attribute
	WHERE attrelid = 'chunks'::regclass
	  AND attname = 'vector';

	IF current_length IS DISTINCT FROM %d THEN
		RAISE NOTICE 'Altering vector size from %% to %d', current_length;
		EXECUTE 'ALTER TABLE chunks ALTER COLUMN vector TYPE vector(%d)';
	ELSE
		RAISE NOTICE 'Vector size already %d, skipping ALTER';
	END IF;
END$$;
`, dim, dim, dim, dim)
}
