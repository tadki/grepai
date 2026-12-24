package cli

// isTracked is a test-only assertion seam on the watcher's tracked set; it
// has no production callers and lives here so the watcher binary never
// carries it.
func (w *wtWatcher) isTracked(root string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.tracked[root]
	return ok
}
