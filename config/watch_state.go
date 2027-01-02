package config

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"
)

// WatchStateFileName is the runtime state file under <projectRoot>/.grepai/.
// It carries watch's volatile bookkeeping so the git-tracked config.yaml
// never changes on disk during indexing.
const WatchStateFileName = "watch_state.yaml"

// WatchState is the persisted schema of WatchStateFileName. last_index_time
// is the only key: it feeds the mtime fast-path that skips unchanged files
// on scan.
type WatchState struct {
	LastIndexTime time.Time `yaml:"last_index_time,omitempty"`
}

// GetWatchStatePath returns the runtime state file path for a project root.
func GetWatchStatePath(projectRoot string) string {
	return filepath.Join(GetConfigDir(projectRoot), WatchStateFileName)
}

// LoadWatchState reads the runtime state file. A missing file is the
// fresh-project case, not an error: it yields the zero time, which only
// costs one extra content-hash scan. A present-but-broken file fails loudly
// — silently zeroing the bookkeeping would make every watcher recycle
// re-embed the same files and report fake churn.
func LoadWatchState(projectRoot string) (time.Time, error) {
	data, err := os.ReadFile(GetWatchStatePath(projectRoot))
	if err != nil {
		if os.IsNotExist(err) {
			return time.Time{}, nil
		}
		return time.Time{}, fmt.Errorf("failed to read watch state file: %w", err)
	}
	var state WatchState
	if err := yaml.Unmarshal(data, &state); err != nil {
		return time.Time{}, fmt.Errorf("failed to parse watch state file: %w", err)
	}
	return state.LastIndexTime, nil
}

// SaveWatchState persists the mtime bookkeeping to the runtime state file.
// It never touches .grepai/config.yaml.
func SaveWatchState(projectRoot string, lastIndexTime time.Time) error {
	if err := os.MkdirAll(GetConfigDir(projectRoot), 0755); err != nil {
		return fmt.Errorf("failed to create config directory: %w", err)
	}
	data, err := yaml.Marshal(WatchState{LastIndexTime: lastIndexTime})
	if err != nil {
		return fmt.Errorf("failed to marshal watch state: %w", err)
	}
	if err := os.WriteFile(GetWatchStatePath(projectRoot), data, 0600); err != nil {
		return fmt.Errorf("failed to write watch state file: %w", err)
	}
	return nil
}
