package cli

import (
	"context"
	"encoding/json"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/yoanbernabeu/grepai/config"
)

// taskDirForRoot derives <...>/<task-dir> from <...>/<task-dir>/workdir/<repo>;
// the Multica .task_lock and .task_owner live in that task directory.
func taskDirForRoot(rootSlash string) string {
	idx := strings.LastIndex(rootSlash, "/")
	if idx <= 0 {
		return rootSlash
	}
	second := strings.LastIndex(rootSlash[:idx], "/")
	if second < 0 {
		return rootSlash
	}
	return rootSlash[:second]
}

// normalizeGitOrigin collapses https/ssh/scp spellings of the same repository
// into one lowercase comparable key, so an https worktree still matches an
// ssh main checkout. Non-URL local paths are returned trimmed and case-saved.
func normalizeGitOrigin(raw string) string {
	trimmed := strings.TrimSpace(raw)
	trimmed = strings.TrimSuffix(trimmed, "/")
	trimmed = strings.TrimSuffix(strings.TrimSuffix(trimmed, ".git"), "/")
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, "://") {
		u, err := url.Parse(trimmed)
		if err != nil || u.Host == "" {
			return strings.ToLower(trimmed)
		}
		return strings.ToLower(u.Host) + "/" + strings.Trim(strings.TrimSuffix(u.Path, ".git"), "/")
	}
	if at := strings.Index(trimmed, "@"); at >= 0 && strings.Contains(trimmed, ":") {
		rest := trimmed[at+1:]
		if colon := strings.Index(rest, ":"); colon >= 0 {
			rest = rest[:colon] + "/" + rest[colon+1:]
		}
		return strings.ToLower(rest)
	}
	if colon := strings.Index(trimmed, ":"); colon > 0 {
		host := strings.ToLower(trimmed[:colon])
		path := strings.Trim(strings.TrimSuffix(trimmed[colon+1:], ".git"), "/")
		if path != "" {
			return host + "/" + path
		}
	}
	return trimmed
}

func wtGitRemoteURL(path string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "git", "-C", path, "remote", "get-url", "origin").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// wtOriginResolver resolves worktree origins against the workspace's
// registered projects with a 10 minute refresh window.
type wtOriginResolver struct {
	ws      *config.Workspace
	mu      sync.Mutex
	cache   map[string]string
	allowed map[string]bool
	fetched time.Time
}

func newWTOriginResolver(ws *config.Workspace) *wtOriginResolver {
	return &wtOriginResolver{ws: ws, cache: map[string]string{}}
}

func (o *wtOriginResolver) refreshLocked(now time.Time) {
	if o.allowed != nil && now.Sub(o.fetched) < 10*time.Minute {
		return
	}
	allowed := map[string]bool{}
	for _, p := range o.ws.Projects {
		if norm := normalizeGitOrigin(wtGitRemoteURL(p.Path)); norm != "" {
			allowed[norm] = true
		}
	}
	o.allowed = allowed
	o.fetched = now
}

func (o *wtOriginResolver) originOf(rootSlash string) (string, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.refreshLocked(time.Now())
	if v, ok := o.cache[rootSlash]; ok {
		return v, nil
	}
	norm := normalizeGitOrigin(wtGitRemoteURL(filepath.FromSlash(rootSlash)))
	o.cache[rootSlash] = norm
	return norm, nil
}

func (o *wtOriginResolver) allowedOrigins() map[string]bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.refreshLocked(time.Now())
	out := make(map[string]bool, len(o.allowed))
	for k, v := range o.allowed {
		out[k] = v
	}
	return out
}

func (o *wtOriginResolver) baselineProjectPath(rootSlash string) string {
	if p := o.baselineProjectEntry(rootSlash); p != nil {
		return p.Path
	}
	return ""
}

// baselineProjectEntry returns the workspace project whose git origin matches
// the worktree's origin — its Name provides the baseline file_path prefix
// (Seed/<Name>/...) the SQL seed matches against.
func (o *wtOriginResolver) baselineProjectEntry(rootSlash string) *config.ProjectEntry {
	norm, err := o.originOf(rootSlash)
	if err != nil || norm == "" {
		return nil
	}
	for i := range o.ws.Projects {
		if normalizeGitOrigin(wtGitRemoteURL(o.ws.Projects[i].Path)) == norm {
			return &o.ws.Projects[i]
		}
	}
	return nil
}

// wtDaemonChecker answers "is the owning Multica task still active" by
// matching <task-dir>/.task_owner's task_id against the daemon's active task
// list, refreshing that list at most every 10 seconds.
type wtDaemonChecker struct {
	mu      sync.Mutex
	taskIDs []string
	fetched time.Time
}

func (d *wtDaemonChecker) isActive(rootSlash string) bool {
	taskID := wtTaskOwnerID(taskDirForRoot(rootSlash))
	if taskID == "" {
		return false
	}
	for _, id := range d.snapshot() {
		if id == taskID {
			return true
		}
	}
	return false
}

func (d *wtDaemonChecker) snapshot() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.taskIDs != nil && time.Since(d.fetched) < 10*time.Second {
		return d.taskListLocked()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "multica", "daemon", "status", "--output", "json").Output()
	if err != nil {
		log.Printf("watch-worktrees: multica daemon status unavailable: %v", err)
		d.taskIDs = nil
		d.fetched = time.Now()
		return d.taskListLocked()
	}
	var status struct {
		ActiveTasks []struct {
			TaskID string `json:"task_id"`
		} `json:"active_tasks"`
	}
	if err := json.Unmarshal(out, &status); err != nil {
		log.Printf("watch-worktrees: cannot parse daemon status: %v", err)
		d.taskIDs = nil
		d.fetched = time.Now()
		return d.taskListLocked()
	}
	ids := make([]string, 0, len(status.ActiveTasks))
	for _, t := range status.ActiveTasks {
		ids = append(ids, t.TaskID)
	}
	d.taskIDs = ids
	d.fetched = time.Now()
	return ids
}

func (d *wtDaemonChecker) taskListLocked() []string {
	return append([]string(nil), d.taskIDs...)
}

func wtTaskOwnerID(taskDir string) string {
	if taskDir == "" {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(taskDir, ".task_owner"))
	if err != nil {
		return ""
	}
	var owner struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(data, &owner); err != nil {
		return ""
	}
	return owner.TaskID
}
