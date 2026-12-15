package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	idempotencyKeyMaxBytes = 256
	idempotencyFormat      = 2

	idempotencyLaunching     = "launching"
	idempotencyLaunched      = "launched"
	idempotencyIndeterminate = "indeterminate"
)

// idempotencyKind names the tool a key belongs to. Each tool has its own key
// namespace, so one key may name both a run and a schedule.
type idempotencyKind string

const (
	idempotencyRun      idempotencyKind = "run"
	idempotencySchedule idempotencyKind = "schedule"
)

// noun is what the kind creates, for messages.
func (k idempotencyKind) noun() string {
	if k == idempotencySchedule {
		return "schedule"
	}
	return "job"
}

// idempotencyRecord reserves one idempotency_key for one caller and tool.
//
// The record is written and fsynced before the operation starts. A retry with
// the same key and arguments then returns the recorded job or schedule instead
// of creating a second one. A Supervisor crash in the middle leaves the record
// in launching, and startup either links it to the job or schedule the
// operation persisted or marks it indeterminate. An indeterminate key fails
// closed: something may have started, so the caller must inspect jobs and
// choose a new key.
type idempotencyRecord struct {
	Format      int             `json:"format"`
	Kind        idempotencyKind `json:"kind"`
	Scope       string          `json:"scope"`
	Key         string          `json:"key"`
	Fingerprint string          `json:"fingerprint"`
	State       string          `json:"state"`
	ResultID    string          `json:"result_id,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// idempotencyLookup finds what an interrupted operation persisted, by kind.
type idempotencyLookup func(kind idempotencyKind, scope, key string) string

type IdempotencyStore struct {
	mu      sync.Mutex
	dir     string
	records map[string]*idempotencyRecord
}

var globalIdempotency *IdempotencyStore

func newIdempotencyStore(baseDir string, lookup idempotencyLookup) (*IdempotencyStore, error) {
	dir := filepath.Join(baseDir, "idempotency")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("failed to create idempotency dir: %w", err)
	}
	s := &IdempotencyStore{dir: dir, records: make(map[string]*idempotencyRecord)}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			log.Printf("Warning: unreadable idempotency record %s: %v", name, err)
			continue
		}
		var rec idempotencyRecord
		if err := json.Unmarshal(data, &rec); err != nil || rec.Key == "" || rec.Kind == "" {
			log.Printf("Warning: skipping invalid idempotency record %s: %v", name, err)
			continue
		}
		id := strings.TrimSuffix(name, ".json")
		if id != idempotencyRecordID(rec.Kind, rec.Scope, rec.Key) {
			log.Printf("Warning: skipping idempotency record %s: name does not match its kind, scope and key", name)
			continue
		}
		if rec.Kind == idempotencySchedule && disabledServices["schedule"] {
			continue
		}
		if rec.State == idempotencyLaunching {
			s.recoverLocked(id, &rec, lookup)
		}
		s.records[id] = &rec
	}
	return s, nil
}

// supervisorIdempotencyLookup resolves interrupted operations against the
// job and schedule stores loaded at startup.
func supervisorIdempotencyLookup(kind idempotencyKind, scope, key string) string {
	switch kind {
	case idempotencyRun:
		if globalStore != nil {
			if job := globalStore.findByIdempotencyKey(scope, key); job != nil {
				return job.ID
			}
		}
	case idempotencySchedule:
		if globalSchedules != nil {
			return globalSchedules.findByIdempotencyKey(scope, key)
		}
	}
	return ""
}

// recoverLocked settles an operation the previous Supervisor process never
// finished recording.
func (s *IdempotencyStore) recoverLocked(id string, rec *idempotencyRecord, lookup idempotencyLookup) {
	if resultID := lookup(rec.Kind, rec.Scope, rec.Key); resultID != "" {
		rec.State, rec.ResultID = idempotencyLaunched, resultID
	} else {
		rec.State = idempotencyIndeterminate
	}
	rec.UpdatedAt = time.Now()
	if err := s.persistLocked(id, rec); err != nil {
		log.Printf("Warning: failed to settle idempotency record %s: %v", id, err)
	}
}

func idempotencyRecordID(kind idempotencyKind, scope, key string) string {
	sum := sha256.Sum256([]byte(string(kind) + "\x00" + scope + "\x00" + key))
	return hex.EncodeToString(sum[:20])
}

func (s *IdempotencyStore) persistLocked(id string, rec *idempotencyRecord) error {
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, id+".json")
	tmp := path + ".tmp"
	if err := writeFileSync(tmp, data, 0600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(s.dir)
}

// begin reserves the key or reports its earlier result. It returns the id of
// the job or schedule an earlier call with the same arguments created, or
// fresh=true when the caller now owns the reservation and must call finish or
// abort.
func (s *IdempotencyStore) begin(kind idempotencyKind, scope, key, fingerprint string) (resultID string, fresh bool, err error) {
	id := idempotencyRecordID(kind, scope, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec := s.records[id]; rec != nil {
		if rec.Fingerprint != fingerprint {
			suffix := ""
			if rec.ResultID != "" {
				suffix = " (" + kind.noun() + " " + rec.ResultID + ")"
			}
			return "", false, fmt.Errorf("idempotency_key %q was already used for %s with different arguments%s; use a new key for a different %s", key, kind, suffix, kind.noun())
		}
		switch rec.State {
		case idempotencyLaunched:
			return rec.ResultID, false, nil
		case idempotencyLaunching:
			return "", false, fmt.Errorf("a %s call with idempotency_key %q is still in progress; repeat the same call shortly", kind, key)
		default:
			return "", false, fmt.Errorf("the %s call with idempotency_key %q was interrupted by a Supervisor restart before its %s was recorded, so it may or may not have taken effect; inspect jobs, then use a new key", kind, key, kind.noun())
		}
	}
	now := time.Now()
	rec := &idempotencyRecord{Format: idempotencyFormat, Kind: kind, Scope: scope, Key: key, Fingerprint: fingerprint, State: idempotencyLaunching, CreatedAt: now, UpdatedAt: now}
	if err := s.persistLocked(id, rec); err != nil {
		return "", false, fmt.Errorf("cannot reserve idempotency_key: %v", err)
	}
	s.records[id] = rec
	return "", true, nil
}

// finish records the job or schedule a reserved call created. That record
// already carries the key, so a failed write here is still recovered at
// startup.
func (s *IdempotencyStore) finish(kind idempotencyKind, scope, key, resultID string) {
	id := idempotencyRecordID(kind, scope, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.records[id]
	if rec == nil {
		return
	}
	rec.State, rec.ResultID, rec.UpdatedAt = idempotencyLaunched, resultID, time.Now()
	if err := s.persistLocked(id, rec); err != nil {
		log.Printf("Warning: failed to record idempotency_key %q for %s %s: %v", key, kind.noun(), resultID, err)
	}
}

// abort releases a reservation whose call failed before creating anything, so
// the same key can be used again.
func (s *IdempotencyStore) abort(kind idempotencyKind, scope, key string) {
	id := idempotencyRecordID(kind, scope, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, id)
	if err := os.Remove(filepath.Join(s.dir, id+".json")); err != nil && !os.IsNotExist(err) {
		log.Printf("Warning: failed to release idempotency_key %q: %v", key, err)
	}
}

// idempotencyScope keys reservations by the access-policy caller, so one
// token can neither replay nor probe another token's keys. Without a policy
// every caller is anonymous and shares one scope; clients should then prefix
// keys with their own identity.
func idempotencyScope(caller callerIdentity) string {
	if caller.Name == "" {
		return "anonymous"
	}
	return "caller:" + caller.Name
}

func idempotencyKeyArg(args map[string]any) (string, error) {
	raw, present := args["idempotency_key"]
	if !present || raw == nil {
		return "", nil
	}
	key, ok := raw.(string)
	if !ok {
		return "", fmt.Errorf("idempotency_key must be a string")
	}
	if key == "" {
		return "", nil
	}
	if len(key) > idempotencyKeyMaxBytes {
		return "", fmt.Errorf("idempotency_key must be at most %d bytes", idempotencyKeyMaxBytes)
	}
	if strings.TrimSpace(key) != key {
		return "", fmt.Errorf("idempotency_key must not start or end with whitespace")
	}
	for _, r := range key {
		if unicode.IsControl(r) {
			return "", fmt.Errorf("idempotency_key must not contain control characters")
		}
	}
	return key, nil
}

// runFingerprint digests the run arguments that decide what a launch does.
// Linkage (parent_*, root_session_id, secondary parents), provenance labels
// and runtime-owned fields are left out: a client retrying after its own
// restart sends new linkage for the same launch.
func runFingerprint(args map[string]any) string {
	session := getStringArg(args, "session_id", "")
	if session == "" {
		session = getStringArg(args, "resume", "")
	}
	maxCost, _ := maxCostArg(args)
	tools, _, _ := stringListArg(args, "tools")
	return fingerprintFields(map[string]any{
		"machine":              strings.TrimSpace(getStringArg(args, "machine", "")),
		"prompt":               getStringArg(args, "prompt", ""),
		"model":                strings.TrimSpace(getStringArg(args, "model", "")),
		"thinking":             strings.TrimSpace(getStringArg(args, "thinking", "")),
		"cwd":                  getStringArg(args, "cwd", ""),
		"yolo":                 getBoolArg(args, "yolo", false),
		"max_time":             strings.TrimSpace(getStringArg(args, "max_time", "")),
		"title":                getStringArg(args, "title", ""),
		"session_id":           strings.TrimSpace(session),
		"continue":             getBoolArg(args, "continue", false),
		"steerable":            getBoolArg(args, "steerable", false),
		"fallback":             strings.TrimSpace(getStringArg(args, "fallback", "")),
		"tools":                tools,
		"max_cost":             maxCost,
		"notify_on_completion": getBoolArg(args, "notify_on_completion", false),
		"parent_agent_id":      getStringArg(args, "parent_agent_id", ""),
		"options":              args["options"],
	})
}

// scheduleFingerprint digests the schedule arguments that decide what is
// queued, with the same exclusions as runFingerprint.
func scheduleFingerprint(args map[string]any) string {
	prompt := getStringArg(args, "prompt", "")
	if prompt == "" {
		prompt = getStringArg(args, "text", "")
	}
	return fingerprintFields(map[string]any{
		"job_id":               getJobID(args),
		"prompt":               prompt,
		"model":                strings.TrimSpace(getStringArg(args, "model", "")),
		"thinking":             strings.TrimSpace(getStringArg(args, "thinking", "")),
		"cwd":                  getStringArg(args, "cwd", ""),
		"yolo":                 getBoolArg(args, "yolo", false),
		"max_time":             strings.TrimSpace(getStringArg(args, "max_time", "")),
		"title":                getStringArg(args, "title", ""),
		"steerable":            getBoolArg(args, "steerable", false),
		"resume":               getBoolArg(args, "resume", true),
		"fallback":             strings.TrimSpace(getStringArg(args, "fallback", "")),
		"notify_on_completion": getBoolArg(args, "notify_on_completion", false),
		"parent_agent_id":      getStringArg(args, "parent_agent_id", ""),
	})
}

func fingerprintFields(fields map[string]any) string {
	data, err := json.Marshal(fields)
	if err != nil {
		data = []byte(fmt.Sprintf("%v", fields))
	}
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (s *ScheduleStore) findByIdempotencyKey(scope, key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sch := range s.items {
		if sch.IdempotencyKey == key && sch.IdempotencyScope == scope {
			return sch.ID
		}
	}
	return ""
}

func (s *JobStore) findByIdempotencyKey(scope, key string) *Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, job := range s.jobs {
		job.mu.RLock()
		match := job.IdempotencyKey == key && job.IdempotencyScope == scope
		job.mu.RUnlock()
		if match {
			return job
		}
	}
	return nil
}
