package model

import (
	"errors"
	"time"
)

// ErrManuallyStopped is the cancel cause a user-initiated stop carries down a
// task context (see context.WithCancelCause). Interrupted/paused persistence
// distinguishes it from an external process interrupt so audit logs and the
// manifest can say a task was stopped on purpose.
var ErrManuallyStopped = errors.New("任务已手动停止")

// BackupStatus is persisted in the manifest. A backup is restorable only when
// status is completed and every table is completed.
type BackupStatus string

const (
	BackupRunning     BackupStatus = "running"
	BackupInterrupted BackupStatus = "interrupted"
	BackupCompleted   BackupStatus = "completed"
	BackupFailed      BackupStatus = "failed"
)

type TableStatus string

const (
	TablePending    TableStatus = "pending"
	TableInProgress TableStatus = "in_progress"
	TableCompleted  TableStatus = "completed"
	TableFailed     TableStatus = "failed"
)

type DateRange struct {
	Column string    `json:"column,omitempty"`
	From   time.Time `json:"from,omitempty"`
	To     time.Time `json:"to,omitempty"`
}

func (r *DateRange) Enabled() bool {
	return r != nil && r.Column != "" && !r.From.IsZero() && !r.To.IsZero()
}

type BackupRequest struct {
	ProfileID   string     `json:"profileId,omitempty"`
	ID          string     `json:"id,omitempty"`
	Database    string     `json:"database"`
	Tables      []string   `json:"tables"`
	Destination string     `json:"destination"`
	DateRange   *DateRange `json:"dateRange,omitempty"`
}

type TableManifest struct {
	Digest      string      `json:"sha256"`
	Name        string      `json:"name"`
	CreateSQL   string      `json:"createSql"`
	DataFile    string      `json:"dataFile"`
	Status      TableStatus `json:"status"`
	Rows        int64       `json:"rows"`
	Bytes       int64       `json:"bytes"`
	Error       string      `json:"error,omitempty"`
	StartedAt   time.Time   `json:"startedAt,omitempty"`
	CompletedAt time.Time   `json:"completedAt,omitempty"`
}

type BackupManifest struct {
	Version     int             `json:"version"`
	ID          string          `json:"id"`
	CreatedAt   time.Time       `json:"createdAt"`
	UpdatedAt   time.Time       `json:"updatedAt"`
	Database    string          `json:"database"`
	Source      string          `json:"source"`
	Origin      string          `json:"origin,omitempty"`
	Destination string          `json:"destination"`
	DateRange   *DateRange      `json:"dateRange,omitempty"`
	Status      BackupStatus    `json:"status"`
	Tables      []TableManifest `json:"tables"`
	Error       string          `json:"error,omitempty"`
}

func (m BackupManifest) Restorable() bool {
	if m.Status != BackupCompleted || len(m.Tables) == 0 {
		return false
	}
	for _, table := range m.Tables {
		if table.Status != TableCompleted || table.DataFile == "" || table.CreateSQL == "" {
			return false
		}
	}
	return true
}

type RestoreConflictPolicy string

const (
	ConflictStop RestoreConflictPolicy = "stop"
	ConflictSkip RestoreConflictPolicy = "skip"
)

type RestoreRequest struct {
	ID         string                `json:"id,omitempty"`
	BackupPath string                `json:"backupPath"`
	TargetDB   string                `json:"targetDatabase"`
	Policy     RestoreConflictPolicy `json:"policy"`
}

type RestoreStatus string

const (
	RestorePreflight RestoreStatus = "preflight"
	RestoreRunning   RestoreStatus = "running"
	RestorePaused    RestoreStatus = "paused"
	RestoreCompleted RestoreStatus = "completed"
	RestoreFailed    RestoreStatus = "failed"
)

type RestoreTable struct {
	BackupRows  *int64      `json:"backupRows,string,omitempty"`
	TargetRows  *int64      `json:"targetRows,string,omitempty"`
	CountError  string      `json:"countError,omitempty"`
	UUID        string      `json:"uuid,omitempty"`
	Name        string      `json:"name"`
	Status      TableStatus `json:"status"`
	Skipped     bool        `json:"skipped,omitempty"`
	Error       string      `json:"error,omitempty"`
	StartedAt   time.Time   `json:"startedAt,omitempty"`
	CompletedAt time.Time   `json:"completedAt,omitempty"`
}

type RestoreTask struct {
	Endpoint   string                `json:"endpoint"`
	Version    int                   `json:"version"`
	ID         string                `json:"id"`
	CreatedAt  time.Time             `json:"createdAt"`
	UpdatedAt  time.Time             `json:"updatedAt"`
	BackupPath string                `json:"backupPath"`
	TargetDB   string                `json:"targetDatabase"`
	Policy     RestoreConflictPolicy `json:"policy"`
	Status     RestoreStatus         `json:"status"`
	Tables     []RestoreTable        `json:"tables"`
	Conflicts  []string              `json:"conflicts,omitempty"`
	Restored   []string              `json:"restored,omitempty"`
	Skipped    []string              `json:"skipped,omitempty"`
	Error      string                `json:"error,omitempty"`
}

type Schedule struct {
	ID        string        `json:"id"`
	Name      string        `json:"name"`
	Enabled   bool          `json:"enabled"`
	Hour      int           `json:"hour"`
	Minute    int           `json:"minute"`
	Backup    BackupRequest `json:"backup"`
	NextRun   time.Time     `json:"nextRun,omitempty"`
	LastRun   time.Time     `json:"lastRun,omitempty"`
	LastError string        `json:"lastError,omitempty"`
}

type TaskSummary struct {
	ID         string    `json:"id"`
	Kind       string    `json:"kind"`
	Status     string    `json:"status"`
	Progress   int       `json:"progress"`
	Message    string    `json:"message"`
	UpdatedAt  time.Time `json:"updatedAt"`
	Resumable  bool      `json:"resumable"`
	Restorable bool      `json:"restorable"`
	Path       string    `json:"path,omitempty"`
}
