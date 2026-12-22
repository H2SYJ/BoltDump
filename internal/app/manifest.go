package app

import (
	"path/filepath"
	"sort"

	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

type manifestDatePreview struct {
	Date   string            `json:"date"`
	Status model.TableStatus `json:"status"`
	Rows   int64             `json:"rows"`
	Bytes  int64             `json:"bytes"`
	Error  string            `json:"error,omitempty"`
}

type manifestTablePreview struct {
	Name   string                `json:"name"`
	Status model.TableStatus     `json:"status"`
	Rows   int64                 `json:"rows"`
	Bytes  int64                 `json:"bytes"`
	Error  string                `json:"error,omitempty"`
	Layout string                `json:"layout,omitempty"`
	Dates  []manifestDatePreview `json:"dates,omitempty"`
}

type manifestPreview struct {
	model.ExportConfig
	Path          string                 `json:"path"`
	Root          string                 `json:"root"`
	BackupDir     string                 `json:"backupDir"`
	ID            string                 `json:"id"`
	Database      string                 `json:"database"`
	Source        string                 `json:"source"`
	CurrentSource string                 `json:"currentSource"`
	Origin        string                 `json:"origin,omitempty"`
	OriginMatch   bool                   `json:"originMatch"`
	SourceMatch   bool                   `json:"sourceMatch"`
	Status        model.BackupStatus     `json:"status"`
	Tables        []manifestTablePreview `json:"tables"`
	Gaps          []model.ExportGap      `json:"gaps,omitempty"`
	DateRange     *model.DateRange       `json:"dateRange,omitempty"`
	Split         *model.SplitConfig     `json:"split,omitempty"`
	Staged        bool                   `json:"staged"`
	Completed     bool                   `json:"completed"`
	Resumable     bool                   `json:"resumable"`
	Message       string                 `json:"message"`
}

func (a *App) previewManifest(cfg Config, rawPath string) (manifestPreview, error) {
	store, manifest, path, err := storage.ReadManifestPath(rawPath)
	if err != nil {
		return manifestPreview{}, err
	}
	b, _, err := a.servicesFor(cfg, cfg.Active)
	if err != nil {
		return manifestPreview{}, err
	}
	currentSource := b.Source.Name()
	originMatch := manifest.Origin != "" && manifest.Origin == b.Origin()
	sourceMatch := manifest.Source != "" && manifest.Source == currentSource
	checkErr := b.CheckResume(manifest)
	completed := checkErr == nil && manifest.Status == model.BackupCompleted
	resumable := checkErr == nil && !completed
	message := "可以确认后续接"
	if checkErr != nil {
		message = checkErr.Error()
	} else if completed {
		message = "已完成，无需续接"
	}
	gaps := make(map[string][]model.ExportGap)
	for _, gap := range manifest.Gaps {
		if gap.Day != "" {
			gaps[gap.Table] = append(gaps[gap.Table], gap)
		}
	}
	tables := make([]manifestTablePreview, 0, len(manifest.Tables))
	for _, table := range manifest.Tables {
		tables = append(tables, manifestTablePreview{
			Name: table.Name, Status: table.Status, Rows: table.Rows, Bytes: table.Bytes,
			Error: table.Error, Layout: table.Layout, Dates: previewDates(table, gaps[table.Name]),
		})
	}
	return manifestPreview{
		ExportConfig: manifest.ExportConfig,
		Path:         path, Root: store.Root, BackupDir: filepath.Dir(path), ID: manifest.ID,
		Database: manifest.Database, Source: manifest.Source, CurrentSource: currentSource,
		Origin: manifest.Origin, OriginMatch: originMatch, SourceMatch: sourceMatch,
		Status: manifest.Status, Tables: tables, Gaps: manifest.Gaps, DateRange: manifest.DateRange,
		Split: manifest.Split, Staged: manifest.Staged, Completed: completed,
		Resumable: resumable, Message: message,
	}, nil
}

// A slice describes current progress, even if an older committed file exists.
// Outstanding gaps take precedence and carry the reason for the failure.
func previewDates(table model.TableManifest, gaps []model.ExportGap) []manifestDatePreview {
	byDay := make(map[string]manifestDatePreview)
	for _, file := range table.DateFiles {
		byDay[file.Date] = manifestDatePreview{Date: file.Date, Status: model.TableCompleted, Rows: file.Rows, Bytes: file.Bytes}
	}
	for _, slice := range table.Slices {
		byDay[slice.Day] = manifestDatePreview{Date: slice.Day, Status: slice.Status, Rows: slice.Rows, Bytes: slice.Bytes}
	}
	for _, gap := range gaps {
		byDay[gap.Day] = manifestDatePreview{Date: gap.Day, Status: model.TableFailed, Error: gap.Reason}
	}
	dates := make([]manifestDatePreview, 0, len(byDay))
	for _, day := range byDay {
		dates = append(dates, day)
	}
	sort.Slice(dates, func(i, j int) bool { return dates[i].Date < dates[j].Date })
	return dates
}
