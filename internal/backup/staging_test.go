package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

func fastStagedService(source clickhouse.Source, stagingDir string, recorder *progressRecorder) *Service {
	var progress ProgressFunc
	if recorder != nil {
		progress = recorder.record
	}
	svc := NewService(nil, source, "test-origin", progress)
	svc.StagingDir = stagingDir
	svc.RetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	svc.wait = func(ctx context.Context, _ time.Duration) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	return svc
}

type progressRecorder struct {
	mu     sync.Mutex
	events []Progress
}

func (p *progressRecorder) record(pr Progress) {
	p.mu.Lock()
	p.events = append(p.events, pr)
	p.mu.Unlock()
}

func (p *progressRecorder) stages() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, ev := range p.events {
		if ev.Stage != "" && (len(out) == 0 || out[len(out)-1] != ev.Stage) {
			out = append(out, ev.Stage)
		}
	}
	return out
}

func (p *progressRecorder) hasStage(stage, table, day string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, ev := range p.events {
		if ev.Stage == stage && ev.Table == table && (day == "" || strings.Contains(ev.Message, day)) {
			return true
		}
	}
	return false
}

func (p *progressRecorder) stageCount(stage, table string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, ev := range p.events {
		if ev.Stage == stage && ev.Table == table {
			n++
		}
	}
	return n
}

type partialFailFile struct {
	*os.File
	failed bool
}

func (f *partialFailFile) Write(p []byte) (int, error) {
	if !f.failed {
		f.failed = true
		n := len(p) / 2
		if n > 0 {
			_, _ = f.File.Write(p[:n])
		}
		return n, errors.New("connection reset by peer")
	}
	return f.File.Write(p)
}

// installDestFailures makes the first n opens of a destination .part file
// return a writer that fails once mid-write, simulating an interrupted NAS
// copy. Staging/local files are untouched.
func installDestFailures(svc *Service, dest string, failures *int32) {
	root := filepath.Clean(dest)
	svc.OpenFile = func(path string, flag int, perm os.FileMode) (ExportFile, error) {
		f, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		clean := filepath.Clean(path)
		if strings.HasPrefix(clean, root) && strings.HasSuffix(clean, ".part") && strings.Contains(clean, string(os.PathSeparator)+"tables"+string(os.PathSeparator)) {
			if atomic.AddInt32(failures, -1) >= 0 {
				return &partialFailFile{File: f}, nil
			}
			atomic.AddInt32(failures, 1)
		}
		return f, nil
	}
}

func fileDigest(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func walkFiles(t *testing.T, root string) []string {
	t.Helper()
	if _, err := os.Stat(root); os.IsNotExist(err) {
		return nil
	}
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestStagedDayBackupMatchesDirectOutputAndCleansStaging(t *testing.T) {
	req := func(dest string) model.BackupRequest {
		return model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
			Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
		}
	}
	directSvc := NewService(nil, &recordingSource{}, "test-origin", nil)
	directDest := t.TempDir()
	directManifest, err := directSvc.Start(context.Background(), req(directDest))
	if err != nil || directManifest.Status != model.BackupCompleted {
		t.Fatalf("direct backup failed: %v %+v", err, directManifest)
	}

	stagingDir := t.TempDir()
	source := &recordingSource{}
	rec := &progressRecorder{}
	stagedSvc := fastStagedService(source, stagingDir, rec)
	stagedSvc.ForceStaging = true
	stagedDest := t.TempDir()
	stagedManifest, err := stagedSvc.Start(context.Background(), req(stagedDest))
	if err != nil || stagedManifest.Status != model.BackupCompleted {
		t.Fatalf("staged backup failed: %v %+v", err, stagedManifest)
	}
	if !stagedManifest.Staged {
		t.Fatal("network target manifest must record staged=true")
	}
	if len(source.calls) != 3 {
		t.Fatalf("expected 3 queries (one per day), got %d", len(source.calls))
	}
	if got := len(walkFiles(t, stagingDir)); got != 0 {
		t.Fatalf("staging directory must be cleaned after verified copy, still has %d files: %v", got, walkFiles(t, stagingDir))
	}
	directTable := directManifest.Tables[0]
	stagedTable := stagedManifest.Tables[0]
	if len(stagedTable.Slices) != len(directTable.Slices) || len(stagedTable.DateFiles) != len(directTable.DateFiles) {
		t.Fatalf("slice/date file count differs: direct=%+v staged=%+v", directTable, stagedTable)
	}
	directStore, _ := storage.NewStore(directDest)
	stagedStore, _ := storage.NewStore(stagedDest)
	for i := range directTable.DateFiles {
		d := directTable.DateFiles[i]
		s := stagedTable.DateFiles[i]
		if d.Date != s.Date || d.Digest != s.Digest || d.Rows != s.Rows || d.Bytes != s.Bytes {
			t.Fatalf("day %d metadata differs: direct=%+v staged=%+v", i, d, s)
		}
		directData, _ := os.ReadFile(directStore.DayFilePath(directManifest.ID, "events", d.Date))
		stagedData, _ := os.ReadFile(stagedStore.DayFilePath(stagedManifest.ID, "events", s.Date))
		if string(directData) != string(stagedData) {
			t.Fatalf("day %s bytes differ: direct=%q staged=%q", d.Date, directData, stagedData)
		}
		slice := stagedTable.Slices[i]
		if slice.Stage != model.StageCommitted {
			t.Fatalf("slice %s must end committed, got %q", slice.Day, slice.Stage)
		}
		if slice.ConfirmedBytes != slice.Bytes || slice.StagingBytes != slice.Bytes || slice.StagingPath == "" {
			t.Fatalf("slice %s missing staging/confirmed metadata: %+v", slice.Day, slice)
		}
		if slice.Metrics == nil || slice.Metrics.Result != "completed" || !slice.Metrics.StagingUsed {
			t.Fatalf("slice %s missing completed staging metrics: %+v", slice.Day, slice.Metrics)
		}
	}
	// Stage progression must show query->local, copy, commit for a staged run.
	stages := rec.stages()
	joined := strings.Join(stages, ">")
	for _, want := range []string{StageQueryToLocal, StageCopyToNAS, StageCommit} {
		if !strings.Contains(joined, want) {
			t.Fatalf("progress stages %v missing %q", stages, want)
		}
	}
}

func TestCopyFailureRetriesFromStagingWithoutRequery(t *testing.T) {
	var failures int32 = 1
	stagingDir := t.TempDir()
	dest := t.TempDir()
	source := &recordingSource{}
	rec := &progressRecorder{}
	svc := fastStagedService(source, stagingDir, rec)
	svc.ForceStaging = true
	installDestFailures(svc, dest, &failures)
	manifest, err := svc.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: dest})
	if err != nil || manifest.Status != model.BackupCompleted {
		t.Fatalf("staged backup should recover from interrupted copy: %v %+v", err, manifest)
	}
	if len(source.calls) != 1 {
		t.Fatalf("copy failure must not re-query ClickHouse, got %d calls", len(source.calls))
	}
	table := manifest.Tables[0]
	if table.Metrics == nil || table.Metrics.Retries < 1 {
		t.Fatalf("expected retry metric after copy failure, got %+v", table.Metrics)
	}
	store, _ := storage.NewStore(dest)
	finalPath := store.TablePath(manifest.ID, "events")
	if got, want := fileDigest(t, finalPath), table.Digest; got != want {
		t.Fatalf("committed digest mismatch: got %s want %s", got, want)
	}
	if _, err := os.Stat(finalPath + ".part"); !os.IsNotExist(err) {
		t.Fatalf("failed copy temp file must be removed: %v", err)
	}
	if got := walkFiles(t, stagingDir); len(got) != 0 {
		t.Fatalf("staging must be cleaned after verified copy: %v", got)
	}
	if table.Stage != model.StageCommitted || table.ConfirmedBytes != table.Bytes || table.StagingBytes != table.Bytes {
		t.Fatalf("manifest must record confirmed bytes/digest after copy: %+v", table)
	}
	if !rec.hasStage(StageCopyToNAS, "events", "") {
		t.Fatalf("progress did not report copy stage: %+v", rec.events)
	}
}

func TestCopyFailureRetainsStagingForRestartResumeWithoutRequery(t *testing.T) {
	var failures int32 = 1000
	stagingDir := t.TempDir()
	dest := t.TempDir()
	source := &recordingSource{}
	svc := fastStagedService(source, stagingDir, nil)
	svc.ForceStaging = true
	installDestFailures(svc, dest, &failures)
	failed, err := svc.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: dest})
	if err == nil {
		t.Fatal("expected gap error when every copy attempt fails")
	}
	if failed.Status != model.BackupFailed || len(failed.Gaps) == 0 || failed.Tables[0].Status != model.TableFailed {
		t.Fatalf("expected failed manifest with gap: %+v", failed)
	}
	if len(source.calls) != 1 {
		t.Fatalf("query must run only once before copy retries are exhausted, got %d", len(source.calls))
	}
	table := failed.Tables[0]
	if table.Stage != model.StageStaged || table.StagingPath == "" || table.StagingBytes == 0 || table.Digest == "" {
		t.Fatalf("failed manifest must keep staging metadata: %+v", table)
	}
	store, _ := storage.NewStore(dest)
	finalPath := store.TablePath(failed.ID, "events")
	if _, err := os.Stat(finalPath); !os.IsNotExist(err) {
		t.Fatalf("final destination file must not exist after copy failure: %v", err)
	}
	if _, err := os.Stat(finalPath + ".part"); !os.IsNotExist(err) {
		t.Fatalf("destination .part must be removed after copy failure: %v", err)
	}
	stagingAbs := filepath.Join(stagingDir, filepath.FromSlash(table.StagingPath))
	info, err := os.Stat(stagingAbs)
	if err != nil || info.Size() != table.StagingBytes {
		t.Fatalf("complete local staging file must be retained: %v %+v", err, info)
	}
	if got := fileDigest(t, stagingAbs); got != table.Digest {
		t.Fatalf("retained staging digest mismatch: got %s want %s", got, table.Digest)
	}

	// Simulate a fresh process/restart resuming from the same directories.
	source2 := &recordingSource{}
	svc2 := fastStagedService(source2, stagingDir, nil)
	svc2.ForceStaging = true
	resumed, err := svc2.Resume(context.Background(), dest, failed.ID)
	if err != nil || resumed.Status != model.BackupCompleted {
		t.Fatalf("resume from retained staging failed: %v %+v", err, resumed)
	}
	if len(source2.calls) != 0 {
		t.Fatalf("resume must only copy retained staging and never re-query, got %d calls", len(source2.calls))
	}
	if got, want := fileDigest(t, finalPath), table.Digest; got != want {
		t.Fatalf("resumed destination digest mismatch: got %s want %s", got, want)
	}
	if got := walkFiles(t, stagingDir); len(got) != 0 {
		t.Fatalf("staging must be cleaned after resumed copy, got %v", got)
	}
	if len(resumed.Gaps) != 0 || resumed.Tables[0].Stage != model.StageCommitted || resumed.Tables[0].ConfirmedBytes != table.StagingBytes {
		t.Fatalf("resumed manifest not marked confirmed: %+v", resumed.Tables[0])
	}
}

func TestIncompleteOrCorruptStagingRequeriesClickHouse(t *testing.T) {
	for _, tc := range []struct {
		name   string
		damage func(t *testing.T, stagingAbs string)
	}{
		{"truncated", func(t *testing.T, stagingAbs string) {
			if err := os.Truncate(stagingAbs, 5); err != nil {
				t.Fatal(err)
			}
		}},
		{"digest-mismatch", func(t *testing.T, stagingAbs string) {
			data, err := os.ReadFile(stagingAbs)
			if err != nil {
				t.Fatal(err)
			}
			for i := range data {
				data[i] = 'x'
				if data[i] == '\n' {
					data[i] = '\n'
				}
			}
			if err := os.WriteFile(stagingAbs, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failures int32 = 1000
			stagingDir := t.TempDir()
			dest := t.TempDir()
			source := &recordingSource{}
			svc := fastStagedService(source, stagingDir, nil)
			svc.ForceStaging = true
			installDestFailures(svc, dest, &failures)
			failed, err := svc.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: dest})
			if err == nil || failed.Tables[0].Stage != model.StageStaged {
				t.Fatalf("setup failed: %v %+v", err, failed)
			}
			table := failed.Tables[0]
			stagingAbs := filepath.Join(stagingDir, filepath.FromSlash(table.StagingPath))
			tc.damage(t, stagingAbs)

			source2 := &recordingSource{}
			svc2 := fastStagedService(source2, stagingDir, nil)
			svc2.ForceStaging = true
			resumed, err := svc2.Resume(context.Background(), dest, failed.ID)
			if err != nil || resumed.Status != model.BackupCompleted {
				t.Fatalf("resume after damaged staging failed: %v %+v", err, resumed)
			}
			if len(source2.calls) != 1 {
				t.Fatalf("incomplete/corrupt staging must re-run exactly one day/table query, got %d calls", len(source2.calls))
			}
			store, _ := storage.NewStore(dest)
			if got, want := fileDigest(t, store.TablePath(resumed.ID, "events")), resumed.Tables[0].Digest; got != want {
				t.Fatalf("re-exported digest mismatch: got %s want %s", got, want)
			}
			if got := walkFiles(t, stagingDir); len(got) != 0 {
				t.Fatalf("staging must be cleaned after recovery, got %v", got)
			}
		})
	}
}

type blockingCopyFile struct {
	*os.File
	ctx     context.Context
	once    sync.Once
	started chan struct{}
}

func (f *blockingCopyFile) Write(p []byte) (int, error) {
	f.once.Do(func() { close(f.started) })
	<-f.ctx.Done()
	return 0, f.ctx.Err()
}

func TestCancelDuringCopyRetainsResumableStagingAndRemovesPartialTarget(t *testing.T) {
	stagingDir := t.TempDir()
	dest := t.TempDir()
	source := &recordingSource{}
	svc := fastStagedService(source, stagingDir, nil)
	svc.ForceStaging = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	var once sync.Once
	root := filepath.Clean(dest)
	svc.OpenFile = func(path string, flag int, perm os.FileMode) (ExportFile, error) {
		f, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		clean := filepath.Clean(path)
		if strings.HasPrefix(clean, root) && strings.HasSuffix(clean, ".part") && strings.Contains(clean, string(os.PathSeparator)+"tables"+string(os.PathSeparator)) {
			bf := &blockingCopyFile{File: f, ctx: ctx, started: started}
			once.Do(func() {})
			return bf, nil
		}
		return f, nil
	}
	done := make(chan struct{})
	var manifest model.BackupManifest
	var startErr error
	go func() {
		defer close(done)
		manifest, startErr = svc.Start(ctx, model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: dest})
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("copy stage never started")
	}
	cancel()
	<-done
	if startErr == nil || !errors.Is(startErr, context.Canceled) {
		t.Fatalf("expected cancel error, got %v", startErr)
	}
	if manifest.Status != model.BackupInterrupted {
		t.Fatalf("expected interrupted manifest, got %+v", manifest.Status)
	}
	if len(source.calls) != 1 {
		t.Fatalf("expected one query, got %d", len(source.calls))
	}
	table := manifest.Tables[0]
	if table.Stage != model.StageStaged || table.StagingPath == "" || table.StagingBytes == 0 || table.Digest == "" {
		t.Fatalf("cancelled copy must retain staging metadata: %+v", table)
	}
	stagingAbs := filepath.Join(stagingDir, filepath.FromSlash(table.StagingPath))
	if info, err := os.Stat(stagingAbs); err != nil || info.Size() != table.StagingBytes {
		t.Fatalf("staging file must be retained after cancel: %v %+v", err, info)
	}
	store, _ := storage.NewStore(dest)
	finalPath := store.TablePath(manifest.ID, "events")
	if _, err := os.Stat(finalPath + ".part"); !os.IsNotExist(err) {
		t.Fatalf("partial destination file must be removed on cancel: %v", err)
	}
	if _, err := os.Stat(finalPath); !os.IsNotExist(err) {
		t.Fatalf("final destination file must not exist after cancel: %v", err)
	}

	// Resume on a fresh service copies the retained staging without querying.
	source2 := &recordingSource{}
	svc2 := fastStagedService(source2, stagingDir, nil)
	svc2.ForceStaging = true
	resumed, err := svc2.Resume(context.Background(), dest, manifest.ID)
	if err != nil || resumed.Status != model.BackupCompleted {
		t.Fatalf("resume after cancel failed: %v %+v", err, resumed)
	}
	if len(source2.calls) != 0 {
		t.Fatalf("resume after cancel must not re-query, got %d calls", len(source2.calls))
	}
	if got := fileDigest(t, finalPath); got != table.Digest {
		t.Fatalf("resumed file digest mismatch: got %s want %s", got, table.Digest)
	}
	if got := walkFiles(t, stagingDir); len(got) != 0 {
		t.Fatalf("staging must be cleaned after resumed copy, got %v", got)
	}
}

func TestStagingPreflightFreeSpaceAndNetworkRejectedBeforeQuery(t *testing.T) {
	dest := t.TempDir()
	source := &recordingSource{}
	svc := fastStagedService(source, t.TempDir(), nil)
	svc.ForceStaging = true
	svc.FreeSpace = func(string) (uint64, error) { return 1 << 20, nil }
	_, err := svc.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: dest})
	if err == nil || !strings.Contains(err.Error(), "可用空间不足") {
		t.Fatalf("expected free-space preflight error, got %v", err)
	}
	if len(source.calls) != 0 {
		t.Fatalf("free-space failure must happen before any ClickHouse query, got %d calls", len(source.calls))
	}
	if _, statErr := os.Stat(filepath.Join(dest, "backups")); !os.IsNotExist(statErr) {
		t.Fatalf("preflight failure must happen before creating a backup manifest: %v", statErr)
	}

	svc2 := fastStagedService(&recordingSource{}, `\\server\share\staging`, nil)
	svc2.ForceStaging = true
	_, err = svc2.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: dest})
	if err == nil || !strings.Contains(err.Error(), "网络共享") {
		t.Fatalf("expected network staging path rejection, got %v", err)
	}

	// With enough free space the same staged path starts and finishes.
	source3 := &recordingSource{}
	svc3 := fastStagedService(source3, t.TempDir(), nil)
	svc3.ForceStaging = true
	svc3.FreeSpace = func(string) (uint64, error) { return 1 << 30, nil }
	manifest, err := svc3.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: t.TempDir()})
	if err != nil || manifest.Status != model.BackupCompleted || !manifest.Staged {
		t.Fatalf("staged backup with enough free space failed: %v %+v", err, manifest)
	}
}

func deepCopyManifest(t *testing.T, m model.BackupManifest) model.BackupManifest {
	t.Helper()
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var out model.BackupManifest
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestManifestWriteReductionAndCompletionCheckpoints(t *testing.T) {
	source := &recordingSource{}
	svc := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	var mu sync.Mutex
	var snapshots []model.BackupManifest
	svc.ManifestHook = func(m model.BackupManifest) error {
		mu.Lock()
		snapshots = append(snapshots, deepCopyManifest(t, m))
		mu.Unlock()
		return nil
	}
	manifest, err := svc.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
	})
	if err != nil || manifest.Status != model.BackupCompleted {
		t.Fatalf("backup failed: %v %+v", err, manifest)
	}
	writes := svc.ManifestWrites()
	// Legacy baseline for 3 days × concurrency 1 was 11 manifest writes
	// (start, plan, table-in-progress, slice-in-progress+completion per day,
	// table finalize, final). New path drops per-table/per-slice start writes.
	const legacyWrites = 11
	if writes >= legacyWrites {
		t.Fatalf("manifest writes not reduced: got %d, legacy %d", writes, legacyWrites)
	}
	if writes > 7 {
		t.Fatalf("expected at most 7 manifest writes for 3 local days, got %d", writes)
	}
	// Every day must have a completion checkpoint where the manifest records
	// that slice as completed (not only the final manifest at the end).
	mu.Lock()
	defer mu.Unlock()
	for i, slice := range manifest.Tables[0].Slices {
		found := false
		for _, snap := range snapshots {
			if len(snap.Tables) == 0 || len(snap.Tables[0].Slices) <= i {
				continue
			}
			cp := snap.Tables[0].Slices[i]
			if cp.Status == model.TableCompleted && cp.Digest == slice.Digest && cp.Rows == slice.Rows {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("slice %d has no persisted completion checkpoint", i)
		}
	}
}

func TestManifestWriteFailureDoesNotMarkUnitComplete(t *testing.T) {
	source := &recordingSource{}
	svc := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	var mu sync.Mutex
	failedOnce := false
	failedDay := ""
	svc.ManifestHook = func(m model.BackupManifest) error {
		mu.Lock()
		defer mu.Unlock()
		if failedOnce {
			return nil
		}
		for _, table := range m.Tables {
			for _, slice := range table.Slices {
				if slice.Status == model.TableCompleted {
					failedOnce = true
					failedDay = slice.Day
					return errors.New("simulated manifest write failure")
				}
			}
		}
		return nil
	}
	manifest, err := svc.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
	})
	if err == nil {
		t.Fatal("expected manifest write failure")
	}
	store, _ := storage.NewStore(dest)
	loaded, loadErr := store.LoadManifest(manifest.ID)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if failedDay == "" {
		t.Fatal("hook never observed a slice completion checkpoint")
	}
	failedSliceFound := false
	for _, slice := range loaded.Tables[0].Slices {
		if slice.Day == failedDay {
			failedSliceFound = true
			if slice.Status == model.TableCompleted || slice.Digest != "" {
				t.Fatalf("manifest write failed yet slice %s marked completed on disk: %+v", failedDay, slice)
			}
		}
	}
	if !failedSliceFound {
		t.Fatalf("failed day %s missing from persisted manifest", failedDay)
	}
	if loaded.Restorable() || loaded.Status == model.BackupCompleted {
		t.Fatalf("failed manifest must not be restorable/completed: %+v", loaded)
	}
	callsBefore := len(source.calls)
	resumed, err := svc.Resume(context.Background(), dest, manifest.ID)
	if err != nil || resumed.Status != model.BackupCompleted {
		t.Fatalf("resume after manifest write failure failed: %v %+v", err, resumed)
	}
	if len(source.calls) <= callsBefore {
		t.Fatalf("resume must re-export the slice whose completion was not persisted")
	}
	for _, slice := range resumed.Tables[0].Slices {
		if slice.Status != model.TableCompleted {
			t.Fatalf("resumed manifest still has incomplete slice: %+v", slice)
		}
	}
}

func TestStagedManifestCheckpointsRecordStagingMetadata(t *testing.T) {
	source := &recordingSource{}
	svc := fastStagedService(source, t.TempDir(), nil)
	svc.ForceStaging = true
	dest := t.TempDir()
	var mu sync.Mutex
	var snapshots []model.BackupManifest
	svc.ManifestHook = func(m model.BackupManifest) error {
		mu.Lock()
		snapshots = append(snapshots, deepCopyManifest(t, m))
		mu.Unlock()
		return nil
	}
	rng := &model.DateRange{Column: "created", From: utcTime(2026, 1, 1), To: utcTime(2026, 1, 3)}
	manifest, err := svc.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: rng,
		Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
	})
	if err != nil || manifest.Status != model.BackupCompleted {
		t.Fatalf("staged backup failed: %v %+v", err, manifest)
	}
	if writes := svc.ManifestWrites(); writes > 8 {
		t.Fatalf("expected <= 8 manifest writes for 2 staged days (start, plan, staged+completion per day, finalize, final), got %d", writes)
	}
	mu.Lock()
	defer mu.Unlock()
	foundStaged, foundCommitted := false, false
	for _, snap := range snapshots {
		for _, slice := range snap.Tables[0].Slices {
			if slice.Stage == model.StageStaged && slice.StagingPath != "" && slice.StagingBytes > 0 && slice.Digest != "" && slice.ConfirmedBytes == 0 && slice.Status != model.TableCompleted {
				foundStaged = true
			}
			if slice.Stage == model.StageCommitted && slice.ConfirmedBytes == slice.Bytes && slice.Digest != "" && slice.Status == model.TableCompleted {
				foundCommitted = true
			}
		}
	}
	if !foundStaged {
		t.Fatal("manifest never recorded a staged checkpoint with path/bytes/digest before completion")
	}
	if !foundCommitted {
		t.Fatal("manifest never recorded confirmed bytes/digest after commit")
	}
}

func TestLocalLiveStateAndUnitMetricsWithoutManifestWrites(t *testing.T) {
	svc := NewService(nil, &recordingSource{}, "test-origin", nil)
	svc.LocalStateDir = t.TempDir()
	dest := t.TempDir()
	manifest, err := svc.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: dest})
	if err != nil || manifest.Status != model.BackupCompleted {
		t.Fatalf("backup failed: %v %+v", err, manifest)
	}
	if writes := svc.ManifestWrites(); writes > 3 {
		t.Fatalf("live progress must not add destination manifest writes, got %d", writes)
	}
	files := walkFiles(t, svc.LocalStateDir)
	if len(files) == 0 {
		t.Fatal("expected local live state file")
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	var live liveState
	if err := json.Unmarshal(data, &live); err != nil {
		t.Fatal(err)
	}
	if live.BackupID != manifest.ID || live.Stage == "" || live.StagingDir == "" {
		t.Fatalf("incomplete local live state: %+v", live)
	}
	if live.Unit == nil || live.Unit.Result != "completed" || live.Unit.TotalMs < 0 || live.Unit.StageSumMs < 0 {
		t.Fatalf("live state missing final unit metrics: %+v", live.Unit)
	}
	if manifest.Tables[0].Metrics == nil || manifest.Tables[0].Metrics.Result != "completed" {
		t.Fatalf("manifest missing table unit metrics: %+v", manifest.Tables[0].Metrics)
	}
}

type gatedCopyFile struct {
	*os.File
	ctx     context.Context
	once    sync.Once
	started chan struct{}
	release <-chan struct{}
}

func (f *gatedCopyFile) Write(p []byte) (int, error) {
	f.once.Do(func() { close(f.started) })
	select {
	case <-f.release:
		return f.File.Write(p)
	case <-f.ctx.Done():
		return 0, f.ctx.Err()
	}
}

// gateFirstDecisionCopy blocks the first destination .part write until the
// returned release channel is closed, simulating a slow NAS copy while
// letting later destination files (including retries) proceed.
func gateFirstDecisionCopy(svc *Service, dest string, ctx context.Context) (started chan struct{}, release chan struct{}) {
	started = make(chan struct{})
	release = make(chan struct{})
	var mu sync.Mutex
	gated := false
	root := filepath.Clean(dest)
	svc.OpenFile = func(path string, flag int, perm os.FileMode) (ExportFile, error) {
		f, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		clean := filepath.Clean(path)
		if strings.HasPrefix(clean, root) && strings.HasSuffix(clean, ".part") && strings.Contains(clean, string(os.PathSeparator)+"tables"+string(os.PathSeparator)) {
			mu.Lock()
			if !gated {
				gated = true
				mu.Unlock()
				return &gatedCopyFile{File: f, ctx: ctx, started: started, release: release}, nil
			}
			mu.Unlock()
		}
		return f, nil
	}
	return started, release
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func (f *recordingSource) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func TestStagedPipelineQueriesNextDayWhileCopyBlocked(t *testing.T) {
	dest := t.TempDir()
	stagingDir := t.TempDir()
	source := &recordingSource{}
	rec := &progressRecorder{}
	svc := fastStagedService(source, stagingDir, rec)
	svc.ForceStaging = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, release := gateFirstDecisionCopy(svc, dest, ctx)

	done := make(chan struct{})
	var manifest model.BackupManifest
	var startErr error
	go func() {
		defer close(done)
		manifest, startErr = svc.Start(ctx, model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
			Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
		})
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("first copy never started")
	}
	// While day 1 is still blocked in NAS copy, a second day must complete its
	// query + local staging without waiting for the copy to finish (producer
	// goroutine scheduling order across days is nondeterministic).
	deadline := time.Now().Add(5 * time.Second)
	for !(source.callCount() >= 2 && rec.stageCount(StageQueryToLocal, "events") >= 2) {
		select {
		case <-done:
			t.Fatalf("backup ended early: %v calls=%d events=%+v", startErr, source.callCount(), rec.events)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for day 2 query+staging during copy: calls=%d events=%+v", source.callCount(), rec.events)
		}
		time.Sleep(2 * time.Millisecond)
	}
	select {
	case <-done:
		t.Fatal("backup finished while NAS copy was still blocked")
	default:
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("backup did not finish after copy release")
	}
	if startErr != nil || manifest.Status != model.BackupCompleted {
		t.Fatalf("staged pipeline failed: %v %+v", startErr, manifest)
	}
	if got := source.callCount(); got != 3 {
		t.Fatalf("expected exactly 3 day queries, got %d", got)
	}
	if got := len(walkFiles(t, stagingDir)); got != 0 {
		t.Fatalf("staging must be cleaned after completion, got %v", walkFiles(t, stagingDir))
	}
	table := manifest.Tables[0]
	if table.Status != model.TableCompleted || len(table.DateFiles) != 3 {
		t.Fatalf("table not complete: %+v", table)
	}
	for _, slice := range table.Slices {
		if slice.Stage != model.StageCommitted || slice.ConfirmedBytes != slice.Bytes || slice.Metrics == nil {
			t.Fatalf("slice %s missing committed pipeline metadata: %+v", slice.Day, slice)
		}
		m := slice.Metrics
		sum := m.QueueWaitMs + m.RetryWaitMs + m.QueryMs + m.ReadMs + m.LocalWriteMs + m.FlushSyncMs + m.CopyMs + m.CommitMs + m.ManifestMs
		if m.StageSumMs != sum {
			t.Fatalf("slice %s stage sum mismatch: %d != %d (%+v)", slice.Day, m.StageSumMs, sum, m)
		}
		if m.Result != "completed" || !m.StagingUsed || m.Rows == 0 || m.Bytes == 0 {
			t.Fatalf("slice %s metrics incomplete: %+v", slice.Day, m)
		}
		if m.Hint != "" && !strings.Contains(m.Hint, "仅基于本次样本") {
			t.Fatalf("hint must remain advisory: %q", m.Hint)
		}
	}
}

func TestStagedPipelineCopyRetriesWhileNextDaysContinueQuerying(t *testing.T) {
	dest := t.TempDir()
	stagingDir := t.TempDir()
	var failures int32 = 1
	source := &recordingSource{}
	svc := fastStagedService(source, stagingDir, nil)
	svc.ForceStaging = true
	svc.QueueCapacity = 3
	svc.CopyWorkers = 1
	installDestFailures(svc, dest, &failures)
	retryEntered := make(chan struct{})
	retryRelease := make(chan struct{})
	var retryOnce sync.Once
	svc.wait = func(ctx context.Context, _ time.Duration) error {
		retryOnce.Do(func() { close(retryEntered) })
		select {
		case <-retryRelease:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan struct{})
	var manifest model.BackupManifest
	var startErr error
	go func() {
		defer close(done)
		manifest, startErr = svc.Start(context.Background(), model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
			Split: &model.SplitConfig{Enabled: true, Concurrency: 2},
		})
	}()
	select {
	case <-retryEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("copy retry wait never started")
	}
	waitFor(t, "all days queried while copy retry waits", func() bool {
		return source.callCount() == 3
	})
	if atomic.LoadInt32(&failures) > 0 {
		t.Fatalf("first copy should have failed before retry wait, failures left %d", failures)
	}
	close(retryRelease)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("backup did not finish after copy retry")
	}
	if startErr != nil || manifest.Status != model.BackupCompleted {
		t.Fatalf("pipeline should complete after copy retry: %v %+v", startErr, manifest)
	}
	if got := source.callCount(); got != 3 {
		t.Fatalf("copy failure retry must not re-query ClickHouse, got %d calls", got)
	}
	totalRetries := 0
	for _, slice := range manifest.Tables[0].Slices {
		if slice.Metrics != nil {
			totalRetries += slice.Metrics.Retries
		}
	}
	if totalRetries < 1 {
		t.Fatalf("expected an independent copy retry metric, got %+v", manifest.Tables[0].Slices)
	}
	if got := walkFiles(t, stagingDir); len(got) != 0 {
		t.Fatalf("staging must be cleaned after retried copy, got %v", got)
	}
}

func TestStagedPipelineBackpressureStagingCapAndFreeSpace(t *testing.T) {
	t.Run("capacity-cap", func(t *testing.T) {
		dest := t.TempDir()
		source := &recordingSource{}
		svc := fastStagedService(source, t.TempDir(), nil)
		svc.ForceStaging = true
		svc.StagingMaxBytes = 1
		svc.CopyWorkers = 1
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		started, release := gateFirstDecisionCopy(svc, dest, ctx)
		done := make(chan struct{})
		var manifest model.BackupManifest
		var err error
		go func() {
			defer close(done)
			manifest, err = svc.Start(ctx, model.BackupRequest{
				Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
				Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
			})
		}()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("copy never started")
		}
		// Day 1 staging already fills the 1-byte cap, so day 2 query must
		// remain paused while day 1 copy is still in flight.
		time.Sleep(80 * time.Millisecond)
		if got := source.callCount(); got != 1 {
			t.Fatalf("staging cap should pause next query until copy frees space, got %d calls", got)
		}
		close(release)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("backup did not finish")
		}
		if err != nil || manifest.Status != model.BackupCompleted || source.callCount() != 3 {
			t.Fatalf("capacity backpressure run failed: %v calls=%d %+v", err, source.callCount(), manifest)
		}
	})

	t.Run("reserved-free-space", func(t *testing.T) {
		dest := t.TempDir()
		source := &recordingSource{}
		svc := fastStagedService(source, t.TempDir(), nil)
		svc.ForceStaging = true
		svc.MinStagingFree = 100
		svc.StagingMaxBytes = 1 << 30
		var lowFree atomic.Bool
		var recovered atomic.Bool
		var freeCalls atomic.Int32
		svc.FreeSpace = func(string) (uint64, error) {
			// Allow preflight + day 1 admission, then simulate the disk
			// dropping below the reserve before day 2 admission runs.
			if recovered.Load() {
				return 1 << 30, nil
			}
			if lowFree.Load() {
				return 1, nil
			}
			if freeCalls.Add(1) <= 2 {
				return 1 << 30, nil
			}
			return 1, nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		started, release := gateFirstDecisionCopy(svc, dest, ctx)
		done := make(chan struct{})
		var manifest model.BackupManifest
		var err error
		go func() {
			defer close(done)
			manifest, err = svc.Start(ctx, model.BackupRequest{
				Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
				Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
			})
		}()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("copy never started")
		}
		lowFree.Store(true)
		time.Sleep(80 * time.Millisecond)
		if got := source.callCount(); got != 1 {
			t.Fatalf("insufficient reserved free space should pause next query, got %d calls", got)
		}
		// Free space recovers and the copy finishes; the paused query resumes.
		lowFree.Store(false)
		recovered.Store(true)
		close(release)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("backup did not finish")
		}
		if err != nil || manifest.Status != model.BackupCompleted || source.callCount() != 3 {
			t.Fatalf("free-space backpressure run failed: %v calls=%d %+v", err, source.callCount(), manifest)
		}
	})

	t.Run("reserved-space-fails-fast-without-work", func(t *testing.T) {
		source := &recordingSource{}
		svc := fastStagedService(source, t.TempDir(), nil)
		svc.ForceStaging = true
		svc.MinStagingFree = 100
		calls := 0
		var mu sync.Mutex
		svc.FreeSpace = func(string) (uint64, error) {
			mu.Lock()
			defer mu.Unlock()
			calls++
			if calls == 1 {
				return 1 << 30, nil // preflight passes
			}
			return 1, nil // disk fills before any query can start
		}
		_, err := svc.Start(context.Background(), model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: t.TempDir(), DateRange: dayRange(),
			Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
		})
		if err == nil || !strings.Contains(err.Error(), "预留空间不足") {
			t.Fatalf("expected reserved-space failure, got %v", err)
		}
		if source.callCount() != 0 {
			t.Fatalf("reserved-space failure must fail before any query, got %d calls", source.callCount())
		}
	})

	t.Run("queue-full", func(t *testing.T) {
		dest := t.TempDir()
		source := &recordingSource{}
		svc := fastStagedService(source, t.TempDir(), nil)
		svc.ForceStaging = true
		svc.StagingMaxBytes = 1 << 30
		svc.QueueCapacity = 1
		svc.CopyWorkers = 1
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		started, release := gateFirstDecisionCopy(svc, dest, ctx)
		done := make(chan struct{})
		var manifest model.BackupManifest
		var err error
		go func() {
			defer close(done)
			manifest, err = svc.Start(ctx, model.BackupRequest{
				Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
				Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
			})
		}()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("copy never started")
		}
		// One day is queued behind the blocked copy; the third query must wait
		// for the queue to drain before it starts.
		time.Sleep(80 * time.Millisecond)
		if got := source.callCount(); got != 2 {
			t.Fatalf("queue-full backpressure expected exactly 2 queries, got %d", got)
		}
		close(release)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("backup did not finish")
		}
		if err != nil || manifest.Status != model.BackupCompleted || source.callCount() != 3 {
			t.Fatalf("queue backpressure run failed: %v calls=%d %+v", err, source.callCount(), manifest)
		}
	})
}

func TestStagedPipelineCopyFailureKeepsStagingAndResumeCopiesWithoutRequery(t *testing.T) {
	dest := t.TempDir()
	stagingDir := t.TempDir()
	var failures int32 = 1000
	source := &recordingSource{}
	svc := fastStagedService(source, stagingDir, nil)
	svc.ForceStaging = true
	svc.CopyWorkers = 1
	installDestFailures(svc, dest, &failures)
	manifest, err := svc.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
	})
	if err == nil || manifest.Status != model.BackupFailed || len(manifest.Gaps) == 0 {
		t.Fatalf("expected failed gap manifest when all copies fail: %v %+v", err, manifest)
	}
	if got := source.callCount(); got != 3 {
		t.Fatalf("copy retries must not re-query ClickHouse, got %d calls", got)
	}
	table := manifest.Tables[0]
	if table.Status == model.TableCompleted {
		t.Fatal("table must not be complete while NAS commits failed")
	}
	store, _ := storage.NewStore(dest)
	for _, slice := range table.Slices {
		if slice.Status == model.TableCompleted {
			t.Fatalf("slice %s must not be completed after copy failure", slice.Day)
		}
		if slice.Stage != model.StageStaged || slice.StagingPath == "" || slice.StagingBytes == 0 || slice.Digest == "" || slice.ConfirmedBytes != 0 {
			t.Fatalf("slice %s must retain complete staging metadata: %+v", slice.Day, slice)
		}
		abs := filepath.Join(stagingDir, filepath.FromSlash(slice.StagingPath))
		if info, statErr := os.Stat(abs); statErr != nil || info.Size() != slice.StagingBytes {
			t.Fatalf("slice %s staging file must survive failed copy: %v %+v", slice.Day, statErr, info)
		}
		if _, statErr := os.Stat(store.DayFilePath(manifest.ID, "events", slice.Day)); !os.IsNotExist(statErr) {
			t.Fatalf("slice %s final NAS file must not exist: %v", slice.Day, statErr)
		}
		if _, statErr := os.Stat(store.DayFilePartPath(manifest.ID, "events", slice.Day)); !os.IsNotExist(statErr) {
			t.Fatalf("slice %s NAS .part must be cleaned: %v", slice.Day, statErr)
		}
	}

	source2 := &recordingSource{}
	svc2 := fastStagedService(source2, stagingDir, nil)
	svc2.ForceStaging = true
	resumed, err := svc2.Resume(context.Background(), dest, manifest.ID)
	if err != nil || resumed.Status != model.BackupCompleted {
		t.Fatalf("resume from retained staging failed: %v %+v", err, resumed)
	}
	if got := source2.callCount(); got != 0 {
		t.Fatalf("resume must copy staged days without re-querying ClickHouse, got %d calls", got)
	}
	if len(resumed.Gaps) != 0 || resumed.Tables[0].Status != model.TableCompleted || len(resumed.Tables[0].DateFiles) != 3 {
		t.Fatalf("resumed manifest incomplete: %+v", resumed)
	}
	for _, df := range resumed.Tables[0].DateFiles {
		path := store.DayFilePath(resumed.ID, "events", df.Date)
		if got := fileDigest(t, path); got != df.Digest {
			t.Fatalf("day %s resumed digest mismatch: got %s want %s", df.Date, got, df.Digest)
		}
	}
	if got := walkFiles(t, stagingDir); len(got) != 0 {
		t.Fatalf("staging must be cleaned after resumed copy, got %v", got)
	}
}

type blockingPermissionCopyFile struct {
	*os.File
	once    *sync.Once
	started chan struct{}
	release <-chan struct{}
}

func (f *blockingPermissionCopyFile) Write(p []byte) (int, error) {
	f.once.Do(func() { close(f.started) })
	<-f.release
	return 0, fs.ErrPermission
}

// TestStagedPipelineInternalCancelUnblocksWaitingQueries reproduces the
// internal-cancellation deadlock where setErr cancels p.pipeCtx while sibling
// producers are blocked in waitAdmission (backpressure) and acquireQuery
// (semaphore), verifying prompt exit, preserved root error, and resumability.
func TestStagedPipelineInternalCancelUnblocksWaitingQueries(t *testing.T) {
	dest := t.TempDir()
	stagingDir := t.TempDir()
	source := &recordingSource{}
	svc := fastStagedService(source, stagingDir, nil)
	svc.ForceStaging = true
	svc.StagingMaxBytes = 1
	svc.CopyWorkers = 1

	var freeChecks atomic.Int32
	admissionWaiting := make(chan struct{})
	var admissionOnce sync.Once
	svc.FreeSpace = func(string) (uint64, error) {
		// Call 1 = preflight, Call 2 = day 1 admission, Call 3 = day 2 admission
		// after day 1 has staged (stagingBytes >= StagingMaxBytes=1).
		if freeChecks.Add(1) >= 3 {
			admissionOnce.Do(func() { close(admissionWaiting) })
		}
		return 1 << 30, nil
	}

	copyStarted := make(chan struct{})
	copyRelease := make(chan struct{})
	var once sync.Once
	root := filepath.Clean(dest)
	svc.OpenFile = func(path string, flag int, perm os.FileMode) (ExportFile, error) {
		f, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		clean := filepath.Clean(path)
		if strings.HasPrefix(clean, root) && strings.HasSuffix(clean, ".part") && strings.Contains(clean, string(os.PathSeparator)+"tables"+string(os.PathSeparator)) {
			return &blockingPermissionCopyFile{File: f, once: &once, started: copyStarted, release: copyRelease}, nil
		}
		return f, nil
	}

	done := make(chan struct{})
	var manifest model.BackupManifest
	var startErr error
	go func() {
		defer close(done)
		manifest, startErr = svc.Start(context.Background(), model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
			Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
		})
	}()

	select {
	case <-copyStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("day 1 destination copy never started")
	}
	select {
	case <-admissionWaiting:
	case <-time.After(3 * time.Second):
		t.Fatal("day 2 query never entered waitAdmission backpressure")
	}
	// Give day 3 a brief moment to block on querySem as well before triggering setErr.
	time.Sleep(20 * time.Millisecond)
	close(copyRelease)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("staged pipeline deadlocked after internal setErr cancellation")
	}
	if startErr == nil || !errors.Is(startErr, fs.ErrPermission) {
		t.Fatalf("expected root permission error preserved, got %v", startErr)
	}
	if errors.Is(startErr, context.Canceled) {
		t.Fatalf("internal cancellation must not mask root error with context.Canceled: %v", startErr)
	}
	if manifest.Status != model.BackupFailed {
		t.Fatalf("expected failed manifest, got %+v", manifest)
	}
	if got := source.callCount(); got != 1 {
		t.Fatalf("only day 1 should have queried before backpressure + internal cancel, got %d", got)
	}

	// Day 1's complete staging checkpoint survives for resume without re-querying.
	var stagedSlice model.SliceManifest
	for _, s := range manifest.Tables[0].Slices {
		if s.Stage == model.StageStaged {
			stagedSlice = s
			break
		}
	}
	if stagedSlice.Day == "" || stagedSlice.StagingPath == "" || stagedSlice.StagingBytes == 0 || stagedSlice.Digest == "" {
		t.Fatalf("expected at least one complete staged slice retained for resume: %+v", manifest.Tables[0].Slices)
	}
	abs := filepath.Join(stagingDir, filepath.FromSlash(stagedSlice.StagingPath))
	if info, err := os.Stat(abs); err != nil || info.Size() != stagedSlice.StagingBytes {
		t.Fatalf("retained staging file missing/corrupt: %v %+v", err, info)
	}

	source2 := &recordingSource{}
	svc2 := fastStagedService(source2, stagingDir, nil)
	svc2.ForceStaging = true
	resumed, err := svc2.Resume(context.Background(), dest, manifest.ID)
	if err != nil || resumed.Status != model.BackupCompleted {
		t.Fatalf("resume after internal cancel failed: %v %+v", err, resumed)
	}
	if got := source2.callCount(); got != 2 {
		t.Fatalf("resume must re-use staged day 1 and only query remaining 2 days, got %d", got)
	}
}

type destShortWriteFile struct {
	*os.File
}

func (f *destShortWriteFile) Write(p []byte) (int, error) {
	if len(p) <= 1 {
		return 0, nil
	}
	return len(p) / 2, nil
}

func installDestShortWrites(svc *Service, dest string, failures *int32) {
	root := filepath.Clean(dest)
	svc.OpenFile = func(path string, flag int, perm os.FileMode) (ExportFile, error) {
		f, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		clean := filepath.Clean(path)
		if strings.HasPrefix(clean, root) && strings.HasSuffix(clean, ".part") && strings.Contains(clean, string(os.PathSeparator)+"tables"+string(os.PathSeparator)) {
			if atomic.AddInt32(failures, -1) >= 0 {
				return &destShortWriteFile{File: f}, nil
			}
			atomic.AddInt32(failures, 1)
		}
		return f, nil
	}
}

func TestStagedDestinationShortWriteRetriesCopyOnly(t *testing.T) {
	if !retryable(&copyFailure{err: io.ErrShortWrite}) {
		t.Fatal("destination copyFailure wrapping io.ErrShortWrite must be retryable")
	}
	if retryable(io.ErrShortWrite) {
		t.Fatal("bare local io.ErrShortWrite must remain non-retryable")
	}

	dest := t.TempDir()
	stagingDir := t.TempDir()
	var failures int32 = 1
	source := &recordingSource{}
	svc := fastStagedService(source, stagingDir, nil)
	svc.ForceStaging = true
	installDestShortWrites(svc, dest, &failures)

	manifest, err := svc.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
	})
	if err != nil || manifest.Status != model.BackupCompleted {
		t.Fatalf("destination short-write should recover via copy-only retry: %v %+v", err, manifest)
	}
	if got := source.callCount(); got != 3 {
		t.Fatalf("destination short-write retry must not re-query ClickHouse, got %d calls", got)
	}
	retries := 0
	for _, slice := range manifest.Tables[0].Slices {
		if slice.Metrics != nil {
			retries += slice.Metrics.Retries
		}
	}
	if retries < 1 {
		t.Fatalf("expected at least 1 copy retry recorded in slice metrics: %+v", manifest.Tables[0].Slices)
	}
	if got := walkFiles(t, stagingDir); len(got) != 0 {
		t.Fatalf("staging must be cleaned after recovered copy, got %v", got)
	}
}

func TestStagedDestinationShortWriteExhaustedKeepsStaging(t *testing.T) {
	dest := t.TempDir()
	stagingDir := t.TempDir()
	var failures int32 = 100
	source := &recordingSource{}
	svc := fastStagedService(source, stagingDir, nil)
	svc.ForceStaging = true
	svc.CopyWorkers = 1
	installDestShortWrites(svc, dest, &failures)

	manifest, err := svc.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
	})
	if err == nil || manifest.Status != model.BackupFailed || len(manifest.Gaps) != 3 {
		t.Fatalf("expected failed gap manifest after short-write retry exhaustion: %v %+v", err, manifest)
	}
	if got := source.callCount(); got != 3 {
		t.Fatalf("exhausted destination short-write retries must not re-query ClickHouse, got %d calls", got)
	}
	store, _ := storage.NewStore(dest)
	for _, gap := range manifest.Gaps {
		if gap.Attempts != 4 {
			t.Fatalf("expected 4 attempts (1 + 3 copy retries), got %+v", gap)
		}
	}
	for _, slice := range manifest.Tables[0].Slices {
		if slice.Status == model.TableCompleted || slice.Stage != model.StageStaged || slice.StagingBytes == 0 || slice.Digest == "" {
			t.Fatalf("slice %s must preserve complete staged metadata: %+v", slice.Day, slice)
		}
		if slice.Metrics == nil || slice.Metrics.Retries != 3 {
			t.Fatalf("slice %s expected 3 copy retries in metrics: %+v", slice.Day, slice.Metrics)
		}
		abs := filepath.Join(stagingDir, filepath.FromSlash(slice.StagingPath))
		if info, statErr := os.Stat(abs); statErr != nil || info.Size() != slice.StagingBytes {
			t.Fatalf("slice %s complete staging file must be retained: %v %+v", slice.Day, statErr, info)
		}
		if _, statErr := os.Stat(store.DayFilePath(manifest.ID, "events", slice.Day)); !os.IsNotExist(statErr) {
			t.Fatalf("slice %s final destination file must not exist: %v", slice.Day, statErr)
		}
		if _, statErr := os.Stat(store.DayFilePartPath(manifest.ID, "events", slice.Day)); !os.IsNotExist(statErr) {
			t.Fatalf("slice %s destination .part file must be removed: %v", slice.Day, statErr)
		}
	}
}

type faultExportFile struct {
	*os.File
	failWriteOnFlush bool
	failShortFlush   bool
	failSync         bool
}

func (f *faultExportFile) Write(p []byte) (int, error) {
	if f.failShortFlush {
		if len(p) <= 1 {
			return 0, nil
		}
		return len(p) / 2, nil
	}
	if f.failWriteOnFlush {
		return 0, errors.New("simulated flush write error")
	}
	return f.File.Write(p)
}

func (f *faultExportFile) Sync() error {
	if f.failSync {
		return errors.New("simulated sync error")
	}
	return f.File.Sync()
}

func TestWriteUnitFileFlushAndSyncFailuresLeaveNoDestinationOrCompletedManifest(t *testing.T) {
	cases := []struct {
		name           string
		failWriteFlush bool
		failShortFlush bool
		failSync       bool
	}{
		{name: "flush-write-error", failWriteFlush: true},
		{name: "flush-short-write", failShortFlush: true},
		{name: "sync-error", failSync: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := t.TempDir()
			source := &recordingSource{}
			svc := NewService(nil, source, "test-origin", nil)
			svc.RetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
			svc.BufferSize = MinBufferBytes // larger than a single test row so stream succeeds and sink.Flush triggers the fault
			svc.OpenFile = func(path string, flag int, perm os.FileMode) (ExportFile, error) {
				f, err := os.OpenFile(path, flag, perm)
				if err != nil {
					return nil, err
				}
				return &faultExportFile{
					File:             f,
					failWriteOnFlush: tc.failWriteFlush,
					failShortFlush:   tc.failShortFlush,
					failSync:         tc.failSync,
				}, nil
			}
			manifest, err := svc.Start(context.Background(), model.BackupRequest{
				Database: "default", Tables: []string{"events"}, Destination: dest,
			})
			if err == nil || manifest.Status != model.BackupFailed {
				t.Fatalf("expected backup failure on %s, got manifest=%+v err=%v", tc.name, manifest, err)
			}
			if got := source.callCount(); got != 1 {
				t.Fatalf("local flush/sync failure must not arm retry loop, got %d calls", got)
			}
			store, _ := storage.NewStore(dest)
			finalPath := store.TablePath(manifest.ID, "events")
			if _, statErr := os.Stat(finalPath); !os.IsNotExist(statErr) {
				t.Fatalf("destination file must not exist after %s: %v", tc.name, statErr)
			}
			if _, statErr := os.Stat(finalPath + ".part"); !os.IsNotExist(statErr) {
				t.Fatalf("partial file must be cleaned after %s: %v", tc.name, statErr)
			}
			loaded, loadErr := store.LoadManifest(manifest.ID)
			if loadErr != nil {
				t.Fatal(loadErr)
			}
			if loaded.Restorable() || loaded.Status == model.BackupCompleted || loaded.Tables[0].Status == model.TableCompleted {
				t.Fatalf("persisted manifest must not record completion after %s: %+v", tc.name, loaded)
			}
		})
	}
}

type timedStreamSource struct {
	recordingSource
}

func (*timedStreamSource) ExportTable(_ context.Context, _, _ string, _ *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	time.Sleep(25 * time.Millisecond)
	p1 := []byte("{\"id\":1}\n")
	if _, err := dst.Write(p1); err != nil {
		return 0, 0, err
	}
	time.Sleep(25 * time.Millisecond)
	p2 := []byte("{\"id\":2}\n")
	if _, err := dst.Write(p2); err != nil {
		return 0, 0, err
	}
	return 2, int64(len(p1) + len(p2)), nil
}

func TestWriteUnitFileSplitsQueryReadLocalWriteMsAndLogsSafeReason(t *testing.T) {
	logger, err := logging.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	prev := logging.Default()
	logging.SetDefault(logger)
	defer logging.SetDefault(prev)

	svc := NewService(nil, &timedStreamSource{}, "test-origin", nil)
	svc.TaskID = "task-metrics-readms"
	partPath := filepath.Join(t.TempDir(), "events.jsonl.part")
	metrics := newUnitMetrics("events", "2026-01-01", "", "")
	res, err := svc.writeUnitFile(context.Background(), partPath, metrics, func(dst io.Writer) (int64, int64, error) {
		return (&timedStreamSource{}).ExportTable(context.Background(), "default", "events", nil, dst)
	})
	if err != nil || res.rows != 2 || res.bytes == 0 {
		t.Fatalf("writeUnitFile failed: res=%+v err=%v", res, err)
	}
	if metrics.QueryMs < 15 || metrics.ReadMs < 15 {
		t.Fatalf("expected non-trivial QueryMs and ReadMs split, got %+v", metrics)
	}
	finalizeUnitMetrics(metrics, "failed", errors.New("connect https://user:topsecret@ch.internal:8443 failed"))
	if strings.Contains(metrics.Error, "topsecret") || !strings.Contains(metrics.Error, "[已隐藏]") {
		t.Fatalf("unit metrics error must be sanitized: %q", metrics.Error)
	}
	wantSum := metrics.QueueWaitMs + metrics.RetryWaitMs + metrics.QueryMs + metrics.ReadMs + metrics.LocalWriteMs + metrics.FlushSyncMs + metrics.CopyMs + metrics.CommitMs + metrics.ManifestMs
	if metrics.StageSumMs != wantSum {
		t.Fatalf("StageSumMs must include ReadMs: got %d want %d", metrics.StageSumMs, wantSum)
	}
	svc.logUnitMetrics("bk-1", "events", "2026-01-01", metrics)
	page := logger.TailFiltered(20, logging.Info, 0, "task-metrics-readms")
	if len(page.Events) == 0 {
		t.Fatal("expected unit metrics log line")
	}
	msg := page.Events[0].Message
	if !strings.Contains(msg, "读取传输 ") || !strings.Contains(msg, "失败原因 ") || strings.Contains(msg, "topsecret") {
		t.Fatalf("unit log line missing ReadMs or sanitized reason: %q", msg)
	}
}

func TestStagedPipelineWaitForDoneRace(t *testing.T) {
	for iter := 0; iter < 200; iter++ {
		p := &stagedPipeline{
			doneCh: make(chan struct{}),
			notify: make(chan struct{}),
		}
		p.pipeCtx, p.cancel = context.WithCancel(context.Background())
		p.setInitialState(0, 1, 1)

		unit := &stagedUnit{outstanding: true}
		done := make(chan struct{})
		if iter%2 == 0 {
			// Finish before waitForDone enters: doneCh latch must wake immediately.
			p.finishUnit(unit)
			go func() {
				defer close(done)
				p.waitForDone(context.Background())
			}()
		} else {
			// Race finishUnit against waitForDone entering.
			go func() {
				p.finishUnit(unit)
			}()
			go func() {
				defer close(done)
				p.waitForDone(context.Background())
			}()
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			p.cancel()
			t.Fatalf("waitForDone hung at iteration %d (pending=%d)", iter, p.pendingCount())
		}
		p.cancel()
	}
}

func TestStagedPipelineZeroPendingUnits(t *testing.T) {
	dest := t.TempDir()
	stagingDir := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	source := &recordingSource{}
	svc := fastStagedService(source, stagingDir, nil)
	svc.ForceStaging = true
	manifest := &model.BackupManifest{
		ID:        "bk-zero-pending",
		Database:  "default",
		Split:     &model.SplitConfig{Enabled: true, Concurrency: 2},
		CreatedAt: time.Now().UTC(),
	}
	table := model.TableManifest{
		Name:      "events",
		StartedAt: time.Now().UTC(),
		Slices: []model.SliceManifest{{
			Day:    "2026-01-01",
			Status: model.TableCompleted,
			Rows:   10,
			Bytes:  100,
			Days:   []model.DateFile{{Date: "2026-01-01", File: "2026-01-01.jsonl", Rows: 10, Bytes: 100}},
		}},
	}
	manifest.Tables = []model.TableManifest{table}
	if err := store.SaveManifest(*manifest); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	completedCount := 1
	go func() {
		done <- svc.exportStagedSliced(context.Background(), store, manifest, &manifest.Tables[0], nil, &completedCount, 1)
	}()
	select {
	case exportErr := <-done:
		if exportErr != nil {
			t.Fatalf("exportStagedSliced with zero pending units failed: %v", exportErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("exportStagedSliced hung with zero pending units")
	}
	if manifest.Tables[0].Status != model.TableCompleted || source.callCount() != 0 {
		t.Fatalf("unexpected zero-pending result: status=%s calls=%d", manifest.Tables[0].Status, source.callCount())
	}
}

func TestStagedPipelineWaitForDoneInternalCancel(t *testing.T) {
	p := &stagedPipeline{
		doneCh: make(chan struct{}),
		notify: make(chan struct{}),
	}
	p.pipeCtx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()
	p.setInitialState(0, 1, 1)

	done := make(chan struct{})
	go func() {
		defer close(done)
		p.waitForDone(context.Background())
	}()
	p.setErr(fs.ErrPermission)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("waitForDone hung after internal cancellation")
	}
	if !errors.Is(p.stopped(), fs.ErrPermission) {
		t.Fatalf("expected preserved root error, got %v", p.stopped())
	}
}

func assertCompletedDayProgress(t *testing.T, recorder *progressRecorder, preDone, total int) {
	t.Helper()
	recorder.mu.Lock()
	var gotDone []int
	for _, ev := range recorder.events {
		if ev.Unit != nil && ev.Unit.Result == "completed" {
			if ev.Total != total {
				recorder.mu.Unlock()
				t.Fatalf("expected Total=%d, got %d (event=%+v)", total, ev.Total, ev)
			}
			gotDone = append(gotDone, ev.Done)
		}
	}
	recorder.mu.Unlock()

	wantCount := total - preDone
	if len(gotDone) != wantCount {
		t.Fatalf("expected %d completed day events, got %d (%v)", wantCount, len(gotDone), gotDone)
	}
	seen := make(map[int]bool, wantCount)
	for _, d := range gotDone {
		if d <= preDone || d > total {
			t.Fatalf("completed day Done=%d out of expected (%d..%d] (all=%v)", d, preDone, total, gotDone)
		}
		seen[d] = true
	}
	for want := preDone + 1; want <= total; want++ {
		if !seen[want] {
			t.Fatalf("missing completed Done=%d in per-day events %v", want, gotDone)
		}
	}
}

func TestSlicedDayProgressCountsCompletedUnits(t *testing.T) {
	runCase := func(t *testing.T, staged bool, preDone int, concurrency int) {
		t.Helper()
		svc, store, manifest, recorder, total := setupSlicedProgressFixture(t, &recordingSource{}, staged, preDone, concurrency)

		done := preDone
		if err := svc.exportSliced(context.Background(), store, manifest, &manifest.Tables[0], &done, total); err != nil {
			t.Fatalf("exportSliced failed: %v", err)
		}
		if done != total {
			t.Fatalf("expected final done=%d, got %d", total, done)
		}
		assertCompletedDayProgress(t, recorder, preDone, total)
	}

	t.Run("direct_fresh", func(t *testing.T) { runCase(t, false, 0, 1) })
	t.Run("direct_resume", func(t *testing.T) { runCase(t, false, 1, 2) })
	t.Run("staged_fresh", func(t *testing.T) { runCase(t, true, 0, 2) })
	t.Run("staged_resume", func(t *testing.T) { runCase(t, true, 1, 2) })
}

func TestWriteLiveStateConcurrentSafe(t *testing.T) {
	stateDir := t.TempDir()
	svc := fastStagedService(&recordingSource{}, t.TempDir(), nil)
	svc.LocalStateDir = stateDir
	svc.TaskID = "task-live-concurrent"

	const workers = 16
	const iters = 25
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				svc.writeLiveState(liveState{
					BackupID: "bk-concurrent",
					Stage:    StageCopyToNAS,
					Table:    "events",
					Day:      "2026-01-01",
					Message:  "concurrent update",
					Unit: &model.UnitMetrics{
						Table: "events",
						Day:   "2026-01-01",
						Rows:  int64(w*iters + i),
					},
				})
			}
		}(w)
	}
	wg.Wait()

	assertValidLiveStateFile(t, stateDir, "bk-concurrent", "task-live-concurrent", StageCopyToNAS)
}

func assertValidLiveStateFile(t *testing.T, stateDir, backupID, taskID, wantStage string) {
	t.Helper()
	entries, err := os.ReadDir(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".tmp") {
			t.Fatalf("unexpected leftover temp file: %s", entry.Name())
		}
	}
	data, err := os.ReadFile(filepath.Join(stateDir, storage.SafePart(backupID)+".json"))
	if err != nil {
		t.Fatalf("read final live state: %v", err)
	}
	var got liveState
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal final live state: %v\n%s", err, string(data))
	}
	if got.BackupID != backupID || got.TaskID != taskID || got.Stage != wantStage {
		t.Fatalf("unexpected final live state: %+v", got)
	}
}

func assertNonCompletedEventsKeepDone(t *testing.T, recorder *progressRecorder, wantResult string, wantDone, total int) {
	t.Helper()
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	matched := 0
	for _, ev := range recorder.events {
		if ev.Unit == nil {
			continue
		}
		if ev.Unit.Result == "completed" {
			t.Fatalf("unexpected completed unit event in %s run: %+v", wantResult, ev)
		}
		if ev.Unit.Result == wantResult {
			matched++
			if ev.Done != wantDone || ev.Total != total {
				t.Fatalf("%s event changed Done/Total: got %d/%d want %d/%d (event=%+v)", wantResult, ev.Done, ev.Total, wantDone, total, ev)
			}
		}
	}
	if matched == 0 {
		t.Fatalf("expected at least one %q unit event, got none (events=%+v)", wantResult, recorder.events)
	}
}

func setupSlicedProgressFixture(t *testing.T, source clickhouse.Source, staged bool, preDone, concurrency int) (*Service, *storage.Store, *model.BackupManifest, *progressRecorder, int) {
	t.Helper()
	dest := t.TempDir()
	stagingDir := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	recorder := &progressRecorder{}
	svc := fastStagedService(source, stagingDir, recorder)
	svc.ForceStaging = staged
	svc.staged = staged
	svc.CopyWorkers = 1

	manifest := &model.BackupManifest{
		ID:        "bk-progress-count",
		Database:  "default",
		DateRange: dayRange(),
		Split:     &model.SplitConfig{Enabled: true, Concurrency: concurrency},
		CreatedAt: time.Now().UTC(),
		Tables: []model.TableManifest{{
			Name:      "events",
			StartedAt: time.Now().UTC(),
		}},
	}
	if err := svc.planDaySlices(context.Background(), *manifest, &manifest.Tables[0]); err != nil {
		t.Fatalf("planDaySlices failed: %v", err)
	}
	for i := range manifest.Tables[0].Slices {
		if i < preDone {
			sl := &manifest.Tables[0].Slices[i]
			sl.Status = model.TableCompleted
			sl.Rows = 1
			sl.Bytes = 10
			sl.Days = []model.DateFile{{Date: sl.Day, File: storage.DayFileRel("events", sl.Day), Rows: 1, Bytes: 10}}
		}
	}
	total := len(manifest.Tables[0].Slices)
	if err := store.SaveManifest(*manifest); err != nil {
		t.Fatal(err)
	}
	return svc, store, manifest, recorder, total
}

func TestSlicedDayProgressNonCompletedEventsDoNotIncrementDone(t *testing.T) {
	t.Run("staged_gap", func(t *testing.T) {
		const preDone = 1
		svc, store, manifest, recorder, total := setupSlicedProgressFixture(t, &recordingSource{}, true, preDone, 1)
		var failures int32 = 1000
		installDestFailures(svc, store.Root, &failures)

		done := preDone
		if err := svc.exportSliced(context.Background(), store, manifest, &manifest.Tables[0], &done, total); err != nil {
			t.Fatalf("expected gap-recorded return without fatal error, got: %v", err)
		}
		if done != preDone {
			t.Fatalf("gap must not increment done: got %d want %d", done, preDone)
		}
		if len(manifest.Gaps) != total-preDone {
			t.Fatalf("expected %d gaps, got %+v", total-preDone, manifest.Gaps)
		}
		assertNonCompletedEventsKeepDone(t, recorder, "gap", preDone, total)
	})

	t.Run("direct_failed", func(t *testing.T) {
		const preDone = 1
		svc, store, manifest, recorder, total := setupSlicedProgressFixture(t, &recordingSource{failNext: fs.ErrPermission}, false, preDone, 1)

		done := preDone
		err := svc.exportSliced(context.Background(), store, manifest, &manifest.Tables[0], &done, total)
		if !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("expected fs.ErrPermission, got %v", err)
		}
		if done != preDone {
			t.Fatalf("direct failure must not increment done: got %d want %d", done, preDone)
		}
		assertNonCompletedEventsKeepDone(t, recorder, "failed", preDone, total)
	})

	t.Run("staged_failed", func(t *testing.T) {
		const preDone = 1
		svc, store, manifest, recorder, total := setupSlicedProgressFixture(t, &recordingSource{failNext: fs.ErrPermission}, true, preDone, 1)

		done := preDone
		err := svc.exportSliced(context.Background(), store, manifest, &manifest.Tables[0], &done, total)
		if !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("expected fs.ErrPermission, got %v", err)
		}
		if done != preDone {
			t.Fatalf("staged failure must not increment done: got %d want %d", done, preDone)
		}
		assertNonCompletedEventsKeepDone(t, recorder, "failed", preDone, total)
	})
}

func TestEmitStageAndUnitMetricsConcurrentSafe(t *testing.T) {
	stateDir := t.TempDir()
	recorder := &progressRecorder{}
	svc := fastStagedService(&recordingSource{}, t.TempDir(), recorder)
	svc.LocalStateDir = stateDir
	svc.TaskID = "task-emit-concurrent"

	const workers = 16
	const iters = 25
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				metrics := &model.UnitMetrics{
					Table:  "events",
					Day:    "2026-01-01",
					Stage:  StageCopyToNAS,
					Rows:   int64(w*iters + i),
					Result: "completed",
				}
				if (w+i)%2 == 0 {
					svc.emitStage("bk-emit-concurrent", "events", "2026-01-01", StageCopyToNAS, metrics, "并发阶段上报")
				} else {
					svc.emitUnitMetrics("bk-emit-concurrent", "events", metrics, i+1, iters, "并发单元上报")
				}
			}
		}(w)
	}
	wg.Wait()

	recorder.mu.Lock()
	eventCount := len(recorder.events)
	recorder.mu.Unlock()
	if eventCount != workers*iters {
		t.Fatalf("expected %d progress events, got %d", workers*iters, eventCount)
	}
	assertValidLiveStateFile(t, stateDir, "bk-emit-concurrent", "task-emit-concurrent", StageCopyToNAS)
}
