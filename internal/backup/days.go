package backup

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

// This file holds the days-layout filesystem/digest helpers. The export is
// one query per calendar day writing one file per day, so there is no row
// demultiplexing anymore — only cleanup (a re-exported day removes its
// committed file and any stale .part) and verification (sha256 of every
// committed day file against the manifest).

// removeDayFile deletes one day's committed file and its leftover .part
// inside a table's day directory. A resume calls it for every day window it
// is about to re-export: the resumption unit is the whole day, so a stale
// committed file from a crashed attempt is garbage, never data.
func removeDayFile(store *storage.Store, id, table, day string, export model.ExportConfig) error {
	path := store.DataFilePath(id, table, day, export)
	for _, p := range []string{path, path + ".part"} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// removeDayPartFiles deletes every leftover .part file in a table's day
// directory (left by a crash mid-export) without touching committed files.
func removeDayPartFiles(store *storage.Store, id, table string, export model.ExportConfig) error {
	dir := store.TableDayDir(id, table)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), export.Extension()+".part") {
			if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// dayDigestOK hashes one committed day file and compares it with the digest
// the manifest recorded when the day committed.
func dayDigestOK(store *storage.Store, id string, df model.DateFile) bool {
	f, err := store.OpenDataFile(id, df.File)
	if err != nil {
		return false
	}
	h := sha256.New()
	_, err = io.Copy(h, f)
	f.Close()
	return err == nil && hex.EncodeToString(h.Sum(nil)) == df.Digest
}

// sliceDayDigestsOK re-verifies the day file of a completed days-layout
// slice; a missing file or checksum mismatch re-exports the whole day
// window (its stale file is removed by removeDayFile).
func sliceDayDigestsOK(store *storage.Store, id string, slice *model.SliceManifest) bool {
	for _, df := range slice.Days {
		if !dayDigestOK(store, id, df) {
			return false
		}
	}
	return true
}

// tableDayDigestsOK re-verifies every per-day file of a completed
// days-layout table. A table is only completed after all its day windows
// are, so DateFiles is the authoritative list of what restore will read.
func tableDayDigestsOK(log *logging.TaskLogger, store *storage.Store, id string, table *model.TableManifest) bool {
	for _, df := range table.DateFiles {
		if !dayDigestOK(store, id, df) {
			log.Warnf(module, "按天文件校验失败 %s：%s", table.Name, df.File)
			return false
		}
	}
	return true
}
