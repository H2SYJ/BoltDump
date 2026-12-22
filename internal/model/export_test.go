package model

import (
	"encoding/json"
	"testing"
)

func TestManifestEncodingCompatibility(t *testing.T) {
	var m BackupManifest
	if err := json.Unmarshal([]byte(`{"id":"legacy","tables":[{"dataFile":"tables/t.jsonl"}]}`), &m); err != nil || m.ExportFormat != FormatJSONL || m.Compression != CompressionNone || m.FileExtension != ".jsonl" {
		t.Fatalf("legacy: %+v %v", m, err)
	}
	for _, bad := range []string{
		`{"exportFormat":"native","compression":"gzip"}`,
		`{"exportFormat":"native","compression":"none","fileExtension":".jsonl"}`,
		`{"tables":[{"dataFile":"tables/t.native"}]}`,
		`{"exportFormat":"native","compression":"zstd","tables":[{"stagingPath":"id/t.native.part"}]}`,
		`{"exportFormat":"native","compression":"zstd","tables":[{"layout":"days","dateFiles":[{"file":"tables/t/day.jsonl"}]}]}`,
	} {
		if err := json.Unmarshal([]byte(bad), &m); err == nil {
			t.Fatalf("accepted inconsistent manifest %s", bad)
		}
	}
}
