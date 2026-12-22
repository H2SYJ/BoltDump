package model

import (
	"encoding/json"
	"fmt"
	"strings"
)

const (
	FormatJSONL     = "jsonl"
	FormatNative    = "native"
	CompressionNone = "none"
	CompressionZstd = "zstd"
)

// ExportConfig is global for new backups. A manifest owns a snapshot of both
// fields, independent of later setting changes, including for staged retries.
type ExportConfig struct {
	ExportFormat string `json:"exportFormat"`
	Compression  string `json:"compression"`
}

func (c ExportConfig) Valid() error {
	if c.ExportFormat != FormatJSONL && c.ExportFormat != FormatNative {
		return fmt.Errorf("不支持的导出格式 %q", c.ExportFormat)
	}
	if c.Compression != CompressionNone && c.Compression != CompressionZstd {
		return fmt.Errorf("不支持的压缩方式 %q", c.Compression)
	}
	return nil
}

// Legacy configurations missing either option always retain the original pair.
func (c ExportConfig) Resolve() ExportConfig {
	if c.ExportFormat == "" || c.Compression == "" {
		return ExportConfig{ExportFormat: FormatJSONL, Compression: CompressionNone}
	}
	return c
}

func (c ExportConfig) UncompressedNative() bool {
	return c.ExportFormat == FormatNative && c.Compression == CompressionNone
}

func (c ExportConfig) Extension() string {
	c = c.Resolve()
	ext := "." + c.ExportFormat
	if c.Compression == CompressionZstd {
		ext += ".zst"
	}
	return ext
}

func (c ExportConfig) NeedsStreamCheck() bool {
	return c.Compression == CompressionZstd || c.ExportFormat == FormatNative
}

// All readers (including path-based previews) use the same compatibility
// boundary. Never infer a codec from the current settings or a filename.
func (m *BackupManifest) UnmarshalJSON(data []byte) error {
	type raw BackupManifest
	var v raw
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	v.ExportConfig = v.ExportConfig.Resolve()
	if err := v.ExportConfig.Valid(); err != nil {
		return err
	}
	ext := v.Extension()
	if v.FileExtension != "" && v.FileExtension != ext {
		return fmt.Errorf("清单扩展名 %q 与导出配置 %s 不一致", v.FileExtension, ext)
	}
	v.FileExtension = ext
	check := func(path, suffix string) error {
		if path != "" && !strings.HasSuffix(path, suffix) {
			return fmt.Errorf("清单文件 %q 与导出配置 %s 不一致", path, ext)
		}
		return nil
	}
	for _, t := range v.Tables {
		if t.Layout != DayLayout {
			if err := check(t.DataFile, ext); err != nil {
				return err
			}
		}
		if err := check(t.StagingPath, ext+".part"); err != nil {
			return err
		}
		for _, d := range t.DateFiles {
			if err := check(d.File, ext); err != nil {
				return err
			}
		}
		for _, s := range t.Slices {
			if err := check(s.StagingPath, ext+".part"); err != nil {
				return err
			}
			for _, d := range s.Days {
				if err := check(d.File, ext); err != nil {
					return err
				}
			}
		}
	}
	*m = BackupManifest(v)
	return nil
}
