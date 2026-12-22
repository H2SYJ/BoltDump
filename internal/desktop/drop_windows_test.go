//go:build windows

package desktop

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"unsafe"
)

// Build a Unicode DROPFILES block for the real Shell32 APIs. Ownership passes
// to dropScript, which calls DragFinish even for ignored drops.
func testDrop(t *testing.T, path string, x, y uint32, nonClient bool) uintptr {
	t.Helper()
	name, err := syscall.UTF16FromString(path)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 20+2*(len(name)+1))
	binary.LittleEndian.PutUint32(data, 20)
	binary.LittleEndian.PutUint32(data[4:], x)
	binary.LittleEndian.PutUint32(data[8:], y)
	if nonClient {
		data[12] = 1
	}
	data[16] = 1
	for i, c := range name {
		binary.LittleEndian.PutUint16(data[20+2*i:], c)
	}
	kernel := syscall.NewLazyDLL("kernel32.dll")
	h, _, allocErr := kernel.NewProc("GlobalAlloc").Call(0, uintptr(len(data)))
	if h == 0 {
		t.Fatal(allocErr)
	}
	kernel.NewProc("RtlMoveMemory").Call(h, uintptr(unsafe.Pointer(&data[0])), uintptr(len(data)))
	return h
}

func TestManifestDropWindows(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	hwnd, _, err := user.NewProc("CreateWindowExW").Call(0, uintptr(unsafe.Pointer(wide("STATIC"))), 0, 0x80000000, 0, 0, 1000, 500, 0, 0, 0, 0)
	if hwnd == 0 {
		t.Fatal(err)
	}
	defer user.NewProc("DestroyWindow").Call(hwnd)
	path := filepath.Join(t.TempDir(), "备份 数据", "backups", "backup-test", "manifest.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	zone := manifestDropZone{Left: 0.2, Top: 0.2, Right: 0.8, Bottom: 0.4}
	for _, tc := range []struct {
		zone      manifestDropZone
		x, y      uint32
		nonClient bool
	}{
		{manifestDropZone{}, 500, 150, false}, // another page
		{zone, 199, 150, false}, {zone, 800, 150, false},
		{zone, 500, 99, false}, {zone, 500, 200, false},
		{zone, 500, 150, true},
	} {
		if js := tc.zone.dropScript(hwnd, testDrop(t, path, tc.x, tc.y, tc.nonClient)); js != "" {
			t.Fatalf("unexpected callback for %+v: %s", tc, js)
		}
	}
	quoted, _ := json.Marshal(path)
	want := "window.__boltdumpManifestDrop?.(" + string(quoted) + ",0.5,0.3);"
	if js := zone.dropScript(hwnd, testDrop(t, path, 500, 150, false)); js != want {
		t.Fatalf("callback=%q, want %q", js, want)
	}
}
