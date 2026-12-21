//go:build windows

package desktop

import (
	"encoding/json"
	"fmt"
	"syscall"
	"unsafe"
)

// The WebView fills the client area. Fractions of the viewport stay valid
// across CSS zoom and the host's Windows DPI coordinate system.
type manifestDropZone struct {
	Left, Top, Right, Bottom float64
}

func (zone manifestDropZone) dropScript(hwnd, drop uintptr) string {
	defer shell.NewProc("DragFinish").Call(drop)
	var point struct{ x, y int32 }
	var rect struct{ left, top, right, bottom int32 }
	if client, _, _ := shell.NewProc("DragQueryPoint").Call(drop, uintptr(unsafe.Pointer(&point))); client == 0 {
		return ""
	}
	if ok, _, _ := user.NewProc("GetClientRect").Call(hwnd, uintptr(unsafe.Pointer(&rect))); ok == 0 || rect.right <= 0 || rect.bottom <= 0 {
		return ""
	}
	x, y := float64(point.x)/float64(rect.right), float64(point.y)/float64(rect.bottom)
	if x < zone.Left || x >= zone.Right || y < zone.Top || y >= zone.Bottom {
		return ""
	}
	query := shell.NewProc("DragQueryFileW")
	if count, _, _ := query.Call(drop, 0xffffffff, 0, 0); count != 1 {
		return ""
	}
	buf := make([]uint16, 32768)
	n, _, _ := query.Call(drop, 0, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
	if n == 0 || n >= uintptr(len(buf)) {
		return ""
	}
	path, _ := json.Marshal(syscall.UTF16ToString(buf[:n]))
	return fmt.Sprintf("window.__boltdumpManifestDrop?.(%s,%g,%g);", path, x, y)
}
