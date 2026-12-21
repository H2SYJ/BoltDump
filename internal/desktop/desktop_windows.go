//go:build windows

package desktop

import (
	"context"
	"errors"
	"github.com/H2SYJ/BoltDump/internal/tray"
	webview "github.com/jchv/go-webview2"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"time"
	"unsafe"
)

const title = "BoltDump · ClickHouse 单机版"
const activate = 0x8000 + 83

var user = syscall.NewLazyDLL("user32.dll")
var shell = syscall.NewLazyDLL("shell32.dll")

func wide(s string) *uint16 { p, _ := syscall.UTF16PtrFromString(s); return p }

// Acquire precedes scheduler startup: a second launch cannot run duplicate jobs.
func Acquire() (func(), bool, error) {
	h, _, e := syscall.NewLazyDLL("kernel32.dll").NewProc("CreateMutexW").Call(0, 0, uintptr(unsafe.Pointer(wide(`Local\BoltDump.Desktop.v1`))))
	if h == 0 {
		return nil, false, e
	}
	release := func() { syscall.CloseHandle(syscall.Handle(h)) }
	if e == syscall.ERROR_ALREADY_EXISTS {
		hwnd, _, _ := user.NewProc("FindWindowW").Call(uintptr(unsafe.Pointer(wide("webview"))), uintptr(unsafe.Pointer(wide(title))))
		if hwnd != 0 {
			user.NewProc("PostMessageW").Call(hwnd, activate, 0, 0)
		}
		return release, false, nil
	}
	return release, true, nil
}

// CleanupOld removes the previous executable left by a successful self-update
// once the new primary instance is running. Any failure leaves the backup in
// place; it is never needed for the current process to start.
func CleanupOld() {
	exe, err := os.Executable()
	if err != nil {
		return
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	_ = os.Remove(exe + ".old")
	_ = os.Remove(exe + ".new")
}

// WaitProcessExit blocks the freshly spawned executable until the old process
// has released the single-instance mutex, bounded by timeout so a stale PID
// can never hang startup forever.
func WaitProcessExit(pid int, timeout time.Duration) {
	if pid <= 0 || pid == os.Getpid() {
		return
	}
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	openProcess := kernel32.NewProc("OpenProcess")
	wait := kernel32.NewProc("WaitForSingleObject")
	closeHandle := kernel32.NewProc("CloseHandle")
	h, _, _ := openProcess.Call(0x00100000, 0, uintptr(pid))
	if h == 0 {
		return
	}
	defer closeHandle.Call(h)
	waitMs := uintptr(200)
	if timeout > 0 && timeout < 200*time.Millisecond {
		waitMs = uintptr(timeout / time.Millisecond)
	}
	result, _, _ := wait.Call(h, waitMs)
	if result == 0 {
		return
	}
	// WAIT_TIMEOUT/WAIT_FAILED: fall through to a bounded deadline loop if the
	// handle was not signaled yet, so normal update shutdown gets ample time.
	deadline := time.Now().Add(timeout)
	if timeout <= 0 {
		deadline = time.Now().Add(60 * time.Second)
	}
	for time.Now().Before(deadline) {
		result, _, _ = wait.Call(h, 250)
		if result == 0 {
			return
		}
	}
}

func Run(ctx context.Context, address string, quit func()) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	dir, err := os.UserCacheDir()
	if err != nil {
		return err
	}
	w := webview.NewWithOptions(webview.WebViewOptions{AutoFocus: true, DataPath: filepath.Join(dir, "BoltDump", "WebView2"), WindowOptions: webview.WindowOptions{IconId: 1, Title: title, Width: 1024, Height: 700, Center: true}})
	if w == nil {
		return errors.New("无法启动桌面窗口，请安装 Microsoft Edge WebView2 Runtime")
	}
	hwnd := uintptr(w.Window())
	var old uintptr
	callback := syscall.NewCallback(func(h, msg, wp, lp uintptr) uintptr {
		switch msg {
		case 0x0233: // WM_DROPFILES: bridge the real path to the history-page loader.
			hdrop := wp
			count, _, _ := shell.NewProc("DragQueryFileW").Call(hdrop, ^uintptr(0), 0, 0)
			if count > 0 {
				buf := make([]uint16, 32768)
				n, _, _ := shell.NewProc("DragQueryFileW").Call(hdrop, 0, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
				path := syscall.UTF16ToString(buf[:n])
				shell.NewProc("DragFinish").Call(hdrop)
				if path != "" {
					js := "window.__boltdumpManifestDrop(" + strconv.Quote(path) + ");"
					w.Dispatch(func() { w.Eval(js) })
				}
			} else {
				shell.NewProc("DragFinish").Call(hdrop)
			}
			return 0
		case 0x83: // WM_NCCALCSIZE: content owns caption; retain resizable/snap window styles.
			// A maximized WS_THICKFRAME extends past the monitor work area.
			// Let Windows inset that frame at the current monitor DPI.
			if zoomed, _, _ := user.NewProc("IsZoomed").Call(h); zoomed == 0 {
				return 0
			}
		case 0x112: // Shell minimize command follows the same tray policy.
			if wp&0xfff0 == 0xf020 {
				user.NewProc("ShowWindow").Call(h, 0)
				return 0
			}
		case 0x10:
			user.NewProc("ShowWindow").Call(h, 0)
			return 0
		case activate:
			cmd := uintptr(5)
			if iconic, _, _ := user.NewProc("IsIconic").Call(h); iconic != 0 {
				cmd = 9
			}
			user.NewProc("ShowWindow").Call(h, cmd)
			user.NewProc("SetForegroundWindow").Call(h)
			return 0
		}
		ret, _, _ := user.NewProc("CallWindowProcW").Call(old, h, msg, wp, lp)
		return ret
	})
	old, _, err = user.NewProc("SetWindowLongPtrW").Call(hwnd, ^uintptr(3), callback)
	if old == 0 {
		return err
	}
	defer user.NewProc("DestroyWindow").Call(hwnd)
	const gwlStyle = ^uintptr(15)
	style, _, _ := user.NewProc("GetWindowLongPtrW").Call(hwnd, gwlStyle)
	user.NewProc("SetWindowLongPtrW").Call(hwnd, gwlStyle, style&^0x00c00000) // remove WS_CAPTION, keep maximize and sizing styles
	user.NewProc("SetWindowPos").Call(hwnd, 0, 0, 0, 0, 0, 0x37)              // SWP_FRAMECHANGED without moving or activating
	shell.NewProc("DragAcceptFiles").Call(hwnd, 1)
	defer shell.NewProc("DragAcceptFiles").Call(hwnd, 0)
	if err = w.Bind("boltWindow", func(action string) {
		switch action {
		case "hide":
			user.NewProc("PostMessageW").Call(hwnd, 0x10, 0, 0)
		case "maximize":
			cmd := uintptr(3)
			if v, _, _ := user.NewProc("IsZoomed").Call(hwnd); v != 0 {
				cmd = 9
			}
			user.NewProc("ShowWindow").Call(hwnd, cmd)
		case "drag":
			user.NewProc("ReleaseCapture").Call()
			user.NewProc("PostMessageW").Call(hwnd, 0x112, 0xf012, 0)
		}
	}); err != nil {
		return err
	}
	trayCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tray.New(func() { user.NewProc("PostMessageW").Call(hwnd, activate, 0, 0) }, quit).Run(trayCtx)
	}()
	go func() { <-trayCtx.Done(); w.Dispatch(w.Terminate) }()
	w.Navigate(address)
	w.Run()
	cancel()
	<-done
	return nil
}
