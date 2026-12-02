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
	"syscall"
	"unsafe"
)

const title = "BoltDump · ClickHouse 单机版"
const activate = 0x8000 + 83

var user = syscall.NewLazyDLL("user32.dll")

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
func Run(ctx context.Context, address string, quit func()) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	dir, err := os.UserCacheDir()
	if err != nil {
		return err
	}
	w := webview.NewWithOptions(webview.WebViewOptions{AutoFocus: true, DataPath: filepath.Join(dir, "BoltDump", "WebView2"), WindowOptions: webview.WindowOptions{Title: title, Width: 1024, Height: 700, Center: true}})
	if w == nil {
		return errors.New("无法启动桌面窗口，请安装 Microsoft Edge WebView2 Runtime")
	}
	hwnd := uintptr(w.Window())
	var old uintptr
	callback := syscall.NewCallback(func(h, msg, wp, lp uintptr) uintptr {
		switch msg {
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
