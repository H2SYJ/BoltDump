//go:build windows

package tray

import (
	"context"
	"runtime"
	"syscall"
	"unsafe"
)

const (
	wmClose     = 0x0010
	wmApp       = 0x8000
	wmTray      = wmApp + 7
	wmLButtonUp = 0x0202
	wmRButtonUp = 0x0205
	nimAdd      = 0x00000000
	nimDelete   = 0x00000002
	nifMessage  = 0x00000001
	nifTip      = 0x00000004
	wsExTool    = 0x00000080
)

var (
	user32           = syscall.NewLazyDLL("user32.dll")
	shell32          = syscall.NewLazyDLL("shell32.dll")
	kernel32         = syscall.NewLazyDLL("kernel32.dll")
	registerClassEx  = user32.NewProc("RegisterClassExW")
	createWindowEx   = user32.NewProc("CreateWindowExW")
	defWindowProc    = user32.NewProc("DefWindowProcW")
	getMessage       = user32.NewProc("GetMessageW")
	dispatchMessage  = user32.NewProc("DispatchMessageW")
	translateMessage = user32.NewProc("TranslateMessage")
	postMessage      = user32.NewProc("PostMessageW")
	destroyWindow    = user32.NewProc("DestroyWindow")
	shellNotifyIcon  = shell32.NewProc("Shell_NotifyIconW")
	getModuleHandle  = kernel32.NewProc("GetModuleHandleW")
)

type wndClassEx struct {
	cbSize, style                                                         uint32
	wndProc                                                               uintptr
	cbClsExtra, cbWndExtra                                                int32
	hInstance, hIcon, hCursor, hbrBackground, lpszMenuName, lpszClassName uintptr
	hIconSm                                                               uintptr
}

type point struct{ x, y int32 }
type msg struct {
	hwnd           uintptr
	message        uint32
	wParam, lParam uintptr
	time           uint32
	pt             point
	private        uint32
}

type notifyIconData struct {
	cbSize               uint32
	hWnd                 uintptr
	uID                  uint32
	uFlags               uint32
	callbackMessage      uint32
	hIcon                uintptr
	tip                  [128]uint16
	dwState, dwStateMask uint32
	info                 [256]uint16
	timeoutOrVersion     uint32
	infoTitle            [64]uint16
	infoFlags            uint32
	guid                 [16]byte
	balloonIcon          uintptr
}

type Controller struct {
	quit      func()
	open      func()
	hwnd      uintptr
	className *uint16
}

func New(open, quit func()) *Controller { return &Controller{open: open, quit: quit} }

func (c *Controller) Run(ctx context.Context) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	class, _ := syscall.UTF16PtrFromString("BoltDumpTrayWindow")
	c.className = class
	instance, _, _ := getModuleHandle.Call(0)
	callback := syscall.NewCallback(c.windowProc)
	wc := wndClassEx{cbSize: uint32(unsafe.Sizeof(wndClassEx{})), wndProc: callback, hInstance: instance, lpszClassName: uintptr(unsafe.Pointer(class))}
	registerClassEx.Call(uintptr(unsafe.Pointer(&wc)))
	hwnd, _, _ := createWindowEx.Call(wsExTool, uintptr(unsafe.Pointer(class)), uintptr(unsafe.Pointer(class)), 0, 0, 0, 0, 0, 0, 0, instance, 0)
	c.hwnd = hwnd
	c.installIcon()
	go func() {
		<-ctx.Done()
		if c.hwnd != 0 {
			postMessage.Call(c.hwnd, wmClose, 0, 0)
		}
	}()
	var message msg
	for {
		result, _, _ := getMessage.Call(uintptr(unsafe.Pointer(&message)), 0, 0, 0)
		if int64(result) <= 0 {
			break
		}
		translateMessage.Call(uintptr(unsafe.Pointer(&message)))
		dispatchMessage.Call(uintptr(unsafe.Pointer(&message)))
	}
	c.removeIcon()
	if hwnd != 0 {
		destroyWindow.Call(hwnd)
	}
}

func (c *Controller) installIcon() {
	if c.hwnd == 0 {
		return
	}
	icon := notifyIconData{cbSize: uint32(unsafe.Sizeof(notifyIconData{})), hWnd: c.hwnd, uID: 1, uFlags: nifMessage | nifTip | 2, callbackMessage: wmTray}
	instance, _, _ := getModuleHandle.Call(0)
	icon.hIcon, _, _ = user32.NewProc("LoadIconW").Call(instance, 1)
	copy(icon.tip[:], syscall.StringToUTF16("BoltDump 正在运行"))
	shellNotifyIcon.Call(nimAdd, uintptr(unsafe.Pointer(&icon)))
}

func (c *Controller) removeIcon() {
	if c.hwnd == 0 {
		return
	}
	icon := notifyIconData{cbSize: uint32(unsafe.Sizeof(notifyIconData{})), hWnd: c.hwnd, uID: 1}
	shellNotifyIcon.Call(nimDelete, uintptr(unsafe.Pointer(&icon)))
}

func (c *Controller) windowProc(hwnd uintptr, message uint32, wParam, lParam uintptr) uintptr {
	if message == wmTray && uint32(lParam) == wmRButtonUp {
		menu, _, _ := user32.NewProc("CreatePopupMenu").Call()
		defer user32.NewProc("DestroyMenu").Call(menu)
		for i, label := range []string{"打开主窗口", "彻底退出…"} {
			p, _ := syscall.UTF16PtrFromString(label)
			user32.NewProc("AppendMenuW").Call(menu, 0, uintptr(i+1), uintptr(unsafe.Pointer(p)))
		}
		var pt point
		user32.NewProc("GetCursorPos").Call(uintptr(unsafe.Pointer(&pt)))
		user32.NewProc("SetForegroundWindow").Call(hwnd)
		choice, _, _ := user32.NewProc("TrackPopupMenu").Call(menu, 0x102, uintptr(pt.x), uintptr(pt.y), 0, hwnd, 0)
		if choice == 1 {
			c.open()
		} else if choice == 2 {
			msg, _ := syscall.UTF16PtrFromString("彻底退出将停止运行中的任务和定时调度。确定退出？")
			title, _ := syscall.UTF16PtrFromString("BoltDump")
			yes, _, _ := user32.NewProc("MessageBoxW").Call(hwnd, uintptr(unsafe.Pointer(msg)), uintptr(unsafe.Pointer(title)), 0x124)
			if yes == 6 {
				c.quit()
			}
		}
		return 0
	}
	if message == wmTray && uint32(lParam) == wmLButtonUp {
		if c.open != nil {
			c.open()
		}
		return 0
	}
	if message == wmClose {
		user32.NewProc("PostQuitMessage").Call(0)
		return 0
	}
	ret, _, _ := defWindowProc.Call(hwnd, uintptr(message), wParam, lParam)
	return ret
}
