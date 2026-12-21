//go:build !windows

package desktop

import (
	"context"
	"errors"
	"time"
)

func Acquire() (func(), bool, error)            { return nil, false, errors.New("桌面窗口需要 Windows x64") }
func Run(context.Context, string, func()) error { return errors.New("桌面窗口需要 Windows x64") }
func CleanupOld()                               {}
func WaitProcessExit(int, time.Duration)        {}
