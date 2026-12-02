//go:build !windows

package app

import "errors"

func protect([]byte, bool) ([]byte, error) {
	return nil, errors.New("记住密码需要 Windows DPAPI")
}
