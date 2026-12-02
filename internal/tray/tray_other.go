//go:build !windows

package tray

import "context"

type Controller struct{}

func New(_, _ func()) *Controller           { return &Controller{} }
func (c *Controller) Run(_ context.Context) {}
