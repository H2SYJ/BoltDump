//go:build !windows

package tray

import "context"

type Controller struct{}

func New(_ string, _ func()) *Controller    { return &Controller{} }
func (c *Controller) Run(_ context.Context) {}
