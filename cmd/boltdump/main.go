package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/H2SYJ/BoltDump/internal/app"
	"github.com/H2SYJ/BoltDump/internal/tray"
)

func main() {
	noBrowser := flag.Bool("no-browser", false, "do not open the local dashboard")
	flag.Parse()
	application, err := app.New()
	if err != nil {
		log.Fatal(err)
	}
	address, err := application.Start()
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("BoltDump dashboard: %s", address)
	if !*noBrowser {
		application.OpenBrowser(address)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	controller := tray.New(address, func() { application.OpenBrowser(address) })
	go controller.Run(ctx)
	select {
	case <-ctx.Done():
	case <-application.Quit:
		stop()
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := application.Stop(shutdown); err != nil {
		log.Printf("shutdown: %v", err)
	}
}
