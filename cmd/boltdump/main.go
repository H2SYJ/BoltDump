package main

import (
	"context"
	"flag"
	"github.com/H2SYJ/BoltDump/internal/app"
	"github.com/H2SYJ/BoltDump/internal/desktop"
	"log"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	headless := flag.Bool("no-browser", false, "run the local API without a desktop window (integration tests)")
	flag.Parse()
	if !*headless {
		release, primary, err := desktop.Acquire()
		if err != nil {
			log.Fatal(err)
		}
		defer release()
		if !primary {
			return
		}
	}
	application, err := app.New()
	if err != nil {
		log.Fatal(err)
	}
	address, err := application.Start()
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("BoltDump dashboard: %s", address)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		select {
		case <-application.Quit:
			stop()
		case <-ctx.Done():
		}
	}()
	if *headless {
		<-ctx.Done()
	} else {
		err = desktop.Run(ctx, address, stop)
	}
	stop()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if e := application.Stop(shutdown); e != nil {
		log.Print(e)
	}
	if err != nil {
		log.Fatal(err)
	}
}
