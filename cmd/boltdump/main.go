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
	// Windows 部署形态为独立二进制，目标机器通常没有 Go 安装与 zoneinfo；
	// 嵌入 tzdata 保证 time.LoadLocation 在任何干净环境可用（非 UTC 服务器
	// 或声明时区列的日期范围导出依赖它）。
	_ "time/tzdata"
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
