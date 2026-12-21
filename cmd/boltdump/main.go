package main

import (
	"context"
	"flag"
	"fmt"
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

// version and repository are injected at release time via -ldflags "-X main.version=... -X main.repository=...".
// Direct go build/run builds intentionally report dev.
var (
	version    = "dev"
	repository = "H2SYJ/BoltDump"
)

func main() {
	headless := flag.Bool("no-browser", false, "run the local API without a desktop window (integration tests)")
	showVersion := flag.Bool("version", false, "print the BoltDump version and exit")
	waitPID := flag.Int("wait-pid", 0, "wait for this PID to exit before starting (used by self-update)")
	flag.Parse()
	if *showVersion {
		fmt.Println(version)
		return
	}
	if *waitPID > 0 {
		desktop.WaitProcessExit(*waitPID, 60*time.Second)
	}
	if !*headless {
		release, primary, err := desktop.Acquire()
		if err != nil {
			log.Fatal(err)
		}
		defer release()
		if !primary {
			return
		}
		if *waitPID == 0 {
			desktop.CleanupOld()
		}
	}
	application, err := app.New()
	if err != nil {
		log.Fatal(err)
	}
	application.SetVersion(version)
	application.SetUpdateRepository(repository)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	application.SetQuit(stop)
	address, err := application.Start()
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("BoltDump dashboard: %s", address)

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
