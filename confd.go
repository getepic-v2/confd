package main

import (
	"flag"
	"fmt"
	"github.com/Epic/confd/backoff"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/Epic/confd/backends"
	"github.com/Epic/confd/log"
	"github.com/Epic/confd/resource/template"
)

func main() {
	flag.Parse()
	if config.PrintVersion {
		fmt.Printf("confd %s (Git SHA: %s, Go Version: %s)\n", Version, GitSHA, runtime.Version())
		os.Exit(0)
	}
	if err := initConfig(); err != nil {
		log.Fatal(err.Error())
	}

	log.Info("Starting confd")

	var storeClient backends.StoreClient
	var err error
	var onlyOnce sync.Once
	var expBackoff = backoff.Exponential{Config: backoff.DefaultConfig}
	var retries = 0
	for {
		onlyOnce.Do(func() {
			if err := template.FailureProcess(config.TemplateConfig); err != nil {
				log.Fatal(err.Error())
			}
		})

		storeClient, err = backends.New(config.BackendsConfig)
		if err != nil {
			log.Error("Failed connecting to backend, retrying again %d, err: %s", retries, err.Error())
			time.Sleep(expBackoff.Backoff(retries))
			retries += 1
			continue
		}
		break
	}

	config.TemplateConfig.StoreClient = storeClient
	if config.OneTime {
		if err := template.Process(config.TemplateConfig); err != nil {
			log.Fatal(err.Error())
		}
		os.Exit(0)
	}

	stopChan := make(chan bool)
	doneChan := make(chan bool)
	errChan := make(chan error, 10)

	var processor template.Processor
	switch {
	case config.Watch:
		processor = template.WatchProcessor(config.TemplateConfig, stopChan, doneChan, errChan)
	default:
		processor = template.IntervalProcessor(config.TemplateConfig, stopChan, doneChan, errChan, config.Interval)
	}

	go processor.Process()

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, syscall.SIGINT, syscall.SIGTERM)
	for {
		select {
		case err := <-errChan:
			log.Error(err.Error())
		case s := <-signalChan:
			log.Info(fmt.Sprintf("Captured %v. Exiting...", s))
			close(doneChan)
		case <-doneChan:
			os.Exit(0)
		}
	}
}
