package main

import (
	"flag"
	"os"

	log "github.com/sirupsen/logrus"

	"fizz/internal/app"
)

func main() {
	configPath := flag.String("config", "configs/config.yaml", "Path to config file")
	flag.Parse()

	log.SetFormatter(&log.TextFormatter{})
	log.SetLevel(log.InfoLevel)
	log.SetOutput(os.Stdout)

	application, err := app.New(*configPath)
	if err != nil {
		log.WithField("error", err).Error("Failed to create app")
		os.Exit(1)
	}

	application.Run()
}
