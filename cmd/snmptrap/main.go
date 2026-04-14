package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	trapreceiver "snmp-trap/snmp-trap"
)

func main() {
	// Parse flags
	var (
		listenIP     = flag.String("listen.ip", "0.0.0.0", "Listen IP")
		listenPort   = flag.Int("listen.port", 162, "Listen port (requires root)")
		workers      = flag.Int("workers", 10, "Decoder workers")
		kafkaBrokers = flag.String("kafka.brokers", "", "Kafka brokers")
		kafkaTopic   = flag.String("kafka.topic", "snmp-traps", "Kafka topic")
		outputFile   = flag.String("output.file", "", "Output file")
		outputStdout = flag.Bool("output.stdout", false, "Output to stdout")
		logLevel     = flag.String("log.level", "info", "Log level")
	)
	flag.Parse()

	// Setup logger
	levels := map[string]slog.Level{
		"debug": slog.LevelDebug,
		"info":  slog.LevelInfo,
		"warn":  slog.LevelWarn,
		"error": slog.LevelError,
	}
	level := levels["info"]
	if l, ok := levels[*logLevel]; ok {
		level = l
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	// Validate: at least one output
	if *kafkaBrokers == "" && *outputFile == "" && !*outputStdout {
		logger.Error("One output required: -kafka.brokers, -output.file, or -output.stdout")
		os.Exit(1)
	}

	// Create app
	app := trapreceiver.NewApp(
		*listenIP,
		*listenPort,
		*workers,
		*kafkaBrokers,
		*kafkaTopic,
		*outputFile,
		*outputStdout,
		logger,
	)

	// Start
	if err := app.Start(); err != nil {
		logger.Error("Failed to start", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("SNMP Trap Listener started", slog.Int("port", *listenPort), slog.Int("workers", *workers))

	// Wait for signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	// Shutdown
	logger.Info("Shutting down...")
	if err := app.Stop(context.Background()); err != nil {
		logger.Error("Shutdown error", slog.Any("error", err))
	}
	logger.Info("Done")
}
