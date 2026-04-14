package trapreceiver

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"

	jsonformat "snmp-trap/format/json"
	"snmp-trap/models"
	"snmp-trap/plugin"
	kafkatransport "snmp-trap/plugin/transport/kafka"
)

// App orchestrates the 4-stage SNMP trap pipeline:
// 1. Receiver: UDP listen → RawTrap channel
// 2. Decoder: N workers decoding RawTrap → SNMPMetric channel
// 3. Formatter: JSON formatting SNMPMetric → JSON string channel
// 4. Transport: Send JSON to Kafka/File/Stdout
type App struct {
	logger    *slog.Logger
	config    AppConfig
	receiver  *Receiver
	decoder   *Decoder
	formatter *jsonformat.JSONFormatter
	transport plugin.Transport

	// Channels for pipeline stages
	trapCh     chan *RawTrap           // 1 → 2
	metricCh   chan *models.SNMPMetric // 2 → 3
	formattedCh chan []byte             // 3 → 4

	stopCh chan struct{} // Signal to stop all stages
}

// NewApp creates a new app instance
func NewApp(listenIP string, listenPort int, workers int, kafkaBrokers, kafkaTopic, outputFile string, outputStdout bool, logger *slog.Logger) *App {
	cfg := AppConfig{
		ListenIP:    listenIP,
		ListenPort:  listenPort,
		Workers:     workers,
		KafkaBroker: kafkaBrokers,
		KafkaTopic:  kafkaTopic,
		OutputFile:  outputFile,
		OutputStdout: outputStdout,
	}

	return &App{
		logger:      logger,
		config:      cfg,
		trapCh:      make(chan *RawTrap, 1000),
		metricCh:    make(chan *models.SNMPMetric, 1000),
		formattedCh: make(chan []byte, 1000),
		stopCh:      make(chan struct{}),
	}
}

// Start begins all pipeline stages
func (a *App) Start() error {
	// Stage 1: Receiver
	a.receiver = NewReceiver(a.logger, a.config.ListenIP, a.config.ListenPort, a.trapCh)
	ctx := context.Background()
	if err := a.receiver.Start(ctx); err != nil {
		return fmt.Errorf("receiver failed: %w", err)
	}

	// Stage 2: Decoder workers (N goroutines)
	for i := 0; i < a.config.Workers; i++ {
		go a.decoderWorker(ctx)
	}

	// Stage 3: Formatter
	a.formatter = jsonformat.New(jsonformat.Config{PrettyPrint: false}, a.logger)
	go a.formatterStage(ctx)

	// Stage 4: Transport
	var err error
	a.transport, err = a.createTransport()
	if err != nil {
		return fmt.Errorf("transport creation failed: %w", err)
	}
	go a.transportStage(ctx)

	a.logger.Info("App started", slog.Int("workers", a.config.Workers))
	return nil
}

// Stop gracefully shuts down all stages
func (a *App) Stop(ctx context.Context) error {
	close(a.stopCh) // Signal all workers to stop

	// Close channels to unblock workers
	close(a.trapCh)
	close(a.metricCh)
	close(a.formattedCh)

	// Stop receiver
	if a.receiver != nil {
		if err := a.receiver.Stop(ctx); err != nil {
			a.logger.Error("receiver stop error", slog.Any("error", err))
		}
	}

	// Stop transport
	if a.transport != nil {
		if err := a.transport.Close(); err != nil {
			a.logger.Error("transport stop error", slog.Any("error", err))
		}
	}

	return nil
}

// decoderWorker: Read RawTrap, decode to SNMPMetric, send to metricCh
func (a *App) decoderWorker(ctx context.Context) {
	decoder := NewDecoder(a.logger)

	for {
		select {
		case <-a.stopCh:
			return
		case raw, ok := <-a.trapCh:
			if !ok {
				return // Channel closed
			}
			if raw == nil {
				continue
			}

			// Decode trap
			metric, err := decoder.Decode(raw)
			if err != nil {
				a.logger.Warn("decode error", slog.Any("error", err), slog.String("from", raw.RemoteAddr))
				continue
			}

			// Send to formatter
			select {
			case <-a.stopCh:
				return
			case a.metricCh <- metric:
			default:
				a.logger.Debug("metric channel full, dropping")
			}
		}
	}
}

// formatterStage: Read SNMPMetric, format to JSON, send to transportCh
func (a *App) formatterStage(ctx context.Context) {
	for {
		select {
		case <-a.stopCh:
			return
		case metric, ok := <-a.metricCh:
			if !ok {
				return // Channel closed
			}
			if metric == nil {
				continue
			}

			// Format to JSON
			data, err := a.formatter.Format(metric)
			if err != nil {
				a.logger.Warn("format error", slog.Any("error", err))
				continue
			}

			// Send to transport
			select {
			case <-a.stopCh:
				return
			case a.formattedCh <- data:
			default:
				a.logger.Debug("formatted channel full, dropping")
			}
		}
	}
}

// transportStage: Read JSON, send to transport
func (a *App) transportStage(ctx context.Context) {
	for {
		select {
		case <-a.stopCh:
			return
		case data, ok := <-a.formattedCh:
			if !ok {
				return // Channel closed
			}
			if data == nil {
				continue
			}

			// Send via transport
			if err := a.transport.Send(data); err != nil {
				a.logger.Error("transport send error", slog.Any("error", err))
			}
		}
	}
}

// createTransport: Create transport based on config
func (a *App) createTransport() (plugin.Transport, error) {
	if a.config.KafkaBroker != "" {
		a.logger.Info("Using Kafka transport")
		brokers := strings.Split(a.config.KafkaBroker, ",")
		
		cfg := kafkatransport.Config{
			Brokers: brokers,
			Topic:   a.config.KafkaTopic,
		}
		
		t, err := kafkatransport.New(cfg, a.logger)
		if err != nil {
			return nil, fmt.Errorf("failed to create kafka transport: %w", err)
		}
		return t, nil
	}

	if a.config.OutputFile != "" {
		a.logger.Warn("File transport not yet implemented, using stdout")
	}

	a.logger.Info("Using stdout transport")
	return &stdoutTransport{logger: a.logger}, nil
}

// stdoutTransport: Simple stdout implementation
type stdoutTransport struct {
	logger *slog.Logger
}

func (st *stdoutTransport) Name() string { return "stdout" }
func (st *stdoutTransport) Send(data []byte) error {
	_, err := os.Stdout.Write(data)
	if err == nil {
		_, err = os.Stdout.Write([]byte("\n"))
	}
	return err
}
func (st *stdoutTransport) Close() error { return nil }
