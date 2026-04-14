package trapreceiver

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/gosnmp/gosnmp"
)

// Receiver: UDP listener that sends RawTraps to a channel
// No worker pool - app.go manages that
type Receiver struct {
	logger     *slog.Logger
	listenIP   string
	listenPort int
	conn       *net.UDPConn
	outCh      chan *RawTrap // Output channel (created by caller)
}

// NewReceiver creates a UDP listener
func NewReceiver(logger *slog.Logger, listenIP string, listenPort int, outCh chan *RawTrap) *Receiver {
	return &Receiver{
		logger:     logger,
		listenIP:   listenIP,
		listenPort: listenPort,
		outCh:      outCh,
	}
}

// Start opens UDP socket and reads packets in a loop
func (r *Receiver) Start(ctx context.Context) error {
	addr := net.UDPAddr{
		Port: r.listenPort,
		IP:   net.ParseIP(r.listenIP),
	}

	conn, err := net.ListenUDP("udp", &addr)
	if err != nil {
		return fmt.Errorf("UDP listen failed: %w", err)
	}

	r.conn = conn
	r.logger.Info("UDP listener started", slog.String("addr", addr.String()))

	// Read loop in background
	go r.readLoop(ctx)
	return nil
}

// Stop closes the UDP socket
func (r *Receiver) Stop(ctx context.Context) error {
	if r.conn != nil {
		return r.conn.Close()
	}
	return nil
}

// readLoop: Simple UDP read loop, convert to RawTrap, send to outCh
func (r *Receiver) readLoop(ctx context.Context) {
	buffer := make([]byte, 65535)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Set timeout so we can check ctx periodically
		r.conn.SetDeadline(time.Now().Add(1 * time.Second))

		n, remoteAddr, err := r.conn.ReadFromUDP(buffer)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue // Retry
			}
			r.logger.Error("UDP read error", slog.Any("error", err))
			return
		}

		// Try to parse as SNMP
		// Note: gosnmp library parsing is complex; we'll do minimal validation here
		if n < 4 {
			r.logger.Debug("SNMP packet too small", slog.Int("size", n))
			continue
		}

		// Minimal check: SNMP starts with SEQUENCE tag (0x30)
		if buffer[0] != 0x30 {
			r.logger.Debug("not a valid SNMP packet", slog.Int("tag", int(buffer[0])))
			continue
		}

		// Create RawTrap with minimal parsed data
		packet := make([]byte, n)
		copy(packet, buffer[:n])

		raw := &RawTrap{
			RemoteAddr: remoteAddr.IP.String(),
			RemotePort: remoteAddr.Port,
			ReceivedAt: time.Now(),
			Version:    "v2c", // Default; could try to detect
			Community:  "public",
			SnmpPDU:    nil, // Not fully parsed
			Varbinds:   []gosnmp.SnmpPDU{}, // Would need full parsing
		}

		// Try to extract version from packet (simplified)
		// v1 = 0x00, v2c = 0x01, v3 = 0x03 (ASN.1 INTEGER)
		if n > 11 && buffer[10] == 0x00 {
			raw.Version = "v1"
		}

		// Send to channel (non-blocking drop if full)
		select {
		case r.outCh <- raw:
		default:
			r.logger.Debug("output channel full, dropping trap")
		}
	}
}
