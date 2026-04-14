package trapreceiver

import (
	"time"

	"github.com/gosnmp/gosnmp"
)

// RawTrap: UDP packet received from device, not yet decoded
type RawTrap struct {
	RemoteAddr string            // IP of device sending trap
	RemotePort int               // Source port
	ReceivedAt time.Time         // When trap was received
	Version    string            // "v1" or "v2c"
	Community  string            // SNMP community string
	SnmpPDU    *gosnmp.SnmpPDU   // Raw SNMP PDU
	Varbinds   []gosnmp.SnmpPDU  // Variable bindings extracted from PDU
}
