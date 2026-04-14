package trapreceiver

import (
	"fmt"
	"log/slog"

	"github.com/gosnmp/gosnmp"
	"snmp-trap/models"
	decoderPkg "snmp-trap/snmp/decoder"
)

// Decoder: Parse RawTrap → SNMPMetric
// No NormalizedTrap intermediate, no complex OID lookups
// Just extract version, OID, varbinds and convert types
type Decoder struct {
	logger *slog.Logger
}

// NewDecoder creates a simple decoder
func NewDecoder(logger *slog.Logger) *Decoder {
	return &Decoder{logger: logger}
}

// Decode: RawTrap → SNMPMetric
func (d *Decoder) Decode(raw *RawTrap) (*models.SNMPMetric, error) {
	if raw == nil {
		return nil, fmt.Errorf("nil raw trap")
	}

	// Create SNMPMetric structure
	m := &models.SNMPMetric{
		Timestamp: raw.ReceivedAt,
		Device: models.Device{
			IPAddress:   raw.RemoteAddr,
			SNMPVersion: raw.Version,
		},
		Metrics: []models.Metric{},
		Metadata: models.MetricMetadata{
			PollStatus: "success",
		},
	}

	// Extract varbinds from trap
	var varbinds []gosnmp.SnmpPDU
	if len(raw.Varbinds) > 0 {
		varbinds = raw.Varbinds
	}

	// Convert each varbind to a Metric
	for _, vb := range varbinds {
		// Convert value to native type
		val, err := decoderPkg.ConvertValue(vb.Type, vb.Value, "") // Empty syntax for simple conversion
		if err != nil {
			d.logger.Debug("convert value error", slog.Any("oid", vb.Name), slog.Any("error", err))
			val = vb.Value // Fallback to raw value
		}

		metric := models.Metric{
			OID:   vb.Name,
			Name:  vb.Name, // Simplified: use OID as name
			Value: val,
			Type:  fmt.Sprintf("%v", vb.Type),
		}

		m.Metrics = append(m.Metrics, metric)
	}

	return m, nil
}
