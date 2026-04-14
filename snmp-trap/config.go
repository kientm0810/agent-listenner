package trapreceiver

// AppConfig: all settings needed to run the app
// No environment variables, no complex hierarchies - just 8 values
type AppConfig struct {
	ListenIP     string // e.g. "0.0.0.0"
	ListenPort   int    // e.g. 162 (requires root)
	Workers      int    // number of decoder goroutines, e.g. 10
	KafkaBroker  string // e.g. "127.0.0.1:9092" (empty = disabled)
	KafkaTopic   string // e.g. "snmp-traps"
	OutputFile   string // e.g. "/tmp/traps.jsonl" (empty = disabled)
	OutputStdout bool   // true = console output
}


