package domain

import (
	"time"
)

// Severity representa a severidade do alarme
type Severity string

const (
	SeverityLow      Severity = "LOW"
	SeverityMedium   Severity = "MEDIUM"
	SeverityHigh     Severity = "HIGH"
	SeverityCritical Severity = "CRITICAL"
)

// Category representa a categoria do alarme
type Category string

const (
	CategorySecurity    Category = "SECURITY"
	CategoryPerformance Category = "PERFORMANCE"
	CategoryAvailability Category = "AVAILABILITY"
	CategoryCompliance  Category = "COMPLIANCE"
)

// Alarm representa um alarme no sistema
// Este é o dado que flui pelo pipeline
type Alarm struct {
	ID          string    `json:"id"`
	Source      string    `json:"source"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`

	// Campos preenchidos pelo Validador
	IsValid     bool      `json:"is_valid"`
	ValidationErrors []string `json:"validation_errors,omitempty"`

	// Campos preenchidos pelo Transformador (enriquecimento)
	Severity    Severity  `json:"severity,omitempty"`
	Category    Category  `json:"category,omitempty"`
	Priority    int       `json:"priority,omitempty"`
	Tags        []string  `json:"tags,omitempty"`

	// Campos preenchidos pelo Consumidor
	ProcessedAt *time.Time `json:"processed_at,omitempty"`
	StoredIn    string     `json:"stored_in,omitempty"`
}

// NewAlarm cria um novo alarme com dados básicos (saída do Produtor)
func NewAlarm(id, source, message string) *Alarm {
	return &Alarm{
		ID:        id,
		Source:    source,
		Message:   message,
		Timestamp: time.Now(),
	}
}
