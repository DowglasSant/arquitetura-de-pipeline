package filters

import (
	"strings"

	"github.com/pipeline-lab/pkg/domain"
)

// Validator é o filtro responsável por validar os alarmes
// Verifica campos obrigatórios, formatos, regras de negócio
type Validator struct {
	minMessageLength int
	requiredSources  []string
}

func NewValidator() *Validator {
	return &Validator{
		minMessageLength: 5,
		requiredSources: []string{
			"sensor",
			"api",
			"monitor",
			"agent",
			"system",
		},
	}
}

func (v *Validator) Name() string {
	return "Validator"
}

// Process valida o alarme e marca como válido ou inválido
func (v *Validator) Process(alarm *domain.Alarm) (*domain.Alarm, error) {
	var errors []string

	// Validação: ID é obrigatório
	if alarm.ID == "" {
		errors = append(errors, "ID is required")
	}

	// Validação: Source é obrigatório e deve ser conhecido
	if alarm.Source == "" {
		errors = append(errors, "Source is required")
	} else if !v.isValidSource(alarm.Source) {
		errors = append(errors, "Source must be one of: sensor, api, monitor, agent, system")
	}

	// Validação: Message é obrigatória e tem tamanho mínimo
	if alarm.Message == "" {
		errors = append(errors, "Message is required")
	} else if len(alarm.Message) < v.minMessageLength {
		errors = append(errors, "Message must have at least 5 characters")
	}

	// Validação: Timestamp não pode ser zero
	if alarm.Timestamp.IsZero() {
		errors = append(errors, "Timestamp is required")
	}

	// Define o resultado da validação
	alarm.IsValid = len(errors) == 0
	alarm.ValidationErrors = errors

	return alarm, nil
}

func (v *Validator) isValidSource(source string) bool {
	sourceLower := strings.ToLower(source)
	for _, valid := range v.requiredSources {
		if sourceLower == valid {
			return true
		}
	}
	return false
}
