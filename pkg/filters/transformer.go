package filters

import (
	"strings"

	"github.com/pipeline-lab/pkg/domain"
)

// Transformer é o filtro responsável por enriquecer os alarmes
// Adiciona severidade, categoria, prioridade e tags
type Transformer struct {
	severityKeywords map[domain.Severity][]string
	categoryKeywords map[domain.Category][]string
}

func NewTransformer() *Transformer {
	return &Transformer{
		severityKeywords: map[domain.Severity][]string{
			domain.SeverityCritical: {"critical", "fatal", "emergency", "down", "offline"},
			domain.SeverityHigh:     {"error", "failure", "failed", "exception", "crash"},
			domain.SeverityMedium:   {"warning", "warn", "degraded", "slow", "timeout"},
			domain.SeverityLow:      {"info", "notice", "debug", "trace"},
		},
		categoryKeywords: map[domain.Category][]string{
			domain.CategorySecurity:     {"security", "auth", "login", "access", "permission", "unauthorized"},
			domain.CategoryPerformance:  {"performance", "slow", "latency", "timeout", "memory", "cpu"},
			domain.CategoryAvailability: {"availability", "down", "offline", "unreachable", "connection"},
			domain.CategoryCompliance:   {"compliance", "audit", "policy", "regulation", "gdpr"},
		},
	}
}

func (t *Transformer) Name() string {
	return "Transformer"
}

// Process enriquece o alarme com informações derivadas
func (t *Transformer) Process(alarm *domain.Alarm) (*domain.Alarm, error) {
	// Só processa alarmes válidos
	if !alarm.IsValid {
		return alarm, nil
	}

	messageLower := strings.ToLower(alarm.Message)
	sourceLower := strings.ToLower(alarm.Source)

	// Determina a severidade baseada em keywords
	alarm.Severity = t.detectSeverity(messageLower)

	// Determina a categoria baseada em keywords
	alarm.Category = t.detectCategory(messageLower)

	// Calcula a prioridade (1-10, onde 10 é mais urgente)
	alarm.Priority = t.calculatePriority(alarm.Severity, alarm.Category)

	// Gera tags baseadas no conteúdo
	alarm.Tags = t.generateTags(messageLower, sourceLower)

	return alarm, nil
}

func (t *Transformer) detectSeverity(message string) domain.Severity {
	// Verifica do mais severo para o menos severo
	severityOrder := []domain.Severity{
		domain.SeverityCritical,
		domain.SeverityHigh,
		domain.SeverityMedium,
		domain.SeverityLow,
	}

	for _, severity := range severityOrder {
		for _, keyword := range t.severityKeywords[severity] {
			if strings.Contains(message, keyword) {
				return severity
			}
		}
	}

	return domain.SeverityLow // default
}

func (t *Transformer) detectCategory(message string) domain.Category {
	for category, keywords := range t.categoryKeywords {
		for _, keyword := range keywords {
			if strings.Contains(message, keyword) {
				return category
			}
		}
	}

	return domain.CategoryAvailability // default
}

func (t *Transformer) calculatePriority(severity domain.Severity, category domain.Category) int {
	basePriority := map[domain.Severity]int{
		domain.SeverityCritical: 10,
		domain.SeverityHigh:     7,
		domain.SeverityMedium:   4,
		domain.SeverityLow:      1,
	}

	categoryBoost := map[domain.Category]int{
		domain.CategorySecurity:     2,
		domain.CategoryAvailability: 1,
		domain.CategoryPerformance:  0,
		domain.CategoryCompliance:   0,
	}

	priority := basePriority[severity] + categoryBoost[category]
	if priority > 10 {
		priority = 10
	}

	return priority
}

func (t *Transformer) generateTags(message, source string) []string {
	var tags []string

	// Tag da fonte
	tags = append(tags, "source:"+source)

	// Tags baseadas em keywords encontradas
	tagKeywords := []string{
		"database", "network", "disk", "memory", "cpu",
		"api", "service", "container", "kubernetes", "docker",
	}

	for _, keyword := range tagKeywords {
		if strings.Contains(message, keyword) {
			tags = append(tags, keyword)
		}
	}

	return tags
}
