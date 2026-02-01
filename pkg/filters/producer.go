package filters

import (
	"fmt"

	"github.com/google/uuid"
	"github.com/pipeline-lab/pkg/domain"
)

// Producer é o filtro responsável por criar/receber alarmes
// É o ponto de entrada do pipeline
type Producer struct{}

func NewProducer() *Producer {
	return &Producer{}
}

func (p *Producer) Name() string {
	return "Producer"
}

// Process cria um novo alarme a partir de dados brutos
// Em um cenário real, receberia dados de uma API, arquivo, etc.
func (p *Producer) Process(alarm *domain.Alarm) (*domain.Alarm, error) {
	// Se o alarme já existe, apenas passa adiante
	if alarm != nil && alarm.ID != "" {
		return alarm, nil
	}

	// Caso contrário, gera um ID
	if alarm != nil {
		alarm.ID = uuid.New().String()
		return alarm, nil
	}

	return nil, fmt.Errorf("alarm cannot be nil")
}

// Produce cria um alarme novo (usado para gerar dados de teste)
func (p *Producer) Produce(source, message string) *domain.Alarm {
	return domain.NewAlarm(uuid.New().String(), source, message)
}
