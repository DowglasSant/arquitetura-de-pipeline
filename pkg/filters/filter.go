package filters

import "github.com/pipeline-lab/pkg/domain"

// Filter é a interface base para todos os filtros do pipeline
// Cada filtro recebe um alarme, processa e retorna o alarme modificado
type Filter interface {
	Process(alarm *domain.Alarm) (*domain.Alarm, error)
	Name() string
}

// Pipe representa um canal entre filtros
// Na versão monolítica: channel Go
// Na versão distribuída: tópico Kafka
type Pipe chan *domain.Alarm
