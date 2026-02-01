package pipeline

import (
	"fmt"
	"sync"

	"github.com/pipeline-lab/pkg/domain"
	"github.com/pipeline-lab/pkg/filters"
)

// Pipeline representa o pipeline monolítico
// Todos os filtros executam no mesmo processo, conectados por channels
type Pipeline struct {
	producer    *filters.Producer
	validator   *filters.Validator
	transformer *filters.Transformer
	consumer    *filters.Consumer

	// Canais (pipes) que conectam os filtros
	producerOut    chan *domain.Alarm
	validatorOut   chan *domain.Alarm
	transformerOut chan *domain.Alarm

	// Controle
	wg     sync.WaitGroup
	done   chan struct{}
	errors chan error
}

// NewPipeline cria um novo pipeline monolítico
func NewPipeline(outputFile string, enablePrint bool) *Pipeline {
	return &Pipeline{
		producer:    filters.NewProducer(),
		validator:   filters.NewValidator(),
		transformer: filters.NewTransformer(),
		consumer:    filters.NewConsumer(outputFile, enablePrint),

		// Canais com buffer para evitar bloqueio
		producerOut:    make(chan *domain.Alarm, 100),
		validatorOut:   make(chan *domain.Alarm, 100),
		transformerOut: make(chan *domain.Alarm, 100),

		done:   make(chan struct{}),
		errors: make(chan error, 100),
	}
}

// Start inicia o pipeline
// Cada filtro roda em sua própria goroutine, simulando processamento paralelo
func (p *Pipeline) Start() {
	fmt.Println("🚀 Starting Monolithic Pipeline...")
	fmt.Println()
	fmt.Println("Pipeline Architecture:")
	fmt.Println("┌──────────┐    ┌───────────┐    ┌─────────────┐    ┌──────────┐")
	fmt.Println("│ Producer │───▶│ Validator │───▶│ Transformer │───▶│ Consumer │")
	fmt.Println("└──────────┘    └───────────┘    └─────────────┘    └──────────┘")
	fmt.Println("     │               │                  │                │")
	fmt.Println("     └───────────────┴──────────────────┴────────────────┘")
	fmt.Println("                    Same Process (Monolith)")
	fmt.Println()

	// Inicia os workers de cada estágio
	p.wg.Add(3)
	go p.runValidator()
	go p.runTransformer()
	go p.runConsumer()
}

// Submit envia um alarme para o pipeline
func (p *Pipeline) Submit(source, message string) {
	alarm := p.producer.Produce(source, message)
	p.producerOut <- alarm
}

// SubmitAlarm envia um alarme já criado para o pipeline
func (p *Pipeline) SubmitAlarm(alarm *domain.Alarm) error {
	processed, err := p.producer.Process(alarm)
	if err != nil {
		return err
	}
	p.producerOut <- processed
	return nil
}

// Stop para o pipeline graciosamente
func (p *Pipeline) Stop() {
	fmt.Println("\n⏹️  Stopping pipeline...")
	close(p.done)
	close(p.producerOut)
	p.wg.Wait()
	fmt.Println("✅ Pipeline stopped")
}

// Errors retorna o canal de erros
func (p *Pipeline) Errors() <-chan error {
	return p.errors
}

// GetConsumer retorna o consumer para consultas
func (p *Pipeline) GetConsumer() *filters.Consumer {
	return p.consumer
}

// runValidator executa o filtro validador
func (p *Pipeline) runValidator() {
	defer p.wg.Done()
	defer close(p.validatorOut)

	for alarm := range p.producerOut {
		processed, err := p.validator.Process(alarm)
		if err != nil {
			p.errors <- fmt.Errorf("[%s] %w", p.validator.Name(), err)
			continue
		}
		p.validatorOut <- processed
	}
}

// runTransformer executa o filtro transformador
func (p *Pipeline) runTransformer() {
	defer p.wg.Done()
	defer close(p.transformerOut)

	for alarm := range p.validatorOut {
		processed, err := p.transformer.Process(alarm)
		if err != nil {
			p.errors <- fmt.Errorf("[%s] %w", p.transformer.Name(), err)
			continue
		}
		p.transformerOut <- processed
	}
}

// runConsumer executa o filtro consumidor
func (p *Pipeline) runConsumer() {
	defer p.wg.Done()

	for alarm := range p.transformerOut {
		_, err := p.consumer.Process(alarm)
		if err != nil {
			p.errors <- fmt.Errorf("[%s] %w", p.consumer.Name(), err)
			continue
		}
	}
}
