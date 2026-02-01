package main

import (
	"fmt"
	"time"

	"github.com/pipeline-lab/monolith/pipeline"
)

func main() {
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println("       PIPELINE ARCHITECTURE - MONOLITHIC IMPLEMENTATION")
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println()

	// Cria o pipeline com output em arquivo e print habilitado
	p := pipeline.NewPipeline("alarms.jsonl", true)

	// Inicia o pipeline
	p.Start()

	// Goroutine para monitorar erros
	go func() {
		for err := range p.Errors() {
			fmt.Printf("❌ Error: %v\n", err)
		}
	}()

	// Simula a chegada de alarmes de diferentes fontes
	fmt.Println("📥 Submitting alarms to the pipeline...")
	fmt.Println()

	// Alarmes válidos
	p.Submit("sensor", "CPU usage critical: 98% on server-01")
	p.Submit("monitor", "Database connection timeout after 30s")
	p.Submit("api", "Authentication failure for user admin")
	p.Submit("agent", "Disk space warning: 85% used on /data")
	p.Submit("system", "Memory leak detected in service-payment")

	// Alarmes inválidos (para testar validação)
	p.Submit("", "Missing source field")                    // fonte vazia
	p.Submit("unknown", "Unknown source type")              // fonte desconhecida
	p.Submit("sensor", "Hi")                                // mensagem muito curta

	// Aguarda processamento
	time.Sleep(2 * time.Second)

	// Para o pipeline
	p.Stop()

	// Estatísticas finais
	fmt.Println()
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println("                         STATISTICS")
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Printf("  Total alarms processed: %d\n", p.GetConsumer().Count())
	fmt.Println("════════════════════════════════════════════════════════════════")
}
