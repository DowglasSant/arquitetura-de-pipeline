package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pipeline-lab/pkg/filters"
	"github.com/pipeline-lab/pkg/kafka"
)

func main() {
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println("           DISTRIBUTED PIPELINE - PRODUCER SERVICE")
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println()
	fmt.Println("Role: First filter in the pipeline")
	fmt.Println("Input: Generates/receives raw alarms")
	fmt.Println("Output: Kafka topic 'alarms.raw'")
	fmt.Println()

	// Configuração
	brokers := []string{getEnv("KAFKA_BROKERS", "localhost:9092")}

	// Cria o filtro produtor
	producer := filters.NewProducer()

	// Cria o produtor Kafka
	kafkaProducer := kafka.NewProducer(brokers, kafka.TopicRawAlarms)
	defer kafkaProducer.Close()

	// Context para shutdown gracioso
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Captura sinais de término
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		fmt.Println("\n⏹️  Shutting down producer...")
		cancel()
	}()

	fmt.Println("🚀 Producer started. Generating sample alarms...")
	fmt.Println()

	// Simula geração de alarmes
	sampleAlarms := []struct {
		source  string
		message string
	}{
		{"sensor", "CPU usage critical: 98% on server-01"},
		{"monitor", "Database connection timeout after 30s"},
		{"api", "Authentication failure for user admin"},
		{"agent", "Disk space warning: 85% used on /data"},
		{"system", "Memory leak detected in service-payment"},
		{"", "Missing source field"},          // inválido
		{"unknown", "Unknown source type"},    // inválido
		{"sensor", "Hi"},                      // inválido
	}

	for _, sample := range sampleAlarms {
		select {
		case <-ctx.Done():
			return
		default:
			alarm := producer.Produce(sample.source, sample.message)

			if err := kafkaProducer.Send(ctx, alarm); err != nil {
				log.Printf("❌ Error sending alarm: %v", err)
				continue
			}

			fmt.Printf("📤 Produced: [%s] %s\n", alarm.Source, truncate(alarm.Message, 40))
			time.Sleep(500 * time.Millisecond) // Simula intervalo entre alarmes
		}
	}

	fmt.Println()
	fmt.Println("✅ All sample alarms produced")
	fmt.Println("Press Ctrl+C to exit or keep running to produce more...")

	// Mantém rodando para demonstração
	<-ctx.Done()
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}
