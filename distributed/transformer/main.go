package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/pipeline-lab/pkg/domain"
	"github.com/pipeline-lab/pkg/filters"
	"github.com/pipeline-lab/pkg/kafka"
)

func main() {
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println("         DISTRIBUTED PIPELINE - TRANSFORMER SERVICE")
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println()
	fmt.Println("Role: Third filter in the pipeline")
	fmt.Println("Input: Kafka topic 'alarms.validated'")
	fmt.Println("Output: Kafka topic 'alarms.enriched'")
	fmt.Println()

	// Configuração
	brokers := []string{getEnv("KAFKA_BROKERS", "localhost:9092")}
	groupID := getEnv("KAFKA_GROUP_ID", "transformer-group")

	// Cria o filtro transformador
	transformer := filters.NewTransformer()

	// Cria consumidor e produtor Kafka
	consumer := kafka.NewConsumer(brokers, kafka.TopicValidatedAlarms, groupID)
	defer consumer.Close()

	producer := kafka.NewProducer(brokers, kafka.TopicEnrichedAlarms)
	defer producer.Close()

	// Context para shutdown gracioso
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Captura sinais de término
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		fmt.Println("\n⏹️  Shutting down transformer...")
		cancel()
	}()

	fmt.Println("🚀 Transformer started. Waiting for validated alarms...")
	fmt.Println()

	// Handler que processa cada alarme
	handler := func(alarm *domain.Alarm) error {
		// Só processa alarmes válidos
		if !alarm.IsValid {
			fmt.Printf("⏭️  Skipping invalid alarm: %s\n", alarm.ID)
			// Ainda envia para o próximo estágio para manter rastreabilidade
			return producer.Send(ctx, alarm)
		}

		// Processa com o filtro transformador
		processed, err := transformer.Process(alarm)
		if err != nil {
			return err
		}

		// Log do enriquecimento
		fmt.Printf("🔄 Enriched: [%s] Severity=%s, Category=%s, Priority=%d/10\n",
			truncate(processed.Message, 30),
			processed.Severity,
			processed.Category,
			processed.Priority)

		// Envia para o próximo estágio
		return producer.Send(ctx, processed)
	}

	// Inicia consumo
	if err := consumer.Consume(ctx, handler); err != nil {
		log.Printf("Consumer error: %v", err)
	}

	fmt.Println("✅ Transformer stopped")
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
