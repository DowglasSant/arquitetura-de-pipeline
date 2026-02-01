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
	fmt.Println("          DISTRIBUTED PIPELINE - VALIDATOR SERVICE")
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println()
	fmt.Println("Role: Second filter in the pipeline")
	fmt.Println("Input: Kafka topic 'alarms.raw'")
	fmt.Println("Output: Kafka topic 'alarms.validated'")
	fmt.Println()

	// Configuração
	brokers := []string{getEnv("KAFKA_BROKERS", "localhost:9092")}
	groupID := getEnv("KAFKA_GROUP_ID", "validator-group")

	// Cria o filtro validador
	validator := filters.NewValidator()

	// Cria consumidor e produtor Kafka
	consumer := kafka.NewConsumer(brokers, kafka.TopicRawAlarms, groupID)
	defer consumer.Close()

	producer := kafka.NewProducer(brokers, kafka.TopicValidatedAlarms)
	defer producer.Close()

	// Context para shutdown gracioso
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Captura sinais de término
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		fmt.Println("\n⏹️  Shutting down validator...")
		cancel()
	}()

	fmt.Println("🚀 Validator started. Waiting for alarms...")
	fmt.Println()

	// Handler que processa cada alarme
	handler := func(alarm *domain.Alarm) error {
		// Processa com o filtro validador
		processed, err := validator.Process(alarm)
		if err != nil {
			return err
		}

		// Log do resultado
		if processed.IsValid {
			fmt.Printf("✅ Valid: [%s] %s\n", processed.Source, truncate(processed.Message, 40))
		} else {
			fmt.Printf("❌ Invalid: [%s] %s - Errors: %v\n",
				processed.Source, truncate(processed.Message, 30), processed.ValidationErrors)
		}

		// Envia para o próximo estágio
		return producer.Send(ctx, processed)
	}

	// Inicia consumo
	if err := consumer.Consume(ctx, handler); err != nil {
		log.Printf("Consumer error: %v", err)
	}

	fmt.Println("✅ Validator stopped")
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
