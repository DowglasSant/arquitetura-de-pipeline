package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/pipeline-lab/pkg/domain"
	"github.com/pipeline-lab/pkg/kafka"
)

var (
	totalProcessed int64
	validCount     int64
	invalidCount   int64
)

func main() {
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println("          DISTRIBUTED PIPELINE - CONSUMER SERVICE")
	fmt.Println("════════════════════════════════════════════════════════════════")
	fmt.Println()
	fmt.Println("Role: Final filter in the pipeline")
	fmt.Println("Input: Kafka topic 'alarms.enriched'")
	fmt.Println("Output: Persistence (file) and notifications")
	fmt.Println()

	// Configuração
	brokers := []string{getEnv("KAFKA_BROKERS", "localhost:9092")}
	groupID := getEnv("KAFKA_GROUP_ID", "consumer-group")
	outputFile := getEnv("OUTPUT_FILE", "processed_alarms.jsonl")

	// Cria consumidor Kafka
	consumer := kafka.NewConsumer(brokers, kafka.TopicEnrichedAlarms, groupID)
	defer consumer.Close()

	// Abre arquivo de saída
	file, err := os.OpenFile(outputFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatalf("Failed to open output file: %v", err)
	}
	defer file.Close()

	// Context para shutdown gracioso
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Captura sinais de término
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		fmt.Println("\n⏹️  Shutting down consumer...")
		cancel()
	}()

	// Goroutine para mostrar estatísticas periodicamente
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				printStats()
			}
		}
	}()

	fmt.Println("🚀 Consumer started. Waiting for enriched alarms...")
	fmt.Println()

	// Handler que processa cada alarme
	handler := func(alarm *domain.Alarm) error {
		now := time.Now()
		alarm.ProcessedAt = &now
		alarm.StoredIn = "file:" + outputFile

		// Persiste no arquivo
		data, err := json.Marshal(alarm)
		if err != nil {
			return err
		}

		if _, err := file.WriteString(string(data) + "\n"); err != nil {
			return err
		}

		// Atualiza contadores
		atomic.AddInt64(&totalProcessed, 1)
		if alarm.IsValid {
			atomic.AddInt64(&validCount, 1)
		} else {
			atomic.AddInt64(&invalidCount, 1)
		}

		// Log do processamento
		printAlarm(alarm)

		return nil
	}

	// Inicia consumo
	if err := consumer.Consume(ctx, handler); err != nil {
		log.Printf("Consumer error: %v", err)
	}

	// Estatísticas finais
	fmt.Println()
	printStats()
	fmt.Println("✅ Consumer stopped")
}

func printAlarm(alarm *domain.Alarm) {
	fmt.Println()
	fmt.Println("┌──────────────────────────────────────────────────────────────┐")
	fmt.Println("│                     ALARM PROCESSED                          │")
	fmt.Println("├──────────────────────────────────────────────────────────────┤")
	fmt.Printf("│ ID:       %-50s │\n", truncate(alarm.ID, 50))
	fmt.Printf("│ Source:   %-50s │\n", alarm.Source)
	fmt.Printf("│ Message:  %-50s │\n", truncate(alarm.Message, 50))
	fmt.Printf("│ Valid:    %-50t │\n", alarm.IsValid)

	if alarm.IsValid {
		fmt.Printf("│ Severity: %-50s │\n", alarm.Severity)
		fmt.Printf("│ Category: %-50s │\n", alarm.Category)
		fmt.Printf("│ Priority: %-50s │\n", fmt.Sprintf("%d/10", alarm.Priority))
		fmt.Printf("│ Tags:     %-50s │\n", truncate(fmt.Sprintf("%v", alarm.Tags), 50))
	} else {
		fmt.Printf("│ Errors:   %-50s │\n", truncate(fmt.Sprintf("%v", alarm.ValidationErrors), 50))
	}

	fmt.Printf("│ Stored:   %-50s │\n", alarm.StoredIn)
	fmt.Println("└──────────────────────────────────────────────────────────────┘")
}

func printStats() {
	total := atomic.LoadInt64(&totalProcessed)
	valid := atomic.LoadInt64(&validCount)
	invalid := atomic.LoadInt64(&invalidCount)

	fmt.Println()
	fmt.Println("📊 Statistics:")
	fmt.Printf("   Total processed: %d | Valid: %d | Invalid: %d\n", total, valid, invalid)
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
