package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/pipeline-lab/pkg/domain"
	"github.com/segmentio/kafka-go"
)

// Topics define os tópicos Kafka (canais do pipeline)
const (
	TopicRawAlarms       = "alarms.raw"        // Producer -> Validator
	TopicValidatedAlarms = "alarms.validated"  // Validator -> Transformer
	TopicEnrichedAlarms  = "alarms.enriched"   // Transformer -> Consumer
)

// Config contém configurações do Kafka
type Config struct {
	Brokers []string
	GroupID string
}

// DefaultConfig retorna configuração padrão
func DefaultConfig() *Config {
	return &Config{
		Brokers: []string{"localhost:9092"},
		GroupID: "pipeline-group",
	}
}

// Producer encapsula um kafka writer
type Producer struct {
	writer *kafka.Writer
	topic  string
}

// NewProducer cria um novo produtor Kafka
func NewProducer(brokers []string, topic string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.LeastBytes{},
			BatchTimeout: 10 * time.Millisecond,
		},
		topic: topic,
	}
}

// Send envia um alarme para o tópico
func (p *Producer) Send(ctx context.Context, alarm *domain.Alarm) error {
	data, err := json.Marshal(alarm)
	if err != nil {
		return fmt.Errorf("failed to marshal alarm: %w", err)
	}

	err = p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(alarm.ID),
		Value: data,
	})
	if err != nil {
		return fmt.Errorf("failed to send message: %w", err)
	}

	log.Printf("[Kafka] Sent to %s: %s", p.topic, alarm.ID)
	return nil
}

// Close fecha o produtor
func (p *Producer) Close() error {
	return p.writer.Close()
}

// Consumer encapsula um kafka reader
type Consumer struct {
	reader  *kafka.Reader
	topic   string
	groupID string
}

// NewConsumer cria um novo consumidor Kafka
func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          topic,
			GroupID:        groupID,
			MinBytes:       1,
			MaxBytes:       10e6,
			MaxWait:        500 * time.Millisecond,
			StartOffset:    kafka.FirstOffset,
			CommitInterval: time.Second,
		}),
		topic:   topic,
		groupID: groupID,
	}
}

// Consume lê mensagens e chama o handler para cada uma
func (c *Consumer) Consume(ctx context.Context, handler func(*domain.Alarm) error) error {
	log.Printf("[Kafka] Consuming from %s (group: %s)", c.topic, c.groupID)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			msg, err := c.reader.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return nil // Context cancelled
				}
				log.Printf("[Kafka] Error reading message: %v", err)
				continue
			}

			var alarm domain.Alarm
			if err := json.Unmarshal(msg.Value, &alarm); err != nil {
				log.Printf("[Kafka] Error unmarshaling message: %v", err)
				continue
			}

			log.Printf("[Kafka] Received from %s: %s", c.topic, alarm.ID)

			if err := handler(&alarm); err != nil {
				log.Printf("[Kafka] Error handling message: %v", err)
				continue
			}
		}
	}
}

// Close fecha o consumidor
func (c *Consumer) Close() error {
	return c.reader.Close()
}

// CreateTopics cria os tópicos necessários
func CreateTopics(brokers []string) error {
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		return fmt.Errorf("failed to connect to kafka: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("failed to get controller: %w", err)
	}

	controllerConn, err := kafka.Dial("tcp", fmt.Sprintf("%s:%d", controller.Host, controller.Port))
	if err != nil {
		return fmt.Errorf("failed to connect to controller: %w", err)
	}
	defer controllerConn.Close()

	topics := []kafka.TopicConfig{
		{Topic: TopicRawAlarms, NumPartitions: 3, ReplicationFactor: 1},
		{Topic: TopicValidatedAlarms, NumPartitions: 3, ReplicationFactor: 1},
		{Topic: TopicEnrichedAlarms, NumPartitions: 3, ReplicationFactor: 1},
	}

	err = controllerConn.CreateTopics(topics...)
	if err != nil {
		return fmt.Errorf("failed to create topics: %w", err)
	}

	log.Println("[Kafka] Topics created successfully")
	return nil
}
