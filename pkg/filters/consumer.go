package filters

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/pipeline-lab/pkg/domain"
)

// Consumer é o filtro final do pipeline
// Responsável por persistir/notificar sobre os alarmes processados
type Consumer struct {
	storage     map[string]*domain.Alarm
	storageMu   sync.RWMutex
	outputFile  string
	enablePrint bool
}

func NewConsumer(outputFile string, enablePrint bool) *Consumer {
	return &Consumer{
		storage:     make(map[string]*domain.Alarm),
		outputFile:  outputFile,
		enablePrint: enablePrint,
	}
}

func (c *Consumer) Name() string {
	return "Consumer"
}

// Process persiste o alarme e marca como processado
func (c *Consumer) Process(alarm *domain.Alarm) (*domain.Alarm, error) {
	now := time.Now()
	alarm.ProcessedAt = &now

	// Armazena em memória
	c.storageMu.Lock()
	c.storage[alarm.ID] = alarm
	c.storageMu.Unlock()
	alarm.StoredIn = "memory"

	// Se tiver arquivo de saída, persiste também
	if c.outputFile != "" {
		if err := c.appendToFile(alarm); err != nil {
			return alarm, fmt.Errorf("failed to persist alarm: %w", err)
		}
		alarm.StoredIn = "memory,file:" + c.outputFile
	}

	// Se print estiver habilitado, mostra o alarme
	if c.enablePrint {
		c.printAlarm(alarm)
	}

	return alarm, nil
}

func (c *Consumer) appendToFile(alarm *domain.Alarm) error {
	f, err := os.OpenFile(c.outputFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	data, err := json.Marshal(alarm)
	if err != nil {
		return err
	}

	_, err = f.WriteString(string(data) + "\n")
	return err
}

func (c *Consumer) printAlarm(alarm *domain.Alarm) {
	fmt.Printf("\n══════════════════════════════════════════════════════════════\n")
	fmt.Printf("  ALARM PROCESSED\n")
	fmt.Printf("══════════════════════════════════════════════════════════════\n")
	fmt.Printf("  ID:         %s\n", alarm.ID)
	fmt.Printf("  Source:     %s\n", alarm.Source)
	fmt.Printf("  Message:    %s\n", alarm.Message)
	fmt.Printf("  Valid:      %t\n", alarm.IsValid)

	if alarm.IsValid {
		fmt.Printf("  Severity:   %s\n", alarm.Severity)
		fmt.Printf("  Category:   %s\n", alarm.Category)
		fmt.Printf("  Priority:   %d/10\n", alarm.Priority)
		fmt.Printf("  Tags:       %v\n", alarm.Tags)
	} else {
		fmt.Printf("  Errors:     %v\n", alarm.ValidationErrors)
	}

	fmt.Printf("  Stored In:  %s\n", alarm.StoredIn)
	fmt.Printf("  Processed:  %s\n", alarm.ProcessedAt.Format(time.RFC3339))
	fmt.Printf("══════════════════════════════════════════════════════════════\n")
}

// GetAll retorna todos os alarmes armazenados
func (c *Consumer) GetAll() []*domain.Alarm {
	c.storageMu.RLock()
	defer c.storageMu.RUnlock()

	alarms := make([]*domain.Alarm, 0, len(c.storage))
	for _, alarm := range c.storage {
		alarms = append(alarms, alarm)
	}
	return alarms
}

// GetByID retorna um alarme específico
func (c *Consumer) GetByID(id string) (*domain.Alarm, bool) {
	c.storageMu.RLock()
	defer c.storageMu.RUnlock()

	alarm, ok := c.storage[id]
	return alarm, ok
}

// Count retorna o número de alarmes armazenados
func (c *Consumer) Count() int {
	c.storageMu.RLock()
	defer c.storageMu.RUnlock()
	return len(c.storage)
}
