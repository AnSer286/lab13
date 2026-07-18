// Агент "поиск похожих пользователей" мультиагентной системы рекомендаций
// (ЛР 13, вариант 4). Подписывается на очередь NATS, принимает JSON-задачу,
// считает ближайших соседей и отвечает результатом.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	// SubjectSimilarFind — тема, в которую оркестратор шлёт задачи.
	SubjectSimilarFind = "agents.similar.find"
	// QueueGroup — очередь: NATS отдаёт задачу ровно одному участнику группы,
	// поэтому несколько экземпляров агента делят нагрузку (задание 7).
	QueueGroup = "similar-workers"
)

func main() {
	agentID := flag.String("id", defaultAgentID(), "идентификатор экземпляра агента")
	catalogPath := flag.String("catalog", "catalog.json", "путь к JSON-каталогу оценок")
	flag.Parse()

	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = nats.DefaultURL
	}

	catalog, err := loadCatalog(*catalogPath)
	if err != nil {
		log.Fatalf("[%s] не удалось загрузить каталог: %v", *agentID, err)
	}
	log.Printf("[%s] каталог загружен: пользователей %d", *agentID, len(catalog))

	// Агент может стартовать раньше брокера (docker-compose, локальный запуск),
	// поэтому подключение переживает недоступность NATS и восстанавливается само.
	nc, err := nats.Connect(natsURL,
		nats.Name(*agentID),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Printf("[%s] соединение с NATS потеряно: %v", *agentID, err)
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			log.Printf("[%s] переподключение к NATS: %s", *agentID, c.ConnectedUrl())
		}),
	)
	if err != nil {
		log.Fatalf("[%s] подключение к NATS %s: %v", *agentID, natsURL, err)
	}
	defer nc.Close()

	sub, err := nc.QueueSubscribe(SubjectSimilarFind, QueueGroup, func(msg *nats.Msg) {
		response := HandleTask(catalog, *agentID, msg.Data)
		if err := msg.Respond(response); err != nil {
			log.Printf("[%s] не удалось отправить ответ: %v", *agentID, err)
		}
	})
	if err != nil {
		log.Fatalf("[%s] подписка на %s: %v", *agentID, SubjectSimilarFind, err)
	}
	log.Printf("[%s] слушает %s (очередь %s) на %s", *agentID, SubjectSimilarFind, QueueGroup, natsURL)

	waitForShutdown()

	if err := sub.Drain(); err != nil {
		log.Printf("[%s] drain подписки: %v", *agentID, err)
	}
	log.Printf("[%s] остановлен", *agentID)
}

// waitForShutdown блокируется до SIGINT/SIGTERM.
func waitForShutdown() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	<-signals
}

// loadCatalog читает каталог оценок из JSON-файла.
func loadCatalog(path string) (Catalog, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var catalog Catalog
	if err := json.Unmarshal(data, &catalog); err != nil {
		return nil, fmt.Errorf("разбор %s: %w", path, err)
	}
	if len(catalog) == 0 {
		return nil, fmt.Errorf("каталог %s пуст", path)
	}
	return catalog, nil
}

// defaultAgentID различает экземпляры на одной машине: имя хоста плюс PID.
func defaultAgentID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "agent"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}
