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
	logPath := flag.String("log", "", "файл для логов (по умолчанию только консоль)")
	flag.Parse()

	logger, closer, err := setupLogger(*agentID, *logPath)
	if err != nil {
		log.Fatalf("не удалось открыть файл логов %s: %v", *logPath, err)
	}
	if closer != nil {
		defer closer.Close()
	}

	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = nats.DefaultURL
	}

	catalog, err := loadCatalog(*catalogPath)
	if err != nil {
		logger.Error("не удалось загрузить каталог", "path", *catalogPath, "error", err)
		os.Exit(1)
	}
	logger.Info("каталог загружен", "users", len(catalog), "path", *catalogPath)

	// Агент может стартовать раньше брокера (docker-compose, локальный запуск),
	// поэтому подключение переживает недоступность NATS и восстанавливается само.
	nc, err := nats.Connect(natsURL,
		nats.Name(*agentID),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			logger.Error("соединение с NATS потеряно", "error", err)
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			logger.Info("переподключение к NATS", "url", c.ConnectedUrl())
		}),
	)
	if err != nil {
		logger.Error("подключение к NATS не удалось", "url", natsURL, "error", err)
		os.Exit(1)
	}
	defer nc.Close()

	metrics := &Metrics{}

	sub, err := nc.QueueSubscribe(SubjectSimilarFind, QueueGroup, func(msg *nats.Msg) {
		started := time.Now()
		response, ok := HandleTask(catalog, *agentID, msg.Data)

		if ok {
			metrics.RecordSuccess()
		} else {
			metrics.RecordFailure()
		}
		processed, failed := metrics.Snapshot()

		if ok {
			logger.Info("задача обработана",
				"duration_ms", time.Since(started).Milliseconds(),
				"processed_total", processed)
		} else {
			logger.Error("задача завершилась ошибкой",
				"duration_ms", time.Since(started).Milliseconds(),
				"processed_total", processed,
				"failed_total", failed,
				"response", string(response))
		}

		if err := msg.Respond(response); err != nil {
			logger.Error("не удалось отправить ответ", "error", err)
		}
	})
	if err != nil {
		logger.Error("подписка не удалась", "subject", SubjectSimilarFind, "error", err)
		os.Exit(1)
	}
	logger.Info("агент запущен",
		"subject", SubjectSimilarFind, "queue", QueueGroup, "nats", natsURL)

	waitForShutdown()

	if err := sub.Drain(); err != nil {
		logger.Error("drain подписки", "error", err)
	}
	processed, failed := metrics.Snapshot()
	logger.Info("агент остановлен", "processed_total", processed, "failed_total", failed)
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
