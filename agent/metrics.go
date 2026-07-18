package main

import (
	"io"
	"log/slog"
	"os"
	"sync/atomic"
)

// Metrics — счётчики обработанных задач. Значения атомарные: обработчики NATS
// вызываются из нескольких горутин одновременно.
type Metrics struct {
	processed atomic.Int64
	failed    atomic.Int64
}

// RecordSuccess отмечает успешно обработанную задачу.
func (m *Metrics) RecordSuccess() {
	m.processed.Add(1)
}

// RecordFailure отмечает задачу, завершившуюся ошибкой.
// Такая задача тоже считается обработанной.
func (m *Metrics) RecordFailure() {
	m.processed.Add(1)
	m.failed.Add(1)
}

// Snapshot возвращает текущие значения счётчиков.
func (m *Metrics) Snapshot() (processed int64, failed int64) {
	return m.processed.Load(), m.failed.Load()
}

// setupLogger настраивает структурированный логгер с уровнями.
// Пишет и в консоль, и в файл, если путь задан.
func setupLogger(agentID, logPath string) (*slog.Logger, io.Closer, error) {
	var writer io.Writer = os.Stdout
	var closer io.Closer

	if logPath != "" {
		file, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return nil, nil, err
		}
		writer = io.MultiWriter(os.Stdout, file)
		closer = file
	}

	handler := slog.NewTextHandler(writer, &slog.HandlerOptions{Level: slog.LevelInfo})
	logger := slog.New(handler).With("agent", agentID)
	return logger, closer, nil
}
