package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestMetricsCounters(t *testing.T) {
	var metrics Metrics

	processed, failed := metrics.Snapshot()
	if processed != 0 || failed != 0 {
		t.Fatalf("новые счётчики = (%d, %d), want (0, 0)", processed, failed)
	}

	metrics.RecordSuccess()
	metrics.RecordSuccess()
	metrics.RecordFailure()

	processed, failed = metrics.Snapshot()
	if processed != 3 {
		t.Errorf("processed = %d, want 3 (ошибка тоже обработана)", processed)
	}
	if failed != 1 {
		t.Errorf("failed = %d, want 1", failed)
	}
}

func TestMetricsAreConcurrencySafe(t *testing.T) {
	// Обработчики NATS вызываются из нескольких горутин, поэтому счётчики
	// обязаны выдерживать параллельные записи.
	var metrics Metrics
	const goroutines = 50
	const perGoroutine = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(index int) {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				if index%2 == 0 {
					metrics.RecordSuccess()
				} else {
					metrics.RecordFailure()
				}
			}
		}(i)
	}
	wg.Wait()

	processed, failed := metrics.Snapshot()
	wantProcessed := int64(goroutines * perGoroutine)
	wantFailed := int64(goroutines / 2 * perGoroutine)
	if processed != wantProcessed {
		t.Errorf("processed = %d, want %d", processed, wantProcessed)
	}
	if failed != wantFailed {
		t.Errorf("failed = %d, want %d", failed, wantFailed)
	}
}

func TestSetupLoggerWritesToConsoleOnly(t *testing.T) {
	logger, closer, err := setupLogger("agent-x", "")
	if err != nil {
		t.Fatalf("setupLogger: %v", err)
	}
	if closer != nil {
		t.Error("без файла закрывать нечего, closer должен быть nil")
	}
	if logger == nil {
		t.Fatal("logger не создан")
	}
}

func TestSetupLoggerWritesToFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.log")

	logger, closer, err := setupLogger("agent-file", path)
	if err != nil {
		t.Fatalf("setupLogger: %v", err)
	}
	if closer == nil {
		t.Fatal("файл открыт, но closer не возвращён — файл утечёт")
	}

	logger.Info("проверка записи", "answer", 42)
	logger.Error("проверка ошибки", "reason", "тест")

	if err := closer.Close(); err != nil {
		t.Fatalf("закрытие файла логов: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("чтение файла логов: %v", err)
	}
	content := string(data)

	for _, want := range []string{"level=INFO", "level=ERROR", "agent=agent-file", "answer=42"} {
		if !strings.Contains(content, want) {
			t.Errorf("в логе нет %q. Содержимое:\n%s", want, content)
		}
	}
}

func TestSetupLoggerReportsBadPath(t *testing.T) {
	// Каталога не существует — файл открыть нельзя, ошибка должна вернуться.
	badPath := filepath.Join(t.TempDir(), "no-such-dir", "agent.log")
	if _, _, err := setupLogger("agent-bad", badPath); err == nil {
		t.Error("ожидалась ошибка на недоступном пути")
	}
}
