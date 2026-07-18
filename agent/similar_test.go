package main

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"strings"
	"testing"
)

// Синтетический каталог: значения подобраны так, чтобы сходство считалось точно.
var testCatalog = Catalog{
	"u1": {"a": 1, "b": 1},
	"u2": {"a": 1, "b": 1}, // полностью совпадает с u1 -> сходство 1.0
	"u3": {"a": 1},         // частичное пересечение -> 1/sqrt(2)
	"u4": {"c": 1},         // пересечения нет -> 0, в выдачу не попадает
}

func TestCosineSimilarity(t *testing.T) {
	tests := []struct {
		name string
		a, b map[string]float64
		want float64
	}{
		{"identical", map[string]float64{"a": 1, "b": 1}, map[string]float64{"a": 1, "b": 1}, 1.0},
		{"orthogonal", map[string]float64{"a": 1}, map[string]float64{"b": 1}, 0.0},
		{"partial", map[string]float64{"a": 1, "b": 1}, map[string]float64{"a": 1}, 1 / math.Sqrt2},
		{"empty_first", map[string]float64{}, map[string]float64{"a": 1}, 0.0},
		{"empty_both", map[string]float64{}, map[string]float64{}, 0.0},
		{"scaled", map[string]float64{"a": 2, "b": 2}, map[string]float64{"a": 1, "b": 1}, 1.0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := cosineSimilarity(tt.a, tt.b)
			if math.Abs(got-tt.want) > 1e-9 {
				t.Errorf("cosineSimilarity() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFindSimilar(t *testing.T) {
	tests := []struct {
		name      string
		userID    string
		topN      int
		wantIDs   []string
		wantErr   error
		wantFirst float64
	}{
		{"neighbours_sorted", "u1", 5, []string{"u2", "u3"}, nil, 1.0},
		{"top_n_limits", "u1", 1, []string{"u2"}, nil, 1.0},
		{"zero_top_n_uses_default", "u1", 0, []string{"u2", "u3"}, nil, 1.0},
		{"unknown_user", "nope", 3, nil, ErrUnknownUser, 0},
		{"negative_top_n", "u1", -1, nil, ErrInvalidTopN, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := FindSimilar(testCatalog, tt.userID, tt.topN)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err = %v", err)
			}
			if len(got) != len(tt.wantIDs) {
				t.Fatalf("got %d neighbours %+v, want %d", len(got), got, len(tt.wantIDs))
			}
			for i, want := range tt.wantIDs {
				if got[i].UserID != want {
					t.Errorf("neighbour[%d] = %s, want %s", i, got[i].UserID, want)
				}
			}
			if math.Abs(got[0].Similarity-tt.wantFirst) > 1e-9 {
				t.Errorf("first similarity = %v, want %v", got[0].Similarity, tt.wantFirst)
			}
		})
	}
}

func TestFindSimilarExcludesSelfAndStrangers(t *testing.T) {
	got, err := FindSimilar(testCatalog, "u1", MaxTopN)
	if err != nil {
		t.Fatalf("unexpected err = %v", err)
	}
	for _, neighbour := range got {
		if neighbour.UserID == "u1" {
			t.Error("пользователь попал в собственные соседи")
		}
		if neighbour.UserID == "u4" {
			t.Error("пользователь без пересечения интересов попал в выдачу")
		}
		if neighbour.Similarity <= 0 {
			t.Errorf("нулевое сходство в выдаче: %+v", neighbour)
		}
	}
}

func TestFindSimilarIsSortedDescending(t *testing.T) {
	got, err := FindSimilar(testCatalog, "u1", MaxTopN)
	if err != nil {
		t.Fatalf("unexpected err = %v", err)
	}
	for i := 1; i < len(got); i++ {
		if got[i-1].Similarity < got[i].Similarity {
			t.Errorf("порядок нарушен: %+v", got)
		}
	}
}

func TestFindSimilarCapsTopN(t *testing.T) {
	got, err := FindSimilar(testCatalog, "u1", MaxTopN+100)
	if err != nil {
		t.Fatalf("unexpected err = %v", err)
	}
	if len(got) > MaxTopN {
		t.Errorf("выдача %d превышает MaxTopN=%d", len(got), MaxTopN)
	}
}

func TestHandleTask(t *testing.T) {
	tests := []struct {
		name        string
		body        string
		wantSuccess bool
		wantTaskID  string
		wantErrPart string
	}{
		{
			name:        "valid",
			body:        `{"id":"t-1","type":"similar_users","payload":{"user_id":"u1","top_n":2}}`,
			wantSuccess: true,
			wantTaskID:  "t-1",
		},
		{
			name:        "unknown_user",
			body:        `{"id":"t-2","type":"similar_users","payload":{"user_id":"ghost","top_n":2}}`,
			wantSuccess: false,
			wantTaskID:  "t-2",
			wantErrPart: "unknown user",
		},
		{
			name:        "negative_top_n",
			body:        `{"id":"t-3","type":"similar_users","payload":{"user_id":"u1","top_n":-5}}`,
			wantSuccess: false,
			wantTaskID:  "t-3",
			wantErrPart: "top_n",
		},
		{
			name:        "broken_json",
			body:        `{"id":"t-4",`,
			wantSuccess: false,
			wantErrPart: "invalid task json",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, ok := HandleTask(testCatalog, "agent-test", []byte(tt.body))
			if ok != tt.wantSuccess {
				t.Fatalf("HandleTask ok = %v, want %v", ok, tt.wantSuccess)
			}

			var result Result
			if err := json.Unmarshal(raw, &result); err != nil {
				t.Fatalf("ответ агента невалиден: %v (%s)", err, raw)
			}
			if result.Success != tt.wantSuccess {
				t.Fatalf("success = %v, want %v (error=%q)", result.Success, tt.wantSuccess, result.Error)
			}
			if result.Agent != "agent-test" {
				t.Errorf("agent = %q, want agent-test", result.Agent)
			}
			if tt.wantTaskID != "" && result.TaskID != tt.wantTaskID {
				t.Errorf("task_id = %q, want %q", result.TaskID, tt.wantTaskID)
			}
			if tt.wantSuccess && len(result.Output) == 0 {
				t.Error("успешный ответ без соседей")
			}
			if tt.wantErrPart != "" && !strings.Contains(result.Error, tt.wantErrPart) {
				t.Errorf("error = %q, want substring %q", result.Error, tt.wantErrPart)
			}
		})
	}
}

func TestLoadCatalog(t *testing.T) {
	t.Run("real_file", func(t *testing.T) {
		catalog, err := loadCatalog("catalog.json")
		if err != nil {
			t.Fatalf("не удалось прочитать catalog.json: %v", err)
		}
		if len(catalog) < 3 {
			t.Errorf("в каталоге всего %d пользователей", len(catalog))
		}
	})

	t.Run("missing_file", func(t *testing.T) {
		if _, err := loadCatalog("no-such-file.json"); err == nil {
			t.Error("ожидалась ошибка на отсутствующем файле")
		}
	})

	t.Run("broken_json", func(t *testing.T) {
		path := writeTemp(t, `{"u1": `)
		if _, err := loadCatalog(path); err == nil {
			t.Error("ожидалась ошибка на битом JSON")
		}
	})

	t.Run("empty_catalog", func(t *testing.T) {
		path := writeTemp(t, `{}`)
		if _, err := loadCatalog(path); err == nil {
			t.Error("пустой каталог должен считаться ошибкой")
		}
	})
}

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	path := t.TempDir() + "/catalog.json"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("не удалось создать временный файл: %v", err)
	}
	return path
}
