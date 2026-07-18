package main

import (
	"encoding/json"
	"errors"
	"math"
	"sort"
)

// MaxTopN ограничивает размер выдачи: один запрос не должен выгребать
// весь каталог.
const MaxTopN = 50

// DefaultTopN используется, если запрос не задал top_n.
const DefaultTopN = 3

var (
	// ErrUnknownUser — неизвестный пользователь. Возвращаем ошибку, а не
	// пустой список: молчаливая пустота маскирует опечатку в идентификаторе.
	ErrUnknownUser = errors.New("unknown user")
	// ErrInvalidTopN — некорректное значение top_n.
	ErrInvalidTopN = errors.New("top_n must not be negative")
)

// Catalog — оценки пользователей: user_id -> item_id -> оценка.
type Catalog map[string]map[string]float64

// SimilarUser — найденный сосед и мера сходства с целевым пользователем.
type SimilarUser struct {
	UserID     string  `json:"user_id"`
	Similarity float64 `json:"similarity"`
}

// Request — полезная нагрузка задачи для агента.
type Request struct {
	UserID string `json:"user_id"`
	TopN   int    `json:"top_n"`
}

// Task — задача, приходящая от оркестратора.
type Task struct {
	ID      string  `json:"id"`
	Type    string  `json:"type"`
	Payload Request `json:"payload"`
}

// Result — ответ агента оркестратору.
type Result struct {
	TaskID  string        `json:"task_id"`
	Agent   string        `json:"agent"`
	Success bool          `json:"success"`
	Output  []SimilarUser `json:"output,omitempty"`
	Error   string        `json:"error,omitempty"`
}

// cosineSimilarity считает косинусное сходство двух векторов оценок.
func cosineSimilarity(a, b map[string]float64) float64 {
	var dot, normA, normB float64
	for item, ratingA := range a {
		normA += ratingA * ratingA
		if ratingB, ok := b[item]; ok {
			dot += ratingA * ratingB
		}
	}
	for _, ratingB := range b {
		normB += ratingB * ratingB
	}
	if normA == 0 || normB == 0 {
		return 0
	}
	return dot / (math.Sqrt(normA) * math.Sqrt(normB))
}

// FindSimilar возвращает до topN ближайших соседей пользователя.
// Чистая функция: не знает ни про NATS, ни про JSON.
func FindSimilar(catalog Catalog, userID string, topN int) ([]SimilarUser, error) {
	if topN < 0 {
		return nil, ErrInvalidTopN
	}
	if topN == 0 {
		topN = DefaultTopN
	}
	if topN > MaxTopN {
		topN = MaxTopN
	}

	target, ok := catalog[userID]
	if !ok {
		return nil, ErrUnknownUser
	}

	neighbours := make([]SimilarUser, 0, len(catalog))
	for id, ratings := range catalog {
		if id == userID {
			continue // сам пользователь не может быть себе соседом
		}
		similarity := cosineSimilarity(target, ratings)
		if similarity <= 0 {
			continue // нулевое пересечение интересов — это шум, а не сосед
		}
		neighbours = append(neighbours, SimilarUser{UserID: id, Similarity: similarity})
	}

	sort.Slice(neighbours, func(i, j int) bool {
		if neighbours[i].Similarity != neighbours[j].Similarity {
			return neighbours[i].Similarity > neighbours[j].Similarity
		}
		// При равном сходстве — по идентификатору, чтобы порядок был
		// детерминированным (обход map в Go не упорядочен).
		return neighbours[i].UserID < neighbours[j].UserID
	})

	if len(neighbours) > topN {
		neighbours = neighbours[:topN]
	}
	return neighbours, nil
}

// HandleTask разбирает задачу, выполняет её и возвращает готовый JSON-ответ
// вместе с признаком успеха (нужен для метрик и логирования).
// Отделена от сети, поэтому тестируется без запущенного NATS.
func HandleTask(catalog Catalog, agentID string, data []byte) ([]byte, bool) {
	var task Task
	if err := json.Unmarshal(data, &task); err != nil {
		return mustMarshal(Result{
			Agent:   agentID,
			Success: false,
			Error:   "invalid task json: " + err.Error(),
		}), false
	}

	neighbours, err := FindSimilar(catalog, task.Payload.UserID, task.Payload.TopN)
	if err != nil {
		return mustMarshal(Result{
			TaskID:  task.ID,
			Agent:   agentID,
			Success: false,
			Error:   err.Error(),
		}), false
	}

	return mustMarshal(Result{
		TaskID:  task.ID,
		Agent:   agentID,
		Success: true,
		Output:  neighbours,
	}), true
}

// mustMarshal сериализует ответ. Структура Result заведомо сериализуема,
// поэтому ошибка здесь означала бы дефект кода, а не входных данных.
func mustMarshal(result Result) []byte {
	data, err := json.Marshal(result)
	if err != nil {
		// Аварийный ответ, который точно сериализуется.
		return []byte(`{"success":false,"error":"failed to encode result"}`)
	}
	return data
}
