package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type Transaction struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	Amount    float64   `json:"amount"`
	Currency  string    `json:"currency"`
	Type      string    `json:"type"`
	Status    string    `json:"status"`
}

func generator(ctx context.Context, wg *sync.WaitGroup, prefix string, out chan<- Transaction) {
	defer wg.Done()
	types := []string{"transfer", "payment", "withdrawal", "deposit"}
	currencies := []string{"RUB", "USD", "EUR", "GBP"}
	accounts := []string{"ACC1001", "ACC1002", "ACC1003", "ACC2001", "ACC2002"}
	counter := 0

	for {
		select {
		case <-ctx.Done():
			log.Printf("[%s] Завершаю работу, сгенерировано %d транзакций", prefix, counter)
			return
		default:
			time.Sleep(time.Duration(rand.Intn(90)+10) * time.Millisecond)

			from := accounts[rand.Intn(len(accounts))]
			to := accounts[rand.Intn(len(accounts))]
			for to == from {
				to = accounts[rand.Intn(len(accounts))]
			}

			tx := Transaction{
				ID:        fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), counter),
				Timestamp: time.Now(),
				From:      from,
				To:        to,
				Amount:    float64(rand.Intn(100000)) / 100.0,
				Currency:  currencies[rand.Intn(len(currencies))],
				Type:      types[rand.Intn(len(types))],
				Status:    "completed",
			}
			counter++

			select {
			case out <- tx:
			case <-ctx.Done():
				return
			}
		}
	}
}

func main() {
	const (
		numGenerators = 4
		batchSize     = 1000
		flushInterval = 1 * time.Second
		outputFile    = "transactions.json"
	)

	// Контекст с возможностью отмены
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // на всякий случай

	var wg sync.WaitGroup
	txChan := make(chan Transaction, 10000)

	// Запуск генераторов
	for i := 0; i < numGenerators; i++ {
		wg.Add(1)
		go generator(ctx, &wg, fmt.Sprintf("gen%d", i), txChan)
	}

	// Открытие файла
	f, err := os.Create(outputFile)
	if err != nil {
		log.Fatalf("Ошибка создания файла: %v", err)
	}
	defer f.Close()

	writerDone := make(chan struct{})
	var (
		totalWritten int64
		totalFlushes int64
	)

	// Горутина пакетной записи
	go func() {
		defer close(writerDone)
		defer func() {
			log.Printf("Writer остановлен. Записано %d транзакций за %d флашей.",
				totalWritten, totalFlushes)
		}()

		batch := make([]Transaction, 0, batchSize)
		ticker := time.NewTicker(flushInterval)
		defer ticker.Stop()

		flush := func(records []Transaction) {
			if len(records) == 0 {
				return
			}
			var buf bytes.Buffer
			for _, tx := range records {
				data, _ := json.Marshal(tx)
				buf.Write(data)
				buf.WriteByte('\n')
			}
			if _, err := f.Write(buf.Bytes()); err != nil {
				log.Printf("Ошибка записи в файл: %v", err)
				cancel() // сигнализируем об ошибке
				return
			}
			totalWritten += int64(len(records))
			totalFlushes++
		}

		for {
			select {
			case tx, ok := <-txChan:
				if !ok {
					// Канал закрыт — сбрасываем всё, что осталось в буфере
					flush(batch)
					return
				}
				batch = append(batch, tx)
				if len(batch) >= batchSize {
					flush(batch)
					batch = batch[:0]
				}
			case <-ticker.C:
				if len(batch) > 0 {
					flush(batch)
					batch = batch[:0]
				}
			}
		}
	}()

	// Перехват сигналов ОС
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Таймер для вывода метрик
	metricsTicker := time.NewTicker(5 * time.Second)
	defer metricsTicker.Stop()

	start := time.Now()
	lastPrinted := start
	lastCount := int64(0)

	// Основной цикл ожидания сигнала или метрик
	shuttingDown := false
	for !shuttingDown {
		select {
		case sig := <-sigCh:
			log.Printf("Получен сигнал %v. Начинаю graceful shutdown...", sig)
			cancel() // оповещаем генераторы о завершении
			shuttingDown = true

		case <-metricsTicker.C:
			elapsed := time.Since(lastPrinted).Seconds()
			current := totalWritten
			rate := float64(current-lastCount) / elapsed
			log.Printf("Метрики: +%d tx (всего %d), скорость %.2f tx/с, флашей %d",
				current-lastCount, current, rate, totalFlushes)
			lastPrinted = time.Now()
			lastCount = current
		}
	}

	// Шаг 1: дожидаемся остановки всех генераторов
	wg.Wait()
	log.Println("Все генераторы остановлены.")

	// Шаг 2: закрываем канал — writer считает оставшиеся транзакции и сделает финальный flush
	close(txChan)

	// Шаг 3: ждём завершения writer (файл будет сброшен)
	<-writerDone

	// Шаг 4: файл закроется автоматически при выходе из main (defer f.Close())

	totalTime := time.Since(start).Seconds()
	log.Printf("=== ИТОГОВАЯ СТАТИСТИКА ===")
	log.Printf("Транзакций: %d", totalWritten)
	log.Printf("Время работы: %.2f с", totalTime)
	log.Printf("Средняя скорость: %.2f tx/с", float64(totalWritten)/totalTime)
	log.Printf("Флашей: %d, средний пакет: %.1f", totalFlushes,
		float64(totalWritten)/float64(totalFlushes))
	log.Println("Сборщик завершён корректно.")
}
