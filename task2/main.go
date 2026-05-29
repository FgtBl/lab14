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

// Transaction представляет финансовую транзакцию
type Transaction struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	Amount    float64   `json:"amount"`
	Currency  string    `json:"currency"`
	Type      string    `json:"type"` // transfer, payment, withdrawal, deposit
	Status    string    `json:"status"`
}

// Генератор создаёт транзакции и отправляет в канал
func transactionGenerator(ctx context.Context, wg *sync.WaitGroup, idPrefix string, out chan<- Transaction) {
	defer wg.Done()
	types := []string{"transfer", "payment", "withdrawal", "deposit"}
	currencies := []string{"RUB", "USD", "EUR", "GBP"}
	accounts := []string{"ACC1001", "ACC1002", "ACC1003", "ACC2001", "ACC2002"}

	counter := 0
	for {
		select {
		case <-ctx.Done():
			log.Printf("Генератор %s остановлен, всего %d транзакций", idPrefix, counter)
			return
		default:
			time.Sleep(time.Duration(rand.Intn(90)+10) * time.Millisecond)

			from := accounts[rand.Intn(len(accounts))]
			to := accounts[rand.Intn(len(accounts))]
			for to == from {
				to = accounts[rand.Intn(len(accounts))]
			}

			tx := Transaction{
				ID:        fmt.Sprintf("%s-%d-%d", idPrefix, time.Now().UnixNano(), counter),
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
	// Конфигурация
	const (
		numGenerators = 4
		batchSize     = 1000            // транзакций в одном пакете
		flushInterval = 1 * time.Second // таймаут сброса неполного пакета
		outputFile    = "transactions.json"
	)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	// Буферизованный канал для транзакций
	txChan := make(chan Transaction, 10000)

	// Запуск генераторов
	for i := 0; i < numGenerators; i++ {
		wg.Add(1)
		go transactionGenerator(ctx, &wg, fmt.Sprintf("gen%d", i), txChan)
	}

	// Открытие файла
	f, err := os.Create(outputFile)
	if err != nil {
		log.Fatalf("Не удалось создать файл: %v", err)
	}
	defer f.Close()

	// Writer с пакетной записью
	writerDone := make(chan struct{})
	var (
		totalWritten int64
		totalFlushes int64
	)
	go func() {
		defer close(writerDone)
		defer func() {
			log.Printf("Запись завершена. Всего транзакций: %d, операций записи (флашей): %d",
				totalWritten, totalFlushes)
		}()

		batch := make([]Transaction, 0, batchSize)
		ticker := time.NewTicker(flushInterval)
		defer ticker.Stop()

		// flush сбрасывает пакет в файл
		flush := func(records []Transaction) {
			if len(records) == 0 {
				return
			}
			var buf bytes.Buffer
			for _, tx := range records {
				data, err := json.Marshal(tx)
				if err != nil {
					log.Printf("Ошибка маршалинга: %v", err)
					continue
				}
				buf.Write(data)
				buf.WriteByte('\n')
			}
			if _, err := f.Write(buf.Bytes()); err != nil {
				log.Printf("Ошибка записи в файл: %v", err)
				cancel() // критическая ошибка — останавливаем генераторы
				return
			}
			totalWritten += int64(len(records))
			totalFlushes++
		}

		// Основной цикл обработки
		for {
			select {
			case tx, ok := <-txChan:
				if !ok {
					// Канал закрыт – сбрасываем остатки и выходим
					flush(batch)
					return
				}
				batch = append(batch, tx)
				if len(batch) >= batchSize {
					flush(batch)
					batch = batch[:0] // переиспользуем выделенную память
				}
			case <-ticker.C:
				if len(batch) > 0 {
					flush(batch)
					batch = batch[:0]
				}
			}
		}
	}()

	// Graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Таймер для периодического вывода метрик
	metricsTicker := time.NewTicker(5 * time.Second)
	defer metricsTicker.Stop()

	start := time.Now()
	lastPrinted := start
	lastCount := int64(0)

	shuttingDown := false
	for {
		select {
		case sig := <-sigCh:
			log.Printf("Получен сигнал %v, начинаем завершение...", sig)
			cancel() // останавливаем генераторы
			shuttingDown = true
		case <-metricsTicker.C:
			elapsed := time.Since(lastPrinted).Seconds()
			currentTotal := totalWritten
			rate := float64(currentTotal-lastCount) / elapsed
			log.Printf("Метрики: записано %d транзакций (всего %d), скорость %.2f tx/с, флашей: %d",
				currentTotal-lastCount, currentTotal, rate, totalFlushes)
			lastPrinted = time.Now()
			lastCount = currentTotal
		}
		if shuttingDown {
			break
		}
	}

	// Ожидаем завершения генераторов
	wg.Wait()
	log.Println("Все генераторы остановлены")
	// Закрываем канал, чтобы writer дописал остатки
	close(txChan)
	// Ждём завершения записи
	<-writerDone

	totalTime := time.Since(start).Seconds()
	log.Printf("Итого: %d транзакций за %.2f с (средняя %.2f tx/с), флашей: %d, средний пакет: %.1f",
		totalWritten, totalTime, float64(totalWritten)/totalTime, totalFlushes,
		float64(totalWritten)/float64(totalFlushes))
	log.Println("Сборщик данных завершён корректно.")
}
