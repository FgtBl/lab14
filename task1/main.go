package main

import (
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

// Transaction описывает одну финансовую транзакцию
type Transaction struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	From      string    `json:"from"`   // счёт отправителя
	To        string    `json:"to"`     // счёт получателя
	Amount    float64   `json:"amount"` // сумма
	Currency  string    `json:"currency"`
	Type      string    `json:"type"` // transfer, payment, withdrawal, deposit
	Status    string    `json:"status"`
}

// Генератор транзакций: бесконечно создаёт случайные транзакции и отправляет в канал.
func transactionGenerator(ctx context.Context, wg *sync.WaitGroup, idPrefix string, out chan<- Transaction) {
	defer wg.Done()
	// Возможные типы и валюты
	types := []string{"transfer", "payment", "withdrawal", "deposit"}
	currencies := []string{"RUB", "USD", "EUR", "GBP"}
	accounts := []string{"ACC1001", "ACC1002", "ACC1003", "ACC2001", "ACC2002"}

	counter := 0
	for {
		select {
		case <-ctx.Done():
			log.Printf("Генератор %s остановлен, сгенерировано %d транзакций", idPrefix, counter)
			return
		default:
			// имитация задержки между транзакциями (10-100 мс)
			time.Sleep(time.Duration(rand.Intn(90)+10) * time.Millisecond)

			from := accounts[rand.Intn(len(accounts))]
			to := accounts[rand.Intn(len(accounts))]
			// избегаем переводов самому себе для реалистичности
			for to == from {
				to = accounts[rand.Intn(len(accounts))]
			}

			tx := Transaction{
				ID:        fmt.Sprintf("%s-%d-%d", idPrefix, time.Now().UnixNano(), counter),
				Timestamp: time.Now(),
				From:      from,
				To:        to,
				Amount:    float64(rand.Intn(100000)) / 100.0, // 0.00 .. 999.99
				Currency:  currencies[rand.Intn(len(currencies))],
				Type:      types[rand.Intn(len(types))],
				Status:    "completed",
			}
			counter++

			// Неблокирующая отправка с учётом завершения контекста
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
	const numGenerators = 4           // количество параллельных генераторов
	outputFile := "transactions.json" // выходной файл

	// Настройка контекста для graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	// Канал для транзакций с буфером
	txChan := make(chan Transaction, 10000)

	// Запуск генераторов
	for i := 0; i < numGenerators; i++ {
		wg.Add(1)
		prefix := fmt.Sprintf("gen%d", i)
		go transactionGenerator(ctx, &wg, prefix, txChan)
	}

	// Подготовка файла для записи
	f, err := os.Create(outputFile)
	if err != nil {
		log.Fatalf("Не удалось создать файл: %v", err)
	}
	defer f.Close()

	// Отдельная горутина для записи транзакций в файл
	writerDone := make(chan struct{})
	var totalWritten int64
	go func() {
		defer close(writerDone)
		encoder := json.NewEncoder(f)
		// Убираем автоматический перевод строки, будем добавлять сами для JSON lines
		encoder.SetEscapeHTML(false) // необязательно

		for tx := range txChan {
			// Сериализуем в JSON и добавляем '\n'
			data, err := json.Marshal(tx)
			if err != nil {
				log.Printf("Ошибка маршалинга транзакции: %v", err)
				continue
			}
			_, err = f.Write(append(data, '\n'))
			if err != nil {
				log.Printf("Ошибка записи в файл: %v", err)
				cancel() // прерываем генераторы при ошибке
				break
			}
			totalWritten++
		}
		// После закрытия канала дописываем всё, что осталось в буфере
		// (уже не нужно, потому что канал закрыт после wg.Wait)
		log.Printf("Запись завершена. Всего транзакций записано: %d", totalWritten)
	}()

	// Перехват сигналов ОС для graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Запускаем таймер для вывода текущих метрик
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	start := time.Now()
	lastPrinted := start
	lastCount := int64(0)

	// Основной цикл мониторинга и ожидания сигнала
	shuttingDown := false
	for {
		select {
		case sig := <-sigCh:
			log.Printf("Получен сигнал %v, начинаем завершение...", sig)
			cancel() // останавливаем генераторы
			shuttingDown = true
		case <-ticker.C:
			// Печать метрик каждые 5 секунд
			elapsed := time.Since(lastPrinted).Seconds()
			currentTotal := totalWritten
			rate := float64(currentTotal-lastCount) / elapsed
			log.Printf("Метрики: записано %d транзакций (всего за сессию %d), скорость %.2f tx/сек",
				currentTotal-lastCount, currentTotal, rate)
			lastPrinted = time.Now()
			lastCount = currentTotal
		}
		if shuttingDown {
			break
		}
	}

	// Дожидаемся завершения всех генераторов
	wg.Wait()
	log.Println("Все генераторы остановлены")
	// Закрываем канал, чтобы writer завершился
	close(txChan)
	// Ожидаем завершения writer'а
	<-writerDone

	// Итоговые метрики
	totalTime := time.Since(start).Seconds()
	log.Printf("Итого: %d транзакций за %.2f секунд (средняя скорость %.2f tx/с)",
		totalWritten, totalTime, float64(totalWritten)/totalTime)
	log.Println("Сборщик данных завершён корректно.")
}
