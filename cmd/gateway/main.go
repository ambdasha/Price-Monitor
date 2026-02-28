package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"os"
	"os/signal"
	"syscall"

	"github.com/ambdasha/price-monitor/internal/config"
	migratedb "github.com/ambdasha/price-monitor/internal/db"
	"github.com/ambdasha/price-monitor/internal/models"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/segmentio/kafka-go"
)

var (
	lastRequests = make(map[int64]models.SearchRequest)
	lastRequestsMu sync.RWMutex
)

type PlaceInfo struct{ Code, Name string }

func answerCallback(bot *tgbotapi.BotAPI, cbID string, text string) {
	_, err := bot.Request(tgbotapi.NewCallback(cbID, text))
	if err != nil {
		log.Printf("NewCallback error: %v", err)
	}
}

func nullIfEmpty(s string) any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return s
}

func startOfLocalDay(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
}

//чтобы кнопка "Следить за ценой" работала после перезапуска gateway.
func loadLastRequestFromChatState(ctx context.Context, db *pgx.Conn, chatID int64) (models.SearchRequest, bool) {
	var req models.SearchRequest
	var dep pgtype.Date
	var airline pgtype.Text
	var direct bool

	err := db.QueryRow(ctx, `
		SELECT
			origin_code, origin_name,
			destination_code, destination_name,
			departure_date, airline, direct
		FROM chat_state
		WHERE chat_id=$1
	`, chatID).Scan(
		&req.Origin, &req.OriginName,
		&req.Destination, &req.DestinationName,
		&dep, &airline, &direct,
	)
	if err != nil {
		return models.SearchRequest{}, false
	}
	if !dep.Valid {
		return models.SearchRequest{}, false
	}
	req.ChatID = chatID
	req.DepartureDate = dep.Time.Format("2006-01-02")
	req.Direct = direct
	if airline.Valid {
		req.Airline = airline.String
	}
	return req, true
}

//проверка корректности запроса
func parseHumanRequest(ctx context.Context,text string, chatID int64) (models.SearchRequest, error) {
	words := strings.Fields(text)

	if len(words) < 3 {
		return models.SearchRequest{}, fmt.Errorf("Мало данных. Пиши, например: Москва Сочи 15.03")
	}
	netCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	
	origin, err := getPlaceInfo(netCtx, words[0])
	if err != nil {
		return models.SearchRequest{}, fmt.Errorf("Не удалось найти город отправления")
	}
	dest, err := getPlaceInfo(netCtx, words[1])
	if err != nil {
		return models.SearchRequest{}, fmt.Errorf("Не удалось найти город назначения")
	}

	t, err := time.Parse("02.01.2006", words[2])
	if err != nil {
		t, err = time.Parse("02.01", words[2])
		if err == nil {
			now := time.Now()
			t = time.Date(now.Year(), t.Month(), t.Day(), 0, 0, 0, 0, now.Location())
		}
	}
	if err != nil || t.Before(startOfLocalDay(time.Now())) {
		return models.SearchRequest{}, fmt.Errorf("Ошибка в дате или она уже прошла.Пример корректного ввода: 15.03 или 15.03.2026")
	}

	req := models.SearchRequest{
		ChatID:          chatID,
		Origin:          origin.Code,
		OriginName:      origin.Name,
		Destination:     dest.Code,
		DestinationName: dest.Name,
		DepartureDate:   t.Format("2006-01-02"),
	}

	for _, w := range words[3:] {
		w = strings.ToLower(w)
		if w == "прямой" {
			req.Direct = true
		}
		if len(w) == 2 {
			req.Airline = strings.ToUpper(w)
		}
	}
	return req, nil
}

//для расшифровки города, то есть допустимости таких названия как: мск = Москва
func getPlaceInfo(ctx context.Context, query string) (PlaceInfo, error) {
	apiURL := fmt.Sprintf("https://autocomplete.travelpayouts.com/places2?term=%s&locale=ru&types[]=city", url.QueryEscape(query))
	
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		return PlaceInfo{}, err
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return PlaceInfo{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return PlaceInfo{}, fmt.Errorf("status=%d body=%s", resp.StatusCode, string(b))
	}

	var res []struct {
		Code string `json:"code"`
		Name string `json:"name"`
	}
	body, _ := io.ReadAll(resp.Body)
	json.Unmarshal(body, &res)

	if len(res) == 0 {
		return PlaceInfo{}, fmt.Errorf("город не найден")
	}
	return PlaceInfo{res[0].Code, res[0].Name}, nil

}

//для кнопок
func handleCallback(ctx context.Context, db *pgx.Conn, bot *tgbotapi.BotAPI, cb *tgbotapi.CallbackQuery) {
	chatID := cb.Message.Chat.ID

	if strings.HasPrefix(cb.Data, "unsub_") {
		idStr := strings.TrimPrefix(cb.Data, "unsub_")
		subID, err := strconv.Atoi(idStr)
		if err != nil {
			bot.Send(tgbotapi.NewCallback(cb.ID, "Неверный ID подписки"))
			return
		}

		tag, err := db.Exec(ctx,
			"DELETE FROM subscriptions WHERE id=$1 AND chat_id=$2",
			subID, chatID,
		)
		if err != nil {
			bot.Send(tgbotapi.NewCallback(cb.ID, "Ошибка удаления"))
			return
		}
		if tag.RowsAffected() == 0 {
			bot.Send(tgbotapi.NewCallback(cb.ID, "Подписка не найдена"))
			return
		}

		bot.Send(tgbotapi.NewCallback(cb.ID, "Подписка удалена"))
		return
	}
	
	if cb.Data == "track" {
		msgID := cb.Message.MessageID
		var lastMsgID int
		err := db.QueryRow(ctx,
			"SELECT last_track_message_id FROM chat_state WHERE chat_id=$1", chatID).Scan(&lastMsgID)

		if err != nil || lastMsgID == 0 || msgID != lastMsgID {
				bot.Request(tgbotapi.NewCallback(cb.ID, "Эта кнопка неактивна. Используйте кнопку в последнем сообщении"))
			return
		}

		lastRequestsMu.RLock()
		req, ok := lastRequests[chatID]
		lastRequestsMu.RUnlock()

		if !ok {
			if restored, ok2 := loadLastRequestFromChatState(ctx, db, chatID); ok2 {
				req = restored
				lastRequestsMu.Lock()
				lastRequests[chatID] = req
				lastRequestsMu.Unlock()
			} else {
				bot.Request(tgbotapi.NewCallback(cb.ID, "Данные устарели. Повторите поиск "))
				return
			}
		}
		dep, err := time.Parse("2006-01-02", req.DepartureDate)
		if err != nil {
			answerCallback(bot, cb.ID, "Ошибка даты. Повторите поиск.")
			return
		}
		
		query := `
			INSERT INTO subscriptions (
				chat_id, origin_code, origin_name,
				destination_code, destination_name,
				departure_date, airline, direct, last_price
			)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
			ON CONFLICT (chat_id, origin_code, destination_code, departure_date)
			DO UPDATE SET
				airline = EXCLUDED.airline,
				direct = EXCLUDED.direct,
				origin_name = EXCLUDED.origin_name,
				destination_name = EXCLUDED.destination_name
		`

		_, errOfSave := db.Exec(ctx, query,
			req.ChatID, req.Origin, req.OriginName,
			req.Destination, req.DestinationName,
			dep,
			nullIfEmpty(req.Airline), req.Direct,
			0,
		)

		if errOfSave != nil {
			log.Printf("Ошибка сохранения подписки: %v", errOfSave)
			bot.Request(tgbotapi.NewCallback(cb.ID, "Ошибка сохранения "))
			return
		} 
		bot.Request(tgbotapi.NewCallback(cb.ID, "Подписка активирована "))
		bot.Send(tgbotapi.NewMessage(chatID, fmt.Sprintf("Если цена на рейс %s -> %s упадет, напишу.", req.OriginName, req.DestinationName)))
		
	}
}



func main() {
	cfg := config.GetConfig()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	migratedb.RunMigrations(cfg.Postgres.URL)

	conn, err := pgx.Connect(context.Background(), cfg.Postgres.URL)
	if err != nil {
		log.Fatalf("Не удалось подключиться к БД: %v", err)
	}
	defer conn.Close(context.Background())
	
	bot, err := tgbotapi.NewBotAPI(cfg.Telegram.Token)
	if err != nil {
		log.Panic(err)
	}
	

	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Kafka.Broker),
		Topic:    cfg.Kafka.SearchTopic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	u := tgbotapi.NewUpdate(0)
	u.Timeout = 30 
	updates := bot.GetUpdatesChan(u)

	log.Println("Бот запущен ")
	
	for {
		select {
		case <-ctx.Done():
			log.Println("Gateway остановлен")
			return

		case update := <-updates:
			if update.CallbackQuery != nil {
				handleCallback(ctx, conn, bot, update.CallbackQuery) 
				continue
			}

			if update.Message == nil {
				continue
			}

			if update.Message.IsCommand() {

				switch update.Message.Command() {
				case "start":
					bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, 
						"Привет! Напиши маршрут и дату, например: `Москва Сочи 25.05\nДополнительно: слово «прямой» если нужен рейс без пересадок и/или код авиакомпании `"))
					
				case "list":

					rows, err := conn.Query(ctx, `
						SELECT
							id,
							COALESCE(origin_name,''),
							COALESCE(destination_name,''),
							departure_date,
							last_price
						FROM subscriptions
						WHERE chat_id = $1
						  	AND departure_date >= CURRENT_DATE  
						ORDER BY created_at DESC
						LIMIT 20
					`, update.Message.Chat.ID,
					)
					if err != nil {
						log.Printf("/list: ошибка запроса: %v", err)
						_, _ = bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, "Не удалось получить подписки. Попробуйте позже."))
						continue
					}

					var kbRows [][]tgbotapi.InlineKeyboardButton
					var b strings.Builder
					response := "Ваши подписки:\n\n"
					hasSubs := false

					for rows.Next() {
						hasSubs = true
						var id int
						var origin, dest string
						var depDate time.Time
						var price float64

						if err := rows.Scan(&id, &origin, &dest, &depDate, &price); err != nil {
							log.Printf("/list: ошибка scan: %v", err)
							continue
						}
						
						status := "ещё нет данных"
						if price > 0 {
							status = fmt.Sprintf("последняя цена: %.0f ₽", price)
						}

						b.WriteString(fmt.Sprintf(
							"%s -> %s\n%s\n%s\n\n",
							origin, dest,
							depDate.Format("02.01.2006"),
							status,
						))

						btnText := fmt.Sprintf("Отписаться: %s→%s %s ",
							origin, dest, depDate.Format("02.01"), 
						)
						kbRows = append(kbRows,
							tgbotapi.NewInlineKeyboardRow(
								tgbotapi.NewInlineKeyboardButtonData(btnText, fmt.Sprintf("unsub_%d", id)),
							),
						)
					}
					

					if err := rows.Err(); err != nil {
						log.Printf("/list: ошибка rows: %v", err)
					}
					rows.Close()
					
					if !hasSubs {
						bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, "У вас нет активных подписок."))
					} else {
						response += b.String() 
						msg := tgbotapi.NewMessage(update.Message.Chat.ID, response)
						if len(kbRows) > 0 {
							msg.ReplyMarkup = tgbotapi.NewInlineKeyboardMarkup(kbRows...)
						}
						_, err := bot.Send(msg)
						if err != nil {
							log.Printf("/list: ошибка отправки: %v", err)
						}
					}
				}
				continue 
			}

			req, err := parseHumanRequest(ctx, update.Message.Text, update.Message.Chat.ID)
			if err != nil {
				bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, err.Error()))
				continue
			}

			lastRequestsMu.Lock()
			lastRequests[update.Message.Chat.ID] = req
			lastRequestsMu.Unlock()

			msgBytes, _ := json.Marshal(req)
			if err := writer.WriteMessages(ctx, kafka.Message{Value: msgBytes}); err != nil {
				log.Printf("kafka write error: %v", err)
				_, _ = bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, "Не удалось отправить запрос. Попробуйте позже."))
				continue
			}
			bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID,
				fmt.Sprintf("Ищем билеты %s -> %s на %s...", req.OriginName, req.DestinationName, req.DepartureDate)))
		}
	}
}