package db

import (
	"errors"
	"log"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres" 
	_ "github.com/golang-migrate/migrate/v4/source/file"      
)

func RunMigrations(dsn string) {

	m, err := migrate.New("file://migrations", dsn)
	if err != nil {
		log.Fatalf("Не удалось создать объект миграции: %v", err)
	}

	if err := m.Up(); err != nil {
		if errors.Is(err, migrate.ErrNoChange) {
			log.Println("миграции не требуются")
		} else {
			log.Fatalf("Ошибка при выполнении миграций: %v", err)
		}
	} else {
		log.Println("база данных обновлена до последней версии")
	}

}

