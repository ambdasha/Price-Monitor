CREATE TABLE subscriptions (
    id SERIAL PRIMARY KEY,
    chat_id BIGINT NOT NULL,
    origin_code VARCHAR(10) NOT NULL,
    origin_name VARCHAR(255),
    destination_code VARCHAR(10) NOT NULL,
    destination_name VARCHAR(255),
    departure_date DATE NOT NULL,
    airline VARCHAR(10),
    direct BOOLEAN DEFAULT FALSE,
    last_price FLOAT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX idx_unique 
ON subscriptions (chat_id, origin_code, destination_code, departure_date);