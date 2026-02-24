-- 000002_chat_state.up.sql
CREATE TABLE IF NOT EXISTS chat_state (
  chat_id BIGINT PRIMARY KEY,
  last_track_message_id INTEGER NOT NULL DEFAULT 0,


  origin_code TEXT NOT NULL DEFAULT '',
  origin_name TEXT NOT NULL DEFAULT '',
  destination_code TEXT NOT NULL DEFAULT '',
  destination_name TEXT NOT NULL DEFAULT '',
  departure_date DATE NULL,
  airline TEXT NULL,
  direct BOOLEAN NOT NULL DEFAULT false
);