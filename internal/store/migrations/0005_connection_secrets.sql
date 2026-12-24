-- +goose Up
ALTER TABLE connections ADD COLUMN encrypted_password TEXT NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE connections DROP COLUMN encrypted_password;
