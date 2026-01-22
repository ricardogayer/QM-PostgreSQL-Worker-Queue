-- name: InsertJob :one
INSERT INTO jobs (payload, status)
VALUES ($1, 'pending')
RETURNING *;
