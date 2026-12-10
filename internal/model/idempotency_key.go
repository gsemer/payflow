package model

import "time"

type IdempotencyKeys struct{
	IdempotencyKey string
	PaymentId string
	CreatedAt  time.Time
	RequestHash string
}