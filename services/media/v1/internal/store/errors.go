package store

import "errors"

var (
	ErrNotFound          = errors.New("asset not found")
	ErrActiveUploadLimit = errors.New("active upload limit reached")
	ErrInvalidState      = errors.New("asset state or kind is invalid")
)
