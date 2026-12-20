package migrations

import "embed"

//go:embed *.sql
var FS embed.FS

// Files aliases FS for parity with other PostgreSQL services' migrators.
var Files = FS
