package migrations

import _ "embed"

//go:embed 001_init.sql
var InitSQL string

//go:embed 002_add_cpu_count.sql
var AddCPUCountSQL string
