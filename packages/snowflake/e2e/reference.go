// Run inside the pinned gosnowflake module checkout (see connector_reference.py).
package main

import (
	"context"
	"database/sql"
	"os"
	"strconv"
	"time"

	sf "github.com/snowflakedb/gosnowflake"
)

func main() {
	port, err := strconv.Atoi(os.Args[1])
	if err != nil {
		os.Exit(1)
	}
	db := sql.OpenDB(sf.NewConnector(sf.SnowflakeDriver{}, sf.Config{
		Account: "fixture", User: "fixture", Authenticator: sf.AuthTypeOAuth, Token: "fixture-oauth",
		Protocol: "http", Host: "127.0.0.1", Port: port, DisableTelemetry: true,
		LoginTimeout: 5 * time.Second, RequestTimeout: 5 * time.Second,
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var value string
	if err := db.QueryRowContext(ctx, "SELECT DRIVER_REFERENCE").Scan(&value); err != nil || value != "ok" {
		os.Exit(2)
	}
	if db.Close() != nil {
		os.Exit(3)
	}
}
