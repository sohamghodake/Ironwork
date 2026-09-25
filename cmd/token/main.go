// Command token mints a development JWT for the gateway's REST API, signed
// with IRONWORK_JWT_SECRET. In production tokens come from an identity
// provider; this exists so the demo and benchmarks can authenticate.
//
//	go run ./cmd/token -sub alice -scope "jobs:read jobs:write" -ttl 1h
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/sohamghodake/ironwork/internal/auth"
	"github.com/sohamghodake/ironwork/internal/config"
)

func main() {
	sub := flag.String("sub", "dev", "token subject (who is calling)")
	scope := flag.String("scope", strings.Join([]string{auth.ScopeJobsRead, auth.ScopeJobsWrite}, " "),
		"space-separated scopes: jobs:read jobs:write cluster:admin")
	ttl := flag.Duration("ttl", time.Hour, "token lifetime")
	flag.Parse()

	cfg, err := config.Load("token")
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}
	tok, err := auth.Issue(cfg.JWTSecret, cfg.JWTIssuer, cfg.JWTAudience, *sub,
		strings.Fields(*scope), *ttl, time.Now())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(tok)
}
