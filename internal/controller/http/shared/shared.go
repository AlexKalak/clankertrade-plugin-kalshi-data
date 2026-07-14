// Package shared holds request helpers used by the HTTP WebSocket and REST
// controllers.
package shared

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
)

// ParseTarget reads the request target from the query. Both marketTicker and
// outcome (YES/NO) must be provided.
func ParseTarget(r *http.Request) (marketTicker string, outcome domain.Outcome, err error) {
	q := r.URL.Query()
	marketTicker = strings.ToUpper(q.Get("marketTicker"))
	if marketTicker == "" {
		return "", "", BadRequestError("marketTicker is required")
	}
	switch strings.ToUpper(q.Get("outcome")) {
	case "YES":
		outcome = domain.OutcomeYes
	case "NO":
		outcome = domain.OutcomeNo
	default:
		return "", "", BadRequestError("outcome must be YES or NO")
	}
	return marketTicker, outcome, nil
}

// WriteJSON writes v as a JSON response body.
func WriteJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// BadRequestError is a client-input error surfaced as HTTP 400.
type BadRequestError string

func (e BadRequestError) Error() string { return string(e) }
