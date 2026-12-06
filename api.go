package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"message-broker/broker"
	"message-broker/fault"
	"message-broker/models"
	"message-broker/routing"
)

const (
	defaultReceiveLimit = 10
	maxReceiveLimit     = 100
	maxReceiveWait      = 30 * time.Second
	maxDeadLetterLimit  = 1000
)

type apiServer struct {
	broker *broker.Broker
	// faultInjector, when set, exposes /admin/fault for fault-injection tests.
	faultInjector *fault.Injector
	// checkRecipient, when set, makes /send reject recipients it reports as
	// routing.ErrAgentNotFound. Other errors (a registry outage) do not block /send.
	checkRecipient func(ctx context.Context, agentID string) error
	// ready verifies critical dependencies used by the broker.
	ready func(ctx context.Context) error
}

// pulledMessage is one item of the GET /receive response: the envelope plus its trace ID.
type pulledMessage struct {
	models.MessageEnvelope
	TraceID string `json:"trace_id"`
}

type ackRequest struct {
	MessageID string `json:"message_id,omitempty"`
	AgentID   string `json:"agent_id"`
	Status    string `json:"status"`
}

// handler registers the message ingestion and ACK endpoints.
func (s *apiServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/send", s.sendHandler)
	mux.HandleFunc("/receive", s.receiveHandler)
	mux.HandleFunc("/ack", s.ackHandler)
	mux.HandleFunc("/messages/", s.messageAckHandler)
	mux.HandleFunc("/dead-letter", s.deadLetterHandler)
	mux.HandleFunc("/healthz", healthHandler)
	mux.HandleFunc("/readyz", s.readyHandler)
	if s.faultInjector != nil {
		mux.Handle("/admin/fault", s.faultInjector.Handler())
	}
	return mux
}

// healthHandler reports liveness for Docker health checks.
func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Write([]byte("ok\n"))
}

func (s *apiServer) readyHandler(w http.ResponseWriter, r *http.Request) {
	if s.ready != nil {
		if err := s.ready(r.Context()); err != nil {
			log.Printf("readiness check failed: %v", err)
			writeError(w, http.StatusServiceUnavailable, http.StatusServiceUnavailable, "Service is not ready")
			return
		}
	}
	healthHandler(w, r)
}

// sendHandler validates and accepts a new envelope for asynchronous delivery.
func (s *apiServer) sendHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var envelope models.MessageEnvelope
	if err := decodeSingleJSON(r.Body, &envelope); err != nil {
		writeError(w, http.StatusBadRequest, 400, "Invalid JSON: "+err.Error())
		return
	}
	if message := validateEnvelope(envelope); message != "" {
		writeError(w, http.StatusBadRequest, 400, message)
		return
	}

	traceID := r.Header.Get(traceIDHeader)
	if traceID == "" {
		traceID = defaultTraceID
	}
	if s.rejectUnknownRecipient(w, r, envelope, traceID) {
		return
	}

	snapshot, duplicate, err := s.broker.Accept(envelope, traceID)
	switch {
	case errors.Is(err, broker.ErrInvalidMessageID):
		writeError(w, http.StatusBadRequest, 400, err.Error())
		return
	case errors.Is(err, broker.ErrInvalidTTL):
		writeError(w, http.StatusBadRequest, 400, err.Error())
		return
	case errors.Is(err, broker.ErrMessageIDConflict):
		writeError(w, http.StatusConflict, 409, err.Error())
		return
	case err != nil:
		log.Printf("Accept message %s: %v", envelope.MessageID, err)
		writeError(w, http.StatusInternalServerError, 500, "Could not store message")
		return
	}

	log.Printf("[Broker][%s] Accepted message %s for %s (duplicate=%t)", snapshot.TraceID, snapshot.MessageID, envelope.To, duplicate)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"status":          "Accepted",
		"trace_id":        snapshot.TraceID,
		"message_id":      snapshot.MessageID,
		"delivery_status": snapshot.Status,
		"duplicate":       duplicate,
		"message":         "Broker đã tiếp nhận và đang định tuyến",
	}); err != nil {
		log.Printf("Encode /send response: %v", err)
	}
}

// rejectUnknownRecipient answers 404 and returns true when the recipient is not
// registered anywhere. A resend of an already accepted message_id is never rejected,
// so /send stays idempotent even if the recipient left in the meantime.
func (s *apiServer) rejectUnknownRecipient(w http.ResponseWriter, r *http.Request, envelope models.MessageEnvelope, traceID string) bool {
	if s.checkRecipient == nil {
		return false
	}
	err := s.checkRecipient(r.Context(), envelope.To)
	switch {
	case err == nil:
		return false
	case !errors.Is(err, routing.ErrAgentNotFound):
		log.Printf("[Broker][%s] Could not check recipient %s (%v); accepting message %s and retrying delivery later",
			traceID, envelope.To, err, envelope.MessageID)
		return false
	}
	if _, known, getErr := s.broker.Get(envelope.MessageID); getErr == nil && known {
		return false
	}
	log.Printf("[Broker][%s] Rejected message %s: recipient %s is not registered", traceID, envelope.MessageID, envelope.To)
	writeError(w, http.StatusNotFound, 404, fmt.Sprintf(
		"recipient %q is not registered: it has no route in AGENT_ROUTES or the Service Registry and is not polling GET /receive",
		envelope.To))
	return true
}

// receiveHandler serves GET /receive?agent_id=..&limit=..&wait=.. for agents that fetch
// their own messages (pull mode). It returns a JSON array of envelopes, each with its
// trace_id; the agent must ACK every message exactly as with webhook delivery.
func (s *apiServer) receiveHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	agentID := query.Get("agent_id")
	if message := validateIdentifier("agent_id", agentID); message != "" {
		writeError(w, http.StatusBadRequest, 400, message)
		return
	}
	limit := defaultReceiveLimit
	if raw := query.Get("limit"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > maxReceiveLimit {
			writeError(w, http.StatusBadRequest, 400, fmt.Sprintf("limit must be an integer from 1 to %d", maxReceiveLimit))
			return
		}
		limit = value
	}
	var wait time.Duration
	if raw := query.Get("wait"); raw != "" {
		seconds, err := strconv.Atoi(raw)
		if err != nil || seconds < 0 {
			writeError(w, http.StatusBadRequest, 400, "wait must be a whole number of seconds, 0 or more")
			return
		}
		wait = min(time.Duration(seconds)*time.Second, maxReceiveWait)
	}

	pulled, err := s.broker.Receive(r.Context(), agentID, limit, wait)
	if err != nil {
		log.Printf("Receive messages for %s: %v", agentID, err)
		writeError(w, http.StatusInternalServerError, 500, "Could not read messages")
		return
	}
	response := make([]pulledMessage, 0, len(pulled))
	for _, message := range pulled {
		response = append(response, pulledMessage{MessageEnvelope: message.Envelope, TraceID: message.TraceID})
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Printf("Encode /receive response: %v", err)
	}
}

// ackHandler accepts ACK requests with message_id in the JSON body.
func (s *apiServer) ackHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	s.handleAck(w, r, "")
}

// messageAckHandler accepts ACK requests using the documented message-specific route.
func (s *apiServer) messageAckHandler(w http.ResponseWriter, r *http.Request) {
	const prefix = "/messages/"
	const suffix = "/ack"
	path := r.URL.Path
	if !strings.HasPrefix(path, prefix) {
		http.NotFound(w, r)
		return
	}
	pathID := strings.TrimPrefix(path, prefix)
	isAck := strings.HasSuffix(pathID, suffix)
	messageID := pathID
	if isAck {
		messageID = strings.TrimSuffix(pathID, suffix)
	}
	if messageID == "" || strings.Contains(messageID, "/") {
		http.NotFound(w, r)
		return
	}
	if isAck {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.handleAck(w, r, messageID)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	s.messageStatusHandler(w, r, messageID)
}

func (s *apiServer) messageStatusHandler(w http.ResponseWriter, _ *http.Request, messageID string) {
	snapshot, found, err := s.broker.Get(messageID)
	if err != nil {
		log.Printf("Get message status %s: %v", messageID, err)
		writeError(w, http.StatusInternalServerError, http.StatusInternalServerError, "Could not read message status")
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, http.StatusNotFound, broker.ErrMessageNotFound.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"message_id": snapshot.MessageID,
		"status":     snapshot.Status,
		"trace_id":   snapshot.TraceID,
		"attempts":   snapshot.Attempts,
	}); err != nil {
		log.Printf("Encode message status: %v", err)
	}
}

func (s *apiServer) deadLetterHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > maxDeadLetterLimit {
			writeError(w, http.StatusBadRequest, http.StatusBadRequest,
				fmt.Sprintf("limit must be an integer from 1 to %d", maxDeadLetterLimit))
			return
		}
		limit = value
	}
	records, err := s.broker.DeadLetters(limit)
	if err != nil {
		log.Printf("List dead-letter messages: %v", err)
		writeError(w, http.StatusInternalServerError, http.StatusInternalServerError, "Could not list dead-letter messages")
		return
	}
	response := make([]map[string]interface{}, 0, len(records))
	for _, record := range records {
		response = append(response, map[string]interface{}{
			"message_id": record.Envelope.MessageID,
			"trace_id":   record.TraceID,
			"status":     record.Status,
			"attempts":   record.Attempts,
			"envelope":   record.Envelope,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Printf("Encode dead-letter messages: %v", err)
	}
}

// handleAck validates an ACK and updates the corresponding delivery status.
func (s *apiServer) handleAck(w http.ResponseWriter, r *http.Request, pathMessageID string) {
	var request ackRequest
	if err := decodeSingleJSON(r.Body, &request); err != nil {
		writeError(w, http.StatusBadRequest, 400, "Invalid JSON: "+err.Error())
		return
	}

	messageID := request.MessageID
	if pathMessageID != "" {
		if messageID != "" && messageID != pathMessageID {
			writeError(w, http.StatusBadRequest, 400, "message_id in path and body must match")
			return
		}
		messageID = pathMessageID
	}
	if message := validateMessageID(messageID); message != "" {
		writeError(w, http.StatusBadRequest, 400, message)
		return
	}
	if message := validateIdentifier("agent_id", request.AgentID); message != "" {
		writeError(w, http.StatusBadRequest, 400, message)
		return
	}
	if request.Status != broker.AckSuccess && request.Status != broker.AckFailed {
		writeError(w, http.StatusBadRequest, 400, broker.ErrInvalidAckStatus.Error())
		return
	}

	snapshot, err := s.broker.Acknowledge(messageID, request.AgentID, request.Status)
	switch {
	case errors.Is(err, broker.ErrMessageNotFound):
		writeError(w, http.StatusNotFound, 404, err.Error())
		return
	case errors.Is(err, broker.ErrAgentMismatch):
		writeError(w, http.StatusForbidden, 403, err.Error())
		return
	case errors.Is(err, broker.ErrMessageDeadLetter):
		writeError(w, http.StatusGone, http.StatusGone, err.Error())
		return
	case err != nil:
		log.Printf("Acknowledge message %s: %v", messageID, err)
		writeError(w, http.StatusInternalServerError, 500, "Could not update message")
		return
	}
	log.Printf("[Broker][%s] ACK %s from %s for message %s; status now %s after %d attempt(s)",
		snapshot.TraceID, request.Status, request.AgentID, snapshot.MessageID, snapshot.Status, snapshot.Attempts)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"message_id": snapshot.MessageID,
		"status":     snapshot.Status,
		"attempts":   snapshot.Attempts,
	}); err != nil {
		log.Printf("Encode ACK response: %v", err)
	}
}

// writeError encodes an API error using the shared ErrorModel response shape.
func writeError(w http.ResponseWriter, status, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(models.ErrorModel{Code: code, Message: message}); err != nil {
		log.Printf("Encode error response: %v", err)
	}
}

// validateEnvelope checks the required fields defined by the message envelope contract.
func validateEnvelope(envelope models.MessageEnvelope) string {
	for _, identifier := range []struct {
		field string
		value string
	}{
		{field: "message_id", value: envelope.MessageID},
		{field: "from", value: envelope.From},
		{field: "to", value: envelope.To},
	} {
		var message string
		if identifier.field == "message_id" {
			message = validateMessageID(identifier.value)
		} else {
			message = validateIdentifier(identifier.field, identifier.value)
		}
		if message != "" {
			return message
		}
	}

	switch {
	case envelope.Timestamp.IsZero():
		return "timestamp is required"
	case envelope.TTL < 0:
		return "ttl must not be negative"
	case int64(envelope.TTL) > (1<<63-1)/int64(time.Second):
		return "ttl is too large"
	case envelope.Type != "request" && envelope.Type != "response" && envelope.Type != "final":
		return "type must be request, response, or final"
	case envelope.Payload == nil:
		return "payload is required"
	default:
		return ""
	}
}

// validateIdentifier requires a non-empty identifier without surrounding whitespace.
func validateIdentifier(field, value string) string {
	if strings.TrimSpace(value) == "" {
		return field + " is required"
	}
	if strings.TrimSpace(value) != value {
		return field + " must not have leading or trailing whitespace"
	}
	return ""
}

func validateMessageID(value string) string {
	if message := validateIdentifier("message_id", value); message != "" {
		return message
	}
	if value == "." || value == ".." {
		return "message_id must not be '.' or '..'"
	}
	for _, char := range value {
		if (char < 'a' || char > 'z') &&
			(char < 'A' || char > 'Z') &&
			(char < '0' || char > '9') &&
			char != '_' && char != '-' && char != '.' && char != ':' {
			return "message_id may only contain letters, numbers, '_', '-', '.', and ':'"
		}
	}
	return ""
}

// decodeSingleJSON decodes one JSON value and rejects any non-whitespace trailing content.
func decodeSingleJSON(reader io.Reader, target interface{}) error {
	decoder := json.NewDecoder(reader)
	if err := decoder.Decode(target); err != nil {
		return err
	}

	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("request body must contain exactly one JSON value")
		}
		return err
	}
	return nil
}
