package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestPostgresStorePersistsAndProcessesMessages(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	store, err := OpenPostgresStore(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}

	prefix := fmt.Sprintf("postgres-test-%d-", time.Now().UnixNano())
	cleanup := func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := store.db.ExecContext(cleanupCtx, `DELETE FROM broker_messages WHERE message_id LIKE $1`, prefix+"%"); err != nil {
			t.Errorf("clean up test messages: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	}
	t.Cleanup(cleanup)

	envelope := testEnvelope(prefix + "push")
	envelope.To = prefix + "push-agent"
	encoded, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	record := MessageRecord{
		Envelope: envelope, Encoded: encoded, TraceID: "trace-db",
		Status: StatusPending, NextAttemptAt: time.Now(),
	}
	accepted, duplicate, err := store.Accept(record)
	if err != nil || duplicate || accepted.Status != StatusPending {
		t.Fatalf("insert = (%+v, duplicate=%t, err=%v)", accepted, duplicate, err)
	}
	if _, duplicate, err := store.Accept(record); err != nil || !duplicate {
		t.Fatalf("duplicate insert = (duplicate=%t, err=%v)", duplicate, err)
	}
	conflicting := record
	conflicting.Envelope.Payload = map[string]interface{}{"different": true}
	conflicting.Encoded, err = json.Marshal(conflicting.Envelope)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Accept(conflicting); !errors.Is(err, ErrMessageIDConflict) {
		t.Fatalf("conflicting insert error = %v, want ErrMessageIDConflict", err)
	}

	if _, err := store.Acknowledge(envelope.MessageID, "wrong-agent", AckSuccess, time.Now()); !errors.Is(err, ErrAgentMismatch) {
		t.Fatalf("wrong recipient ACK error = %v, want ErrAgentMismatch", err)
	}
	claimed, found, err := store.ClaimDue(
		time.Now(), time.Now().Add(time.Second), "push-token",
		func(recipient string) bool { return recipient != envelope.To },
	)
	if err != nil || !found || claimed.Envelope.MessageID != envelope.MessageID || claimed.Attempts != 1 {
		t.Fatalf("push claim = (%+v, found=%t, err=%v)", claimed, found, err)
	}
	if err := store.Release(envelope.MessageID, "push-token", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Acknowledge(envelope.MessageID, envelope.To, AckSuccess, time.Now()); err != nil {
		t.Fatal(err)
	}

	pullEnvelope := testEnvelope(prefix + "pull")
	pullEnvelope.To = prefix + "pull-agent"
	pullEncoded, err := json.Marshal(pullEnvelope)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Accept(MessageRecord{
		Envelope: pullEnvelope, Encoded: pullEncoded, TraceID: "trace-pull",
		Status: StatusPending, NextAttemptAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	pulled, err := store.ClaimDueFor(pullEnvelope.To, time.Now(), time.Now().Add(time.Minute), 10)
	if err != nil || len(pulled) != 1 || pulled[0].Attempts != 1 {
		t.Fatalf("pull claim = (%+v, %v)", pulled, err)
	}

	expiredEnvelope := testEnvelope(prefix + "expired")
	expiredEnvelope.Timestamp = time.Now().Add(-2 * time.Second)
	expiredEnvelope.TTL = 1
	expiredEncoded, err := json.Marshal(expiredEnvelope)
	if err != nil {
		t.Fatal(err)
	}
	expired, duplicate, err := store.Accept(MessageRecord{
		Envelope: expiredEnvelope, Encoded: expiredEncoded, TraceID: "trace-expired",
		Status: StatusPending, NextAttemptAt: time.Now(),
	})
	if err != nil || duplicate || expired.Status != StatusDeadLetter {
		t.Fatalf("expired insert = (%+v, duplicate=%t, err=%v)", expired, duplicate, err)
	}
	if _, err := store.Acknowledge(expiredEnvelope.MessageID, expiredEnvelope.To, AckSuccess, time.Now()); !errors.Is(err, ErrMessageDeadLetter) {
		t.Fatalf("expired ACK error = %v, want ErrMessageDeadLetter", err)
	}
	deadLetters, err := store.ListDeadLetters(10)
	if err != nil {
		t.Fatal(err)
	}
	foundExpired := false
	for _, item := range deadLetters {
		if item.Envelope.MessageID == expiredEnvelope.MessageID {
			foundExpired = true
		}
	}
	if !foundExpired {
		t.Fatalf("expired message %q is not in the dead-letter queue", expiredEnvelope.MessageID)
	}

	reopened, err := OpenPostgresStore(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("close reopened store: %v", err)
		}
	}()
	persisted, found, err := reopened.Get(envelope.MessageID)
	if err != nil || !found || persisted.Status != StatusDelivered || persisted.TraceID != record.TraceID {
		t.Fatalf("state after reconnect = (%+v, found=%t, err=%v)", persisted, found, err)
	}
}
