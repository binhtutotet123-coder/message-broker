package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"

	"message-broker/models"
)

const maxTTLSeconds = (1<<63 - 1) / int64(time.Second)

var (
	// ErrMessageIDConflict indicates an existing ID was reused for different content.
	ErrMessageIDConflict = errors.New("message_id already exists with different content")
	// ErrMessageNotFound indicates an ACK refers to an unknown message.
	ErrMessageNotFound = errors.New("message not found")
	// ErrAgentMismatch indicates the ACK sender is not the message recipient.
	ErrAgentMismatch = errors.New("agent_id does not match message recipient")
)

// MessageRecord is the storage representation of one accepted envelope.
type MessageRecord struct {
	Envelope      models.MessageEnvelope
	Encoded       []byte
	TraceID       string
	Status        Status
	Attempts      int
	NextAttemptAt time.Time
	LeaseUntil    time.Time
	LeaseToken    string
}

// MessageStore defines the persistence operations required by the broker.
// Implementations must be concurrency-safe. Persistent stores should claim due
// records atomically and use LeaseUntil to recover work after a process restart.
type MessageStore interface {
	// Accept inserts a new record or returns the existing record for an identical ID and payload.
	Accept(record MessageRecord) (stored MessageRecord, duplicate bool, err error)
	// Acknowledge validates the recipient and applies a success or failed ACK.
	Acknowledge(messageID, agentID, outcome string, retryAt time.Time) (MessageRecord, error)
	// Get retrieves a record by its idempotency key.
	Get(messageID string) (record MessageRecord, found bool, err error)
	// ClaimDue atomically claims one due record with the provided token and lease expiry.
	// Records whose recipient makes skip return true are left alone; skip may be nil.
	ClaimDue(now, leaseUntil time.Time, leaseToken string, skip func(recipient string) bool) (record MessageRecord, found bool, err error)
	// ClaimDueFor hands up to limit due records addressed to agentID to that agent
	// (GET /receive): each counts as an attempt and is due again at nextAttemptAt
	// unless the agent acknowledges it first.
	ClaimDueFor(agentID string, now, nextAttemptAt time.Time, limit int) ([]MessageRecord, error)
	// Release ends a delivery claim only if its token still owns the lease.
	Release(messageID, leaseToken string, retryAt time.Time) error
	// Unclaim ends a delivery claim that never reached the agent (it has no webhook):
	// the claim does not count as an attempt and the message stays due.
	Unclaim(messageID, leaseToken string) error
	// ListDeadLetters returns expired messages ordered by expiration time.
	ListDeadLetters(limit int) ([]MessageRecord, error)
	// ExpireDue moves messages whose TTL has elapsed to the dead-letter state.
	ExpireDue() error
}

// MemoryStore is a process-local implementation of MessageStore.
type MemoryStore struct {
	mu       sync.Mutex
	messages map[string]MessageRecord
}

// NewMemoryStore creates an empty in-memory message store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{messages: make(map[string]MessageRecord)}
}

// Accept inserts a new message once or reports an identical prior submission.
func (s *MemoryStore) Accept(record MessageRecord) (MessageRecord, bool, error) {
	messageID := record.Envelope.MessageID
	if record.Envelope.TTL < 0 || int64(record.Envelope.TTL) > maxTTLSeconds {
		return MessageRecord{}, false, ErrInvalidTTL
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	s.expireMessagesLocked(now)
	if messageExpired(record.Envelope, now) {
		record.Status = StatusDeadLetter
	}
	if existing, ok := s.messages[messageID]; ok {
		if !bytes.Equal(existing.Encoded, record.Encoded) {
			copy, err := cloneRecord(existing)
			if err != nil {
				return MessageRecord{}, false, err
			}
			return copy, false, ErrMessageIDConflict
		}
		copy, err := cloneRecord(existing)
		return copy, true, err
	}

	stored, err := cloneRecord(record)
	if err != nil {
		return MessageRecord{}, false, err
	}
	s.messages[messageID] = stored
	copy, err := cloneRecord(stored)
	return copy, false, err
}

// Acknowledge validates the sender and updates the message's delivery status.
func (s *MemoryStore) Acknowledge(messageID, agentID, outcome string, retryAt time.Time) (MessageRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireMessagesLocked(time.Now())

	record, ok := s.messages[messageID]
	if !ok {
		return MessageRecord{}, ErrMessageNotFound
	}
	if agentID == "" || agentID != record.Envelope.To {
		copy, err := cloneRecord(record)
		if err != nil {
			return MessageRecord{}, err
		}
		return copy, ErrAgentMismatch
	}
	if record.Status == StatusDeadLetter {
		copy, err := cloneRecord(record)
		if err != nil {
			return MessageRecord{}, err
		}
		return copy, ErrMessageDeadLetter
	}

	if outcome == AckSuccess {
		record.Status = StatusDelivered
	} else if record.Status == StatusPending {
		record.NextAttemptAt = retryAt
	}
	s.messages[messageID] = record
	return cloneRecord(record)
}

// Get returns a copy of a stored message.
func (s *MemoryStore) Get(messageID string) (MessageRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireMessagesLocked(time.Now())

	record, ok := s.messages[messageID]
	if !ok {
		return MessageRecord{}, false, nil
	}
	copy, err := cloneRecord(record)
	return copy, true, err
}

// ClaimDue atomically reserves the earliest pending message until its lease expires.
func (s *MemoryStore) ClaimDue(now, leaseUntil time.Time, leaseToken string, skip func(string) bool) (MessageRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireMessagesLocked(now)

	messageIDs := s.dueLocked(now, func(record MessageRecord) bool {
		return skip == nil || !skip(record.Envelope.To)
	})
	if len(messageIDs) == 0 {
		return MessageRecord{}, false, nil
	}

	record := s.messages[messageIDs[0]]
	record.LeaseUntil = leaseUntil
	record.LeaseToken = leaseToken
	record.Attempts++
	s.messages[messageIDs[0]] = record
	copy, err := cloneRecord(record)
	return copy, true, err
}

// ClaimDueFor hands the earliest due messages for agentID to a polling agent.
func (s *MemoryStore) ClaimDueFor(agentID string, now, nextAttemptAt time.Time, limit int) ([]MessageRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireMessagesLocked(now)

	messageIDs := s.dueLocked(now, func(record MessageRecord) bool {
		return record.Envelope.To == agentID
	})
	if len(messageIDs) > limit {
		messageIDs = messageIDs[:limit]
	}
	claimed := make([]MessageRecord, 0, len(messageIDs))
	for _, messageID := range messageIDs {
		record := s.messages[messageID]
		record.Attempts++
		record.NextAttemptAt = nextAttemptAt
		record.LeaseUntil = time.Time{}
		record.LeaseToken = ""
		s.messages[messageID] = record
		copy, err := cloneRecord(record)
		if err != nil {
			return nil, err
		}
		claimed = append(claimed, copy)
	}
	return claimed, nil
}

// dueLocked lists pending, unleased messages whose retry time has come and that
// match include, earliest first. The caller must hold s.mu.
func (s *MemoryStore) dueLocked(now time.Time, include func(MessageRecord) bool) []string {
	messageIDs := make([]string, 0)
	for messageID, record := range s.messages {
		if record.Status == StatusPending &&
			!record.LeaseUntil.After(now) &&
			!record.NextAttemptAt.After(now) &&
			include(record) {
			messageIDs = append(messageIDs, messageID)
		}
	}
	sort.Slice(messageIDs, func(i, j int) bool {
		left := s.messages[messageIDs[i]]
		right := s.messages[messageIDs[j]]
		if left.NextAttemptAt.Equal(right.NextAttemptAt) {
			return messageIDs[i] < messageIDs[j]
		}
		return left.NextAttemptAt.Before(right.NextAttemptAt)
	})
	return messageIDs
}

// Release clears the lease only for its current owner and delays a pending retry.
func (s *MemoryStore) Release(messageID, leaseToken string, retryAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.messages[messageID]
	if !ok {
		return ErrMessageNotFound
	}
	if record.LeaseToken != leaseToken {
		return nil
	}
	record.LeaseUntil = time.Time{}
	record.LeaseToken = ""
	if record.Status == StatusPending {
		if record.NextAttemptAt.Before(retryAt) {
			record.NextAttemptAt = retryAt
		}
	}
	s.messages[messageID] = record
	return nil
}

// Unclaim clears the lease for its current owner and takes back the claimed attempt.
func (s *MemoryStore) Unclaim(messageID, leaseToken string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.messages[messageID]
	if !ok {
		return ErrMessageNotFound
	}
	if record.LeaseToken != leaseToken {
		return nil
	}
	record.LeaseUntil = time.Time{}
	record.LeaseToken = ""
	if record.Attempts > 0 {
		record.Attempts--
	}
	s.messages[messageID] = record
	return nil
}

// ListDeadLetters returns expired messages in expiration order.
func (s *MemoryStore) ListDeadLetters(limit int) ([]MessageRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireMessagesLocked(time.Now())

	messageIDs := make([]string, 0)
	for messageID, record := range s.messages {
		if record.Status == StatusDeadLetter {
			messageIDs = append(messageIDs, messageID)
		}
	}
	sort.Slice(messageIDs, func(i, j int) bool {
		left, right := s.messages[messageIDs[i]], s.messages[messageIDs[j]]
		leftExpiry := messageExpiresAt(left.Envelope)
		rightExpiry := messageExpiresAt(right.Envelope)
		if leftExpiry.Equal(rightExpiry) {
			return messageIDs[i] < messageIDs[j]
		}
		return leftExpiry.Before(rightExpiry)
	})
	if len(messageIDs) > limit {
		messageIDs = messageIDs[:limit]
	}
	records := make([]MessageRecord, 0, len(messageIDs))
	for _, messageID := range messageIDs {
		record, err := cloneRecord(s.messages[messageID])
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, nil
}

// ExpireDue moves messages whose TTL has elapsed into the dead-letter state.
func (s *MemoryStore) ExpireDue() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireMessagesLocked(time.Now())
	return nil
}

func (s *MemoryStore) expireMessagesLocked(now time.Time) {
	for messageID, record := range s.messages {
		if record.Status == StatusPending && messageExpired(record.Envelope, now) {
			record.Status = StatusDeadLetter
			record.LeaseUntil = time.Time{}
			record.LeaseToken = ""
			s.messages[messageID] = record
		}
	}
}

func messageExpired(envelope models.MessageEnvelope, now time.Time) bool {
	return envelope.TTL > 0 && !now.Before(messageExpiresAt(envelope))
}

func messageExpiresAt(envelope models.MessageEnvelope) time.Time {
	if envelope.TTL <= 0 {
		return time.Time{}
	}
	return envelope.Timestamp.Add(time.Duration(envelope.TTL) * time.Second)
}

// cloneRecord copies mutable fields so callers cannot mutate stored state.
func cloneRecord(record MessageRecord) (MessageRecord, error) {
	record.Encoded = append([]byte(nil), record.Encoded...)
	// Start from an empty envelope: json.Unmarshal reuses existing maps, so decoding
	// into the copied struct would write into the Payload map shared with the store.
	record.Envelope = models.MessageEnvelope{}
	if err := json.Unmarshal(record.Encoded, &record.Envelope); err != nil {
		return MessageRecord{}, err
	}
	return record, nil
}
