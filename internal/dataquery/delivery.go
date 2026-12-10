package dataquery

import (
	"crypto/sha256"
	"crypto/subtle"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func NewDeliveryRequest(id queue.EntryID, generation uint64, raw []byte) (DeliveryRequest, error) {
	if len(raw) != 32 {
		return DeliveryRequest{}, invalidQuery("raw token长度必须恰为32字节")
	}
	if err := validateEntryID(id); err != nil {
		return DeliveryRequest{}, invalidQuery("EntryID无效")
	}
	var token [32]byte
	copy(token[:], raw)
	return DeliveryRequest{entryID: id, generation: generation, rawToken: token}, nil
}

func (r DeliveryRequest) Validate() error {
	if err := validateEntryID(r.entryID); err != nil {
		return invalidQuery("EntryID无效")
	}
	return nil
}

func (r DeliveryRequest) Query() Query {
	hash := sha256.Sum256(r.rawToken[:])
	return Query{
		Kind:            KindDeliveryStatus,
		Consistency:     ConsistencyLinearizable,
		EntryID:         r.entryID,
		Generation:      r.generation,
		deliveryHash:    queue.TokenHash(hash),
		hasDeliveryHash: true,
	}
}

func ProjectDelivery(q Query, task *queue.TaskRecord, renew *queue.RenewReceipt, completion *queue.CompletionReceipt, disposition *queue.DispositionReceipt) DeliveryView {
	inactive := DeliveryView{State: DeliveryInactiveOrResultNotRetained}
	if q.Validate() != nil || task == nil || task.ID != q.EntryID || task.Generation != q.Generation {
		return inactive
	}

	view := inactive
	view.Receipts = matchingReceipts(q, renew, completion, disposition)
	if task.State == queue.StateLeased && task.HasActiveToken && tokenMatches(q, task.ActiveTokenHash) {
		view.State = DeliveryActive
		view.LeaseRevision = task.LeaseRevision
		view.LeaseDuration = task.LeaseDuration
		view.DeliveryCount = task.DeliveryCount
		return view
	}
	if (task.State == queue.StateAvailable || task.State == queue.StateRetryPending) && task.HasLateAckToken && tokenMatches(q, task.LateAckTokenHash) {
		view.State = DeliveryLateACKAllowed
		return view
	}
	return view
}

func matchingReceipts(q Query, renew *queue.RenewReceipt, completion *queue.CompletionReceipt, disposition *queue.DispositionReceipt) MatchingReceipts {
	var matches MatchingReceipts
	if renew != nil && renew.EntryID == q.EntryID && renew.Generation == q.Generation && tokenMatches(q, renew.TokenHash) {
		matches.Renew = &MatchingRenew{
			FromRevision: renew.FromRevision,
			ToRevision:   renew.ToRevision,
			Duration:     renew.Duration,
			FirstResult:  renew.FirstResult,
		}
	}
	if completion != nil && completion.EntryID == q.EntryID && completion.Generation == q.Generation && tokenMatches(q, completion.TokenHash) {
		result := completion.FirstResult
		matches.Completion = &result
	}
	if disposition != nil && disposition.EntryID == q.EntryID && disposition.Generation == q.Generation &&
		(disposition.Kind == queue.CmdRetryableNACK || disposition.Kind == queue.CmdPermanentNACK) && tokenMatches(q, disposition.TokenHash) {
		matches.Disposition = &MatchingDisposition{
			Kind:         disposition.Kind,
			FromRevision: disposition.FromRevision,
			FirstResult:  disposition.FirstResult,
		}
	}
	return matches
}

func tokenMatches(q Query, candidate queue.TokenHash) bool {
	if !q.hasDeliveryHash {
		return false
	}
	return subtle.ConstantTimeCompare(q.deliveryHash[:], candidate[:]) == 1
}
