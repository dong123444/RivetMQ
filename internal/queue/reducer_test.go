package queue

import (
	"crypto/sha256"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

// 测试命令使用明确的目标和位置，不承担 Broker 的接纳或耐久证明。
type reduceFixture struct {
	view  *testView
	index uint64
	id    EntryID
}

func reduceFixtureNew(t *testing.T, attempts uint32) *reduceFixture {
	t.Helper()
	f := &reduceFixture{view: newTestView(testQueueState()), index: 1}
	p := DefaultTaskPolicy(1)
	p.MaxDeliveryAttempts = attempts
	cmd := Command{Kind: CmdPublish, Publish: &PublishInput{Policy: p, Envelope: MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: "same-message", Headers: []Header{{Key: "a", Value: "immutable"}}}, Body: []byte("sensitive-body")}}}
	r, _, _ := f.run(t, cmd, CodeApplied)
	f.id = r.EntryID
	return f
}

func (f *reduceFixture) command(kind CommandKind) Command {
	task, _ := f.view.Task(f.id)
	return Command{Kind: kind, EntryID: f.id, Generation: task.Generation}
}

func (f *reduceFixture) run(t *testing.T, cmd Command, code ResultCode) (Result, MutationBatch, Effects) {
	t.Helper()
	f.index++
	cmd.QueueUID, cmd.PartitionUID = f.view.queue.QueueUID, f.view.queue.PartitionUID
	ctx := ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: f.index}}
	before := f.view.clone()
	b, r, e, err := Reduce(f.view, cmd, ctx)
	if err != nil {
		t.Fatalf("Reduce 内部错误：%v", err)
	}
	if r.Code != code {
		t.Fatalf("结果码：got=%s want=%s command=%s", r.Code, code, cmd.Kind)
	}
	if code != CodeApplied && (!b.Empty() || !e.Empty()) {
		t.Fatal("拒绝或历史回执产生写入/副作用")
	}
	if !reflect.DeepEqual(before, f.view) {
		t.Fatal("Reduce 改变了只读视图")
	}
	if err := f.view.apply(b); err != nil {
		t.Fatalf("原子应用失败：%v", err)
	}
	return r, b, e
}

func (f *reduceFixture) claim(t *testing.T, token TokenHash) (Result, Effects) {
	t.Helper()
	task, _ := f.view.Task(f.id)
	cmd := f.command(CmdClaim)
	cmd.Claim = &ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: token, LeaseDuration: task.Policy.LeaseDuration}
	r, _, e := f.run(t, cmd, CodeApplied)
	return r, e
}

func (f *reduceFixture) renew(token TokenHash, revision uint64) Command {
	cmd := f.command(CmdRenew)
	cmd.Renew = &RenewInput{TokenHash: token, ExpectedRevision: revision, LeaseDuration: 30 * time.Second}
	return cmd
}

func (f *reduceFixture) expire(token TokenHash, revision uint64) Command {
	task, _ := f.view.Task(f.id)
	cmd := f.command(CmdExpire)
	cmd.Expire = &ExpireInput{TokenHash: token, ExpectedRevision: revision, RetryDelay: time.Second, NextRetryGeneration: task.RetryGeneration + 1}
	return cmd
}

func (f *reduceFixture) nack(kind CommandKind, token TokenHash, revision uint64) Command {
	task, _ := f.view.Task(f.id)
	cmd := f.command(kind)
	cmd.NACK = &NACKInput{TokenHash: token, ExpectedRevision: revision, RetryDelay: time.Second, NextRetryGeneration: task.RetryGeneration + 1, Reason: "failed"}
	return cmd
}

func (f *reduceFixture) ready(t *testing.T) (Result, Effects) {
	t.Helper()
	task, _ := f.view.Task(f.id)
	cmd := f.command(CmdRetryReady)
	cmd.RetryReady = &RetryReadyInput{ExpectedRetryGeneration: task.RetryGeneration}
	r, _, e := f.run(t, cmd, CodeApplied)
	return r, e
}

func (f *reduceFixture) ack(token TokenHash) Command {
	cmd := f.command(CmdACK)
	cmd.ACK = &ACKInput{TokenHash: token}
	return cmd
}

func reduceFixtureAssertTimer(t *testing.T, e Effects, kind TimerKind, token TokenHash, revision, retry uint64, duration time.Duration) {
	t.Helper()
	for _, timer := range e.Timers {
		if timer.Kind == kind {
			if timer.TokenHash != token || timer.LeaseRevision != revision || timer.RetryGeneration != retry || timer.Duration != duration {
				t.Fatal("计时 Effect 的 fencing 或时长错误")
			}
			return
		}
	}
	t.Fatalf("缺少计时 Effect %s", kind)
}

func TestReducePublishIdentityFreezeAndAliases(t *testing.T) {
	view := newTestView(testQueueState())
	p := DefaultTaskPolicy(1)
	body := []byte("original-body")
	headers := []Header{{Key: "a", Value: "original-header"}}
	cmd := Command{Kind: CmdPublish, QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID, Publish: &PublishInput{Policy: p, Envelope: MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: "same", Headers: headers}, Body: body}}}
	ctx := ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 2, Ordinal: 5}}
	b, r, e, err := Reduce(view, cmd, ctx)
	if err != nil || r.Code != CodeApplied || len(b.TaskWrites) != 1 {
		t.Fatalf("Publish 尚未实现：code=%s err=%v", r.Code, err)
	}
	task := b.TaskWrites[0]
	if task.ID.Position != ctx.Position || task.ReadySequence != ctx.Position || task.Generation != 0 || task.Body.Checksum != sha256.Sum256(body) || task.Body.SizeBytes != uint64(len(body)) {
		t.Fatal("Publish 身份、正文校验或初始 generation 错误")
	}
	if len(e.NotifyReady) != 1 || e.NotifyReady[0] != task.ID || len(e.Timers) != 0 {
		t.Fatal("Publish 唤醒意图错误")
	}
	body[0], headers[0].Value = 'X', "changed"
	cmd.Publish.Policy.MaxDeliveryAttempts = 1
	if task.Metadata.Headers[0].Value != "original-header" || b.TaskWrites[0].Policy != p || b.TaskWrites[0].Body != task.Body {
		t.Fatal("输入别名改变冻结任务")
	}
	if err := view.apply(b); err != nil {
		t.Fatal(err)
	}
	ctx.Position.Ordinal++
	b2, r2, _, err := Reduce(view, cmd, ctx)
	if err != nil || r2.Code != CodeApplied || r.EntryID == r2.EntryID || b2.TaskWrites[0].Metadata.MessageID != task.Metadata.MessageID {
		t.Fatal("相同 MessageID 的不同位置被去重")
	}
	ctx.Position = task.ID.Position
	b3, r3, e3, err := Reduce(view, cmd, ctx)
	if err == nil && r3.Code != CodeConflict {
		t.Fatal("重复应用位置允许覆盖 Publish 目标")
	}
	if !b3.Empty() || !e3.Empty() {
		t.Fatal("重复 Publish 位置产生部分副作用")
	}
}

func TestReducePublishClaimRenewACK(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	token := TokenHash{1}
	r, e := f.claim(t, token)
	if r.DeliveryCount != 1 || r.LeaseRevision != 1 || r.LeaseDuration != 30*time.Second {
		t.Fatal("Claim 首次结果错误")
	}
	reduceFixtureAssertTimer(t, e, TimerStartLease, token, 1, 0, 30*time.Second)
	r, _, e = f.run(t, f.renew(token, 1), CodeApplied)
	if r.LeaseRevision != 2 {
		t.Fatal("Renew 未推进 revision")
	}
	reduceFixtureAssertTimer(t, e, TimerCancelLease, token, 1, 0, 0)
	reduceFixtureAssertTimer(t, e, TimerStartLease, token, 2, 0, 30*time.Second)
	r, b, e := f.run(t, f.ack(token), CodeApplied)
	if r.DeliveryCount != 1 || len(b.CompletionReceiptWrites) != 1 || b.TaskWrites[0].State != StateCompleted {
		t.Fatal("ACK 未原子保存完成证明")
	}
	reduceFixtureAssertTimer(t, e, TimerCancelLease, token, 2, 0, 0)
	f.run(t, f.ack(token), CodeAlreadyApplied)
	f.run(t, f.ack(TokenHash{2}), CodeConflict)
}

func TestReceiptRenewHistoricalAndConflictOrder(t *testing.T) {
	for _, end := range []string{"expire", "ack"} {
		t.Run(end, func(t *testing.T) {
			f := reduceFixtureNew(t, 11)
			token := TokenHash{1}
			f.claim(t, token)
			original := f.renew(token, 1)
			first, _, _ := f.run(t, original, CodeApplied)
			if end == "expire" {
				f.run(t, f.expire(token, 2), CodeApplied)
			} else {
				f.run(t, f.ack(token), CodeApplied)
			}
			replayed, _, _ := f.run(t, original, CodeAlreadyApplied)
			first.Code = CodeAlreadyApplied
			if first != replayed {
				t.Fatal("历史 Renew 没有返回首次字段")
			}
			changed := f.renew(token, 1)
			changed.Renew.LeaseDuration = time.Minute
			f.run(t, changed, CodeConflict)
			changed.Renew.LeaseDuration = -time.Second
			f.run(t, changed, CodeInvalidCommand)
		})
	}
}

func TestReduceRenewExpireLogOrder(t *testing.T) {
	t.Run("renew-first", func(t *testing.T) {
		f := reduceFixtureNew(t, 11)
		token := TokenHash{1}
		f.claim(t, token)
		old := f.expire(token, 1)
		f.run(t, f.renew(token, 1), CodeApplied)
		f.run(t, old, CodeStaleFence)
		if f.view.tasks[f.id].State != StateLeased {
			t.Fatal("旧 Expire 使新租约过期")
		}
	})
	t.Run("expire-first", func(t *testing.T) {
		f := reduceFixtureNew(t, 11)
		token := TokenHash{1}
		f.claim(t, token)
		f.run(t, f.expire(token, 1), CodeApplied)
		f.run(t, f.renew(token, 1), CodeInvalidState)
	})
}

func TestReduceLateACKThreePoints(t *testing.T) {
	for _, point := range []string{"retry-pending", "available", "new-claim"} {
		t.Run(point, func(t *testing.T) {
			f := reduceFixtureNew(t, 11)
			token := TokenHash{1}
			f.claim(t, token)
			_, _, e := f.run(t, f.expire(token, 1), CodeApplied)
			reduceFixtureAssertTimer(t, e, TimerStartRetry, TokenHash{}, 0, 1, time.Second)
			if point != "retry-pending" {
				f.ready(t)
			}
			if point == "new-claim" {
				f.claim(t, TokenHash{2})
				f.run(t, f.ack(token), CodeStaleFence)
				if f.view.tasks[f.id].State != StateLeased {
					t.Fatal("旧 ACK 改变新租约")
				}
			} else {
				f.run(t, f.ack(token), CodeApplied)
				cmd := f.command(CmdRetryReady)
				cmd.RetryReady = &RetryReadyInput{ExpectedRetryGeneration: 1}
				f.run(t, cmd, CodeStaleFence)
			}
		})
	}
}

func TestReduceFinalAttemptsAndIgnoredRetryParameters(t *testing.T) {
	for _, attempts := range []uint32{1, 11} {
		for _, kind := range []CommandKind{CmdExpire, CmdRetryableNACK} {
			t.Run(string(kind)+"-"+string(rune('A'+attempts)), func(t *testing.T) {
				f := reduceFixtureNew(t, attempts)
				for count := uint32(1); count <= attempts; count++ {
					token := TokenHash{byte(count)}
					f.claim(t, token)
					var cmd Command
					if kind == CmdExpire {
						cmd = f.expire(token, 1)
					} else {
						cmd = f.nack(kind, token, 1)
					}
					if count == attempts {
						if cmd.Expire != nil {
							cmd.Expire.NextRetryGeneration = 0
							cmd.Expire.RetryDelay = time.Hour
						} else {
							cmd.NACK.NextRetryGeneration = 0
							cmd.NACK.RetryDelay = time.Hour
						}
					}
					_, _, e := f.run(t, cmd, CodeApplied)
					task := f.view.tasks[f.id]
					if task.DeliveryCount != count {
						t.Fatal("失败操作改变 Claim 计数")
					}
					if count == attempts {
						if task.State != StateDLQ || task.HasLateAckToken {
							t.Fatal("最终失败没有形成稳定 DLQ")
						}
						for _, timer := range e.Timers {
							if timer.Kind == TimerStartRetry {
								t.Fatal("最终失败启动重试")
							}
						}
						f.run(t, f.ack(token), CodeInvalidState)
						cmd = f.command(CmdRetryReady)
						cmd.RetryReady = &RetryReadyInput{ExpectedRetryGeneration: 1}
						f.run(t, cmd, CodeStaleFence)
					} else {
						f.ready(t)
					}
				}
			})
		}
	}
}

func TestReceiptNACKHistoricalLeaderChoicesAndConflicts(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	token := TokenHash{1}
	f.claim(t, token)
	cmd := f.nack(CmdRetryableNACK, token, 1)
	first, _, _ := f.run(t, cmd, CodeApplied)
	if f.view.tasks[f.id].HasLateAckToken {
		t.Fatal("主动 NACK 保留晚 ACK 权利")
	}
	f.run(t, f.ack(token), CodeStaleFence)
	f.ready(t)
	changed := f.nack(CmdRetryableNACK, token, 1)
	changed.NACK.RetryDelay, changed.NACK.NextRetryGeneration = time.Hour, 999
	replayed, _, _ := f.run(t, changed, CodeAlreadyApplied)
	first.Code = CodeAlreadyApplied
	if replayed != first || replayed.RetryDelay != time.Second {
		t.Fatal("重放 NACK 未返回首次 Leader 选择")
	}
	changed.NACK.Reason = "different"
	f.run(t, changed, CodeConflict)
	changed.NACK.Reason = "failed"
	changed.Kind = CmdPermanentNACK
	f.run(t, changed, CodeConflict)
	changed.NACK.RetryDelay = -time.Second
	f.run(t, changed, CodeInvalidCommand)
}

func TestReducePermanentNACKDoesNotWait(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	token := TokenHash{1}
	f.claim(t, token)
	cmd := f.nack(CmdPermanentNACK, token, 1)
	cmd.NACK.RetryDelay, cmd.NACK.NextRetryGeneration = time.Hour, 0
	_, _, e := f.run(t, cmd, CodeApplied)
	task := f.view.tasks[f.id]
	if task.State != StateDLQ || task.DeliveryCount != 1 || task.RetryGeneration != 0 || task.HasLateAckToken {
		t.Fatal("PermanentNACK 转换错误")
	}
	if len(e.Timers) != 2 || e.Timers[0].Kind != TimerCancelLease || e.Timers[1].Kind != TimerStartRedriveCooldown {
		t.Fatal("PermanentNACK 应只取消活动租约")
	}
	f.run(t, cmd, CodeAlreadyApplied)
	f.run(t, f.ack(token), CodeInvalidState)
}

func TestFenceLifecyclePermissionsAndNoGenesis(t *testing.T) {
	for _, mode := range []QueueMode{ModeActive, ModePausedPublish, ModePausedClaim, ModePausedAll, ModeDraining, ModeCreating, ModeDeleted} {
		for _, owner := range []OwnerGroupState{OwnerActive, OwnerArchived} {
			t.Run(string(mode)+"/"+string(owner), func(t *testing.T) {
				f := reduceFixtureNew(t, 11)
				token := TokenHash{1}
				f.claim(t, token)
				original := f.renew(token, 1)
				f.run(t, original, CodeApplied)
				f.view.queue.Fence.Mode, f.view.queue.OwnerState = mode, owner
				blocked := owner == OwnerArchived || mode == ModeDeleted || mode == ModeCreating
				code := CodeAlreadyApplied
				if blocked {
					if mode == ModeCreating && owner != OwnerArchived {
						code = CodeInvalidState
					} else {
						code = CodeQueueDeleted
					}
				}
				f.run(t, original, code)
				cmd := Command{Kind: CmdQueueFence, Fence: &QueueFenceInput{Epoch: 100, Mode: ModeActive}}
				if !blocked {
					code = CodeApplied
				} else if mode == ModeCreating && owner != OwnerArchived {
					code = CodeInvalidState
				} else {
					code = CodeQueueDeleted
				}
				f.run(t, cmd, code)
				// 可用任务和活动租约分别验收各类命令的 apply 许可。
				for _, kind := range []CommandKind{CmdPublish, CmdClaim, CmdRenew, CmdACK, CmdRetryableNACK, CmdExpire, CmdRetryReady} {
					g := reduceFixtureNew(t, 11)
					var target Command
					switch kind {
					case CmdPublish:
						target = Command{Kind: kind, Publish: &PublishInput{Policy: DefaultTaskPolicy(1), Envelope: MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: "new"}}}}
					case CmdClaim:
						task := g.view.tasks[g.id]
						target = g.command(kind)
						target.Claim = &ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: token, LeaseDuration: task.Policy.LeaseDuration}
					default:
						g.claim(t, token)
						switch kind {
						case CmdRenew:
							target = g.renew(token, 1)
						case CmdACK:
							target = g.ack(token)
						case CmdRetryableNACK:
							target = g.nack(kind, token, 1)
						case CmdExpire:
							target = g.expire(token, 1)
						case CmdRetryReady:
							g.run(t, g.expire(token, 1), CodeApplied)
							target = g.command(kind)
							target.RetryReady = &RetryReadyInput{ExpectedRetryGeneration: 1}
						}
					}
					g.view.queue.Fence.Mode, g.view.queue.OwnerState = mode, owner
					want := CodeApplied
					if blocked {
						if mode == ModeCreating && owner != OwnerArchived {
							want = CodeInvalidState
						} else {
							want = CodeQueueDeleted
						}
					} else if kind == CmdPublish && (mode == ModePausedPublish || mode == ModePausedAll || mode == ModeDraining) || kind == CmdClaim && (mode == ModePausedClaim || mode == ModePausedAll) {
						want = CodeInvalidState
					}
					g.run(t, target, want)
				}
			})
		}
	}

	f := reduceFixtureNew(t, 11)
	f.run(t, Command{Kind: CmdQueueFence, Fence: &QueueFenceInput{Epoch: 2, Mode: ModePausedAll}}, CodeApplied)
	first := f.view.queue.Fence
	f.run(t, Command{Kind: CmdQueueFence, Fence: &QueueFenceInput{Epoch: 1, Mode: ModeActive}}, CodeStaleFence)
	f.run(t, Command{Kind: CmdQueueFence, Fence: &QueueFenceInput{Epoch: 2, Mode: ModePausedAll}}, CodeAlreadyApplied)
	f.run(t, Command{Kind: CmdQueueFence, Fence: &QueueFenceInput{Epoch: 2, Mode: ModeActive}}, CodeConflict)
	if f.view.queue.Fence != first {
		t.Fatal("重复或旧 fence 改变首次位置")
	}
}

func TestReduceFencesAndFrozenDuration(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	token := TokenHash{1}
	task := f.view.tasks[f.id]
	claim := f.command(CmdClaim)
	claim.Claim = &ClaimInput{ExpectedReadySequence: Position{Index: 999}, TokenHash: token, LeaseDuration: task.Policy.LeaseDuration}
	f.run(t, claim, CodeStaleFence)
	claim.Claim.ExpectedReadySequence = task.ReadySequence
	claim.Claim.LeaseDuration = time.Minute
	f.run(t, claim, CodeConflict)
	f.claim(t, token)
	claim.Claim.LeaseDuration = task.Policy.LeaseDuration
	f.run(t, claim, CodeInvalidState)
	f.run(t, f.renew(TokenHash{2}, 1), CodeStaleFence)
	f.run(t, f.renew(token, 2), CodeStaleFence)
	cmd := f.renew(token, 1)
	cmd.Renew.LeaseDuration = time.Minute
	f.run(t, cmd, CodeConflict)
	cmd = f.ack(token)
	cmd.Generation = 1
	f.run(t, cmd, CodeStaleFence)
	f.run(t, f.expire(TokenHash{2}, 1), CodeStaleFence)
	f.run(t, f.nack(CmdRetryableNACK, token, 2), CodeStaleFence)
	cmd = f.expire(token, 1)
	cmd.Expire.NextRetryGeneration = 2
	f.run(t, cmd, CodeStaleFence)
	cmd.Expire.NextRetryGeneration = 1
	cmd.Expire.RetryDelay = time.Hour
	f.run(t, cmd, CodeInvalidCommand)
	f.run(t, f.expire(token, 1), CodeApplied)
	cmd = f.command(CmdRetryReady)
	cmd.RetryReady = &RetryReadyInput{ExpectedRetryGeneration: 2}
	f.run(t, cmd, CodeStaleFence)
	r, e := f.ready(t)
	if r.AppliedPosition != f.view.tasks[f.id].ReadySequence || f.view.tasks[f.id].ID != f.id || len(e.NotifyReady) != 1 {
		t.Fatal("RetryReady 没有进入当前位置 tail")
	}
	cmd.RetryReady.ExpectedRetryGeneration = 1
	f.run(t, cmd, CodeStaleFence)
}

func TestReduceCountersDoNotWrap(t *testing.T) {
	t.Run("renew", func(t *testing.T) {
		f := reduceFixtureNew(t, 11)
		token := TokenHash{1}
		f.claim(t, token)
		r, _, _ := f.run(t, f.renew(token, 1), CodeApplied)
		task := f.view.tasks[f.id]
		task.LeaseRevision = math.MaxUint64
		f.view.tasks[f.id] = task
		receipt := f.view.renew[f.id]
		receipt.FromRevision = math.MaxUint64 - 1
		receipt.ToRevision = math.MaxUint64
		receipt.FirstResult = r
		receipt.FirstResult.LeaseRevision = math.MaxUint64
		base := f.renew(token, math.MaxUint64-1)
		base.QueueUID, base.PartitionUID = f.view.queue.QueueUID, f.view.queue.PartitionUID
		var err error
		receipt.Fingerprint, err = RenewFingerprint(base)
		if err != nil {
			t.Fatal(err)
		}
		f.view.renew[f.id] = receipt
		f.run(t, f.renew(token, math.MaxUint64), CodeConflict)
	})
	t.Run("retry", func(t *testing.T) {
		f := reduceFixtureNew(t, 11)
		token := TokenHash{1}
		f.claim(t, token)
		task := f.view.tasks[f.id]
		task.RetryGeneration = math.MaxUint64
		f.view.tasks[f.id] = task
		cmd := f.expire(token, 1)
		cmd.Expire.NextRetryGeneration = 1
		f.run(t, cmd, CodeConflict)
	})
	t.Run("delivery", func(t *testing.T) {
		f := reduceFixtureNew(t, math.MaxUint32)
		token := TokenHash{1}
		f.claim(t, token)
		task := f.view.tasks[f.id]
		task.DeliveryCount = math.MaxUint32
		f.view.tasks[f.id] = task
		// 最大计数的活动租约是最终机会，过期后进入 DLQ；不能再领取并绕回零。
		result, _, _ := f.run(t, f.expire(token, 1), CodeApplied)
		if result.DeliveryCount != math.MaxUint32 || f.view.tasks[f.id].State != StateDLQ {
			t.Fatal("最大投递计数的最后机会没有稳定进入 DLQ")
		}
		cmd := f.command(CmdClaim)
		cmd.Claim = &ClaimInput{ExpectedReadySequence: Position{Index: 2}, TokenHash: TokenHash{2}, LeaseDuration: task.Policy.LeaseDuration}
		f.run(t, cmd, CodeInvalidState)
	})
}

func TestReduceErrorsAndMissingCurrentProof(t *testing.T) {
	for _, problem := range []string{"ctx", "queue", "task", "identity", "completion", "renew", "disposition", "receipt-result"} {
		t.Run(problem, func(t *testing.T) {
			f := reduceFixtureNew(t, 11)
			token := TokenHash{1}
			f.claim(t, token)
			cmd := f.ack(token)
			ctx := ApplyContext{QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID, Position: Position{Index: 100}}
			switch problem {
			case "ctx":
				ctx.Position.Index = 0
			case "queue":
				f.view.queue.Fence.Epoch = 0
			case "task":
				task := f.view.tasks[f.id]
				task.HasActiveToken = false
				f.view.tasks[f.id] = task
			case "identity":
				task := f.view.tasks[f.id]
				task.QueueUID = "foreign"
				f.view.tasks[f.id] = task
			case "completion":
				f.run(t, cmd, CodeApplied)
				delete(f.view.completion, f.id)
			case "renew":
				f.run(t, f.renew(token, 1), CodeApplied)
				delete(f.view.renew, f.id)
			case "disposition":
				f.run(t, f.nack(CmdRetryableNACK, token, 1), CodeApplied)
				delete(f.view.disposition, f.id)
			case "receipt-result":
				f.run(t, f.renew(token, 1), CodeApplied)
				receipt := f.view.renew[f.id]
				receipt.FirstResult.Generation++
				f.view.renew[f.id] = receipt
			}
			cmd.QueueUID, cmd.PartitionUID = f.view.queue.QueueUID, f.view.queue.PartitionUID
			before := f.view.clone()
			b, _, e, err := Reduce(f.view, cmd, ctx)
			if err == nil || !b.Empty() || !e.Empty() || !reflect.DeepEqual(before, f.view) {
				t.Fatal("不一致视图未产生无副作用的内部错误")
			}
			if strings.Contains(err.Error(), "sensitive-body") || strings.Contains(err.Error(), "ActiveTokenHash") {
				t.Fatal("错误信息泄露正文或 token 字段")
			}
		})
	}
}

func TestReduceIdentityAndMissingReceiptDoNotInventProof(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	token := TokenHash{1}
	f.claim(t, token)
	cmd := f.ack(token)
	cmd.EntryID.Position.Index = 999
	f.run(t, cmd, CodeNotFound)
	cmd = f.renew(token, 1)
	cmd.Generation++
	f.run(t, cmd, CodeStaleFence)
	cmd = f.ack(token)
	cmd.QueueUID = "foreign"
	cmd.PartitionUID = f.view.queue.PartitionUID
	ctx := ApplyContext{QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID, Position: Position{Index: 100}}
	b, r, e, err := Reduce(f.view, cmd, ctx)
	if err != nil || r.Code != CodeQueueIDMismatch || !b.Empty() || !e.Empty() {
		t.Fatal("跨 Queue 没有明确拒绝")
	}
	cmd.QueueUID = f.view.queue.QueueUID
	cmd.PartitionUID = "foreign"
	cmd.EntryID.PartitionUID = "foreign"
	b, r, e, err = Reduce(f.view, cmd, ctx)
	if err != nil || r.Code != CodeQueueIDMismatch || !b.Empty() || !e.Empty() {
		t.Fatal("跨 Partition 没有明确拒绝")
	}
	// 首次 Claim 没有 Renew 回执合法，不会补造历史证明。
	if len(f.view.renew) != 0 || len(f.view.completion) != 0 || len(f.view.disposition) != 0 {
		t.Fatal("不存在的证明被补写")
	}
}

func TestReduceNegativeDurationsAndMalformedUnion(t *testing.T) {
	f := reduceFixtureNew(t, 1)
	token := TokenHash{1}
	f.claim(t, token)
	for _, kind := range []CommandKind{CmdRenew, CmdExpire, CmdRetryableNACK, CmdPermanentNACK} {
		var cmd Command
		switch kind {
		case CmdRenew:
			cmd = f.renew(token, 1)
			cmd.Renew.LeaseDuration = -time.Second
		case CmdExpire:
			cmd = f.expire(token, 1)
			cmd.Expire.RetryDelay = -time.Second
		default:
			cmd = f.nack(kind, token, 1)
			cmd.NACK.RetryDelay = -time.Second
		}
		f.run(t, cmd, CodeInvalidCommand)
	}
	bad := f.ack(token)
	bad.Renew = &RenewInput{LeaseDuration: time.Second, ExpectedRevision: 1}
	f.run(t, bad, CodeInvalidCommand)
	f.run(t, Command{Kind: "UNKNOWN"}, CodeInvalidCommand)
}

func TestReduceEventsAndStoredRecordsRemainSafe(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	token := TokenHash{1, 2, 3}
	_, e := f.claim(t, token)
	if len(e.Events) != 1 || e.Events[0].Command != CmdClaim || e.Events[0].FromState != StateAvailable || e.Events[0].ToState != StateLeased {
		t.Fatal("安全 transition event 内容错误")
	}
	encoded, err := json.Marshal(e.Events)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"Body", "body", "Token", "token", "sensitive-body", "immutable"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatal("transition event 含有敏感字段")
		}
	}
	before := f.view.clone()
	cmd := f.renew(token, 1)
	cmd.QueueUID = f.view.queue.QueueUID
	cmd.PartitionUID = f.view.queue.PartitionUID
	b, _, _, err := Reduce(f.view, cmd, ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 100}})
	if err != nil {
		t.Fatal(err)
	}
	b.TaskWrites[0].Metadata.Headers[0].Value = "mutated-output"
	if !reflect.DeepEqual(before, f.view) {
		t.Fatal("mutation 输出与只读视图共享切片")
	}
}

func TestReduceEffectsCompleteFencesForNonzeroGeneration(t *testing.T) {
	view := newTestView(testQueueState())
	task := validTestTask()
	task.Generation = 7
	view.tasks[task.ID] = task.Clone()
	token := TokenHash{7, 3}
	id := task.ID
	common := Command{QueueUID: task.QueueUID, PartitionUID: id.PartitionUID, EntryID: id, Generation: 7}
	lease := task.Policy.LeaseDuration
	steps := []struct {
		kind     CommandKind
		from, to TaskState
		revision uint64
		timers   []TimerEffect
		notify   []EntryID
	}{
		{kind: CmdClaim, from: StateAvailable, to: StateLeased, revision: 1, timers: []TimerEffect{{Kind: TimerStartLease, EntryID: id, Generation: 7, TokenHash: token, LeaseRevision: 1, Duration: lease}}},
		{kind: CmdRenew, from: StateLeased, to: StateLeased, revision: 2, timers: []TimerEffect{{Kind: TimerCancelLease, EntryID: id, Generation: 7, TokenHash: token, LeaseRevision: 1}, {Kind: TimerStartLease, EntryID: id, Generation: 7, TokenHash: token, LeaseRevision: 2, Duration: lease}}},
		{kind: CmdExpire, from: StateLeased, to: StateRetryPending, timers: []TimerEffect{{Kind: TimerCancelLease, EntryID: id, Generation: 7, TokenHash: token, LeaseRevision: 2}, {Kind: TimerStartRetry, EntryID: id, Generation: 7, RetryGeneration: 1, Duration: time.Second}}},
		{kind: CmdRetryReady, from: StateRetryPending, to: StateAvailable, timers: []TimerEffect{{Kind: TimerCancelRetry, EntryID: id, Generation: 7, RetryGeneration: 1}}, notify: []EntryID{id}},
	}
	for i, step := range steps {
		cmd := common
		cmd.Kind = step.kind
		switch step.kind {
		case CmdClaim:
			cmd.Claim = &ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: token, LeaseDuration: lease}
		case CmdRenew:
			cmd.Renew = &RenewInput{TokenHash: token, ExpectedRevision: 1, LeaseDuration: lease}
		case CmdExpire:
			cmd.Expire = &ExpireInput{TokenHash: token, ExpectedRevision: 2, RetryDelay: time.Second, NextRetryGeneration: 1}
		case CmdRetryReady:
			cmd.RetryReady = &RetryReadyInput{ExpectedRetryGeneration: 1}
		}
		ctx := ApplyContext{QueueUID: task.QueueUID, PartitionUID: id.PartitionUID, Position: Position{Index: uint64(i + 20), Ordinal: 3}}
		before := view.clone()
		batch, result, effects, err := Reduce(view, cmd, ctx)
		if err != nil || result.Code != CodeApplied {
			t.Fatalf("generation=7 转换失败：kind=%s code=%s err=%v", step.kind, result.Code, err)
		}
		if !reflect.DeepEqual(effects.Timers, step.timers) {
			t.Fatalf("完整 timer fencing 或精确数量错误：kind=%s", step.kind)
		}
		if !reflect.DeepEqual(effects.NotifyReady, step.notify) {
			t.Fatalf("ready 唤醒的目标或数量错误：kind=%s", step.kind)
		}
		wantEvent := TransitionEvent{QueueUID: task.QueueUID, PartitionUID: id.PartitionUID, EntryID: id, Generation: 7, Position: ctx.Position, Command: step.kind, FromState: step.from, ToState: step.to, DeliveryCount: 1, LeaseRevision: step.revision, Code: CodeApplied}
		if !reflect.DeepEqual(effects.Events, []TransitionEvent{wantEvent}) {
			t.Fatalf("transition event 目标、generation 或字段错误：kind=%s", step.kind)
		}
		if len(batch.TaskWrites) != 1 || batch.TaskWrites[0].ID != id || batch.TaskWrites[0].Generation != 7 || batch.TaskWrites[0].State != step.to || batch.FenceWrite != nil || len(batch.CompletionReceiptWrites) != 0 || len(batch.DispositionReceiptWrites) != 0 {
			t.Fatalf("转换的 mutation 目标或数量错误：kind=%s", step.kind)
		}
		wantRenew := 0
		if step.kind == CmdRenew {
			wantRenew = 1
		}
		if len(batch.RenewReceiptWrites) != wantRenew || result.EntryID != id || result.Generation != 7 || result.AppliedPosition != ctx.Position || result.DeliveryCount != 1 || result.LeaseRevision != step.revision {
			t.Fatalf("首次结果或回执数量错误：kind=%s", step.kind)
		}
		if !reflect.DeepEqual(before, view) {
			t.Fatal("Reduce 修改了 generation=7 的只读视图")
		}
		if err := view.apply(batch); err != nil {
			t.Fatal(err)
		}
		task = view.tasks[id]
		if err := task.Validate(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReceiptHistoryDoesNotBypassIdentityGenerationOrMaintenance(t *testing.T) {
	for _, operation := range []CommandKind{CmdRenew, CmdRetryableNACK, CmdPermanentNACK, CmdACK} {
		t.Run(string(operation), func(t *testing.T) {
			f := reduceFixtureNew(t, 11)
			token := TokenHash{1}
			f.claim(t, token)
			var original Command
			switch operation {
			case CmdRenew:
				original = f.renew(token, 1)
			case CmdACK:
				original = f.ack(token)
			default:
				original = f.nack(operation, token, 1)
			}
			first, _, _ := f.run(t, original, CodeApplied)
			original.QueueUID, original.PartitionUID = f.view.queue.QueueUID, f.view.queue.PartitionUID
			baseline := f.view.clone()
			for _, boundary := range []string{"generation", "queue", "partition", "deleted", "archived"} {
				t.Run(boundary, func(t *testing.T) {
					view := baseline.clone()
					cmd := original
					want := CodeQueueIDMismatch
					switch boundary {
					case "generation":
						cmd.Generation++
						want = CodeStaleFence
					case "queue":
						cmd.QueueUID = "other-queue"
					case "partition":
						cmd.PartitionUID = "other-partition"
						cmd.EntryID.PartitionUID = cmd.PartitionUID
					case "deleted":
						view.queue.Fence.Mode = ModeDeleted
						want = CodeQueueDeleted
					case "archived":
						view.queue.OwnerState = OwnerArchived
						want = CodeQueueDeleted
					}
					if err := cmd.Validate(); err != nil {
						t.Fatalf("边界用例带入无关静态错误：%v", err)
					}
					ctx := ApplyContext{QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID, Position: Position{Index: 100}}
					before := view.clone()
					batch, result, effects, err := Reduce(view, cmd, ctx)
					if err != nil || result.Code != want || !batch.Empty() || !effects.Empty() || !reflect.DeepEqual(before, view) {
						t.Fatalf("匹配历史 token 绕过边界：boundary=%s code=%s err=%v", boundary, result.Code, err)
					}
				})
			}
			// 每个反例均来自独立克隆，合法原历史必须仍保留完整首次结果。
			replayed, _, _ := f.run(t, original, CodeAlreadyApplied)
			first.Code = CodeAlreadyApplied
			if replayed != first || !reflect.DeepEqual(baseline, f.view) {
				t.Fatal("合法历史重试改变首次字段或回执")
			}
		})
	}
}

func TestReceiptACKReturnsCompleteFirstResultWithoutMutation(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	token := TokenHash{9}
	f.claim(t, token)
	f.run(t, f.renew(token, 1), CodeApplied)
	first, _, _ := f.run(t, f.ack(token), CodeApplied)
	receipt, exists := f.view.CompletionReceipt(f.id)
	if !exists || receipt.FirstResult != first || first.DeliveryCount != 1 || first.AppliedPosition.Index == 0 {
		t.Fatal("首次 ACK 没有保存完整原结果")
	}
	before := f.view.clone()
	replayed, batch, effects := f.run(t, f.ack(token), CodeAlreadyApplied)
	first.Code = CodeAlreadyApplied
	if replayed != first || !batch.Empty() || !effects.Empty() || f.view.completion[f.id] != receipt || !reflect.DeepEqual(before, f.view) {
		t.Fatal("ACK 历史重试没有保留首次字段和完成回执")
	}
}

func TestReduceReadyNACKRequiresCurrentProof(t *testing.T) {
	for _, damage := range []string{"missing", "count", "retry-generation"} {
		t.Run(damage, func(t *testing.T) {
			f := reduceFixtureNew(t, 11)
			token := TokenHash{3}
			f.claim(t, token)
			f.run(t, f.nack(CmdRetryableNACK, token, 1), CodeApplied)
			f.ready(t)
			receipt := f.view.disposition[f.id]
			switch damage {
			case "missing":
				delete(f.view.disposition, f.id)
			case "count":
				// 通用历史校验仍允许小于当前次数，但这里必须是当前主动重试证明。
				task := f.view.tasks[f.id]
				task.DeliveryCount++
				f.view.tasks[f.id] = task
			case "retry-generation":
				receipt.FirstResult.RetryGeneration--
				f.view.disposition[f.id] = receipt
			}
			task := f.view.tasks[f.id]
			cmd := f.command(CmdClaim)
			cmd.Claim = &ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: TokenHash{4}, LeaseDuration: task.Policy.LeaseDuration}
			reduceAssertDamagedView(t, f, cmd)
		})
	}
}

func TestReduceHistoricalResultRejectsContradictoryFields(t *testing.T) {
	for _, damage := range []string{"renew-delay", "renew-future-retry", "renew-current-retry", "completion-retry"} {
		t.Run(damage, func(t *testing.T) {
			f := reduceFixtureNew(t, 11)
			token := TokenHash{5}
			f.claim(t, token)
			if damage == "renew-current-retry" || damage == "completion-retry" {
				f.run(t, f.expire(token, 1), CodeApplied)
				f.ready(t)
				token = TokenHash{6}
				f.claim(t, token)
			}
			cmd := f.renew(token, 1)
			if damage == "completion-retry" {
				cmd = f.ack(token)
			}
			f.run(t, cmd, CodeApplied)
			if damage == "completion-retry" {
				receipt := f.view.completion[f.id]
				receipt.FirstResult.RetryGeneration--
				f.view.completion[f.id] = receipt
			} else {
				receipt := f.view.renew[f.id]
				switch damage {
				case "renew-delay":
					receipt.FirstResult.RetryDelay = time.Second
				case "renew-future-retry":
					receipt.FirstResult.RetryGeneration++
				case "renew-current-retry":
					receipt.FirstResult.RetryGeneration--
				}
				f.view.renew[f.id] = receipt
			}
			reduceAssertDamagedView(t, f, cmd)
		})
	}
}

func TestReduceImpossibleLateACKRightsFailClosed(t *testing.T) {
	for _, damage := range []string{"pending-exhausted", "available-exhausted", "available-undelivered"} {
		t.Run(damage, func(t *testing.T) {
			f := reduceFixtureNew(t, 11)
			token := TokenHash{7}
			f.claim(t, token)
			f.run(t, f.expire(token, 1), CodeApplied)
			if damage != "pending-exhausted" {
				f.ready(t)
			}
			task := f.view.tasks[f.id]
			task.DeliveryCount = task.Policy.MaxDeliveryAttempts
			if damage == "available-undelivered" {
				task.DeliveryCount = 0
			}
			f.view.tasks[f.id] = task
			reduceAssertDamagedView(t, f, f.ack(token))
		})
	}
}

func reduceAssertDamagedView(t *testing.T, f *reduceFixture, cmd Command) {
	t.Helper()
	cmd.QueueUID, cmd.PartitionUID = f.view.queue.QueueUID, f.view.queue.PartitionUID
	ctx := ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 100}}
	before := f.view.clone()
	batch, _, effects, err := Reduce(f.view, cmd, ctx)
	if err == nil || !replayBatchEmpty(batch) || !replayEffectsEmpty(effects) || !reflect.DeepEqual(before, f.view) {
		t.Fatal("损坏视图没有返回内部错误，或产生了写入/副作用")
	}
}
