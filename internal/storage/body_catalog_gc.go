package storage

type BodyDeleteTicket struct {
	catalog  *BodyCatalog
	id       [16]byte
	sequence uint64
}

// CheckGenerationRetirement只检查临时pin，不撤根或授予磁盘退休资格。
func (c *BodyCatalog) CheckGenerationRetirement(root BodyProtection) error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p, err := c.protectionLocked(root)
	if err != nil {
		return err
	}
	if p.kind != BodyRootGeneration {
		return ErrBodyCatalogHandle
	}
	if p.frozen || c.blocked {
		return ErrBodyCatalogHeld
	}
	for sequence, other := range c.protections {
		if sequence == root.sequence || other.kind < BodyPinBuild {
			continue
		}
		for _, id := range other.ids {
			if catalogContains(p.ids, id) {
				return ErrBodyCatalogHeld
			}
		}
	}
	return nil
}

// ReleaseGenerationRoot退休已耐久删除文件的generation根，释放其对正文段的引用。
// 与Protect(BodyRootGeneration)配对；幂等——句柄对应保护不存在时返回nil（已释放）。
// 仅接受未冻结的BodyRootGeneration句柄，冻结根须保留以维持GC不变式。
func (c *BodyCatalog) ReleaseGenerationRoot(h BodyProtection) error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if h.catalog != c || h.sequence == 0 {
		return ErrBodyCatalogHandle
	}
	p, ok := c.protections[h.sequence]
	if !ok {
		return nil // 幂等：根已释放。
	}
	if p.kind != BodyRootGeneration {
		return ErrBodyCatalogHandle
	}
	if p.frozen {
		return ErrBodyCatalogHeld
	}
	for _, id := range p.ids {
		if s, has := c.segments[id]; has {
			s.references--
		}
	}
	c.edges -= len(p.ids)
	delete(c.protections, h.sequence)
	return nil
}

// CompleteRebuild仅接受调用者的重建声明，不验证任何磁盘/事务/耐久事实。
func (c *BodyCatalog) CompleteRebuild() error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.blocked {
		return ErrBodyCatalogGCBlocked
	}
	c.rebuilding = false
	return nil
}
func (c *BodyCatalog) BlockGC() error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blocked = true
	return nil
}
func (c *BodyCatalog) BeginDelete(id [16]byte) (BodyDeleteTicket, error) {
	if !c.usable() {
		return BodyDeleteTicket{}, ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rebuilding || c.blocked {
		return BodyDeleteTicket{}, ErrBodyCatalogGCBlocked
	}
	s, ok := c.segments[id]
	if !ok || !s.sealed || s.deleting || s.deleted || s.references != 0 {
		return BodyDeleteTicket{}, ErrBodyCatalogUnavailable
	}
	sequence, err := c.nextLocked()
	if err != nil {
		return BodyDeleteTicket{}, err
	}
	s.deleting = true
	s.deleteSequence = sequence
	s.outcome = BodyDeletePending
	return BodyDeleteTicket{c, id, sequence}, nil
}

// FinishDelete只登记调用者的结果；失败/不明预约保持不可引用，不复用旧ID。
func (c *BodyCatalog) FinishDelete(ticket BodyDeleteTicket, outcome BodyDeleteOutcome) error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ticket.catalog != c || ticket.sequence == 0 {
		return ErrBodyCatalogHandle
	}
	s, ok := c.segments[ticket.id]
	if !ok || !s.deleting || s.deleteSequence != ticket.sequence || s.outcome != BodyDeletePending {
		return ErrBodyCatalogHandle
	}
	if outcome != BodyDeleteSucceeded && outcome != BodyDeleteFailed && outcome != BodyDeleteUnknown {
		return ErrBodyCatalogArgument
	}
	s.outcome = outcome
	if outcome == BodyDeleteSucceeded {
		s.deleted = true
		s.deleting = false
	} else {
		c.blocked = true
	}
	return nil
}
