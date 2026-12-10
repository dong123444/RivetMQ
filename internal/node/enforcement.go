package node

import (
	"context"
	"errors"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func (r *Runtime) reconcileSecurityEnforcements(ctx context.Context) error {
	runner := r.meta.Load()
	if runner == nil {
		return metaraft.ErrClosed
	}
	local, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPendingEnforcements})
	if err != nil {
		return err
	}
	if !local.Value.Found || len(local.Value.PendingEnforcements) > 64 {
		return errors.New("pending enforcement视图不完整或超过预算")
	}
	for _, record := range local.Value.PendingEnforcements {
		if err := record.Validate(); err != nil {
			return err
		}
		for _, target := range record.Targets {
			if target.Instance != securityInstance(r) || target.Stopped != nil {
				continue
			}
			for _, use := range []meta.AuthorityUse{meta.AuthorityManagement, meta.AuthorityData} {
				if !target.Requires(use) {
					continue
				}
				if installed := target.Installation(use); installed != nil && installed.SecurityEpoch >= record.SecurityEpoch && installed.ReadIndex >= record.CommitPosition.Index && (installed.SecurityEpoch != record.SecurityEpoch || installed.SecurityDigest == record.SecurityDigest) {
					continue
				}
				receipt, ok := r.latestInstallReceiptForUse(use)
				if !ok || receipt.SecurityEpoch < record.SecurityEpoch || receipt.ReadIndex < record.CommitPosition.Index || receipt.SecurityEpoch == record.SecurityEpoch && receipt.SecurityDigest != record.SecurityDigest {
					continue
				}
				cmd := meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID,
					Admin:                securityAdmin("service-install", target.Instance, fmt.Sprintf("确认安全变更 %s", record.ActionID)),
					RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: receipt}}
				cmd.Admin.ActionID = securityAction("service-install", target.Instance, string(record.ActionID), fmt.Sprintf("%d", use), fmt.Sprintf("%x", receipt.Nonce), fmt.Sprintf("%x", receipt.SecurityDigest))
				result, err := r.proposeMetaResult(ctx, cmd)
				if err != nil {
					return err
				}
				if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
					return fmt.Errorf("enforcement %s 安装确认被拒绝: %s", record.ActionID, result.Code)
				}
			}
		}
	}
	return nil
}

func (r *Runtime) latestInstallReceipt() (meta.ServiceInstallReceipt, bool) {
	return r.latestInstallReceiptForUse(meta.AuthorityManagement)
}

func (r *Runtime) latestInstallReceiptForUse(use meta.AuthorityUse) (meta.ServiceInstallReceipt, bool) {
	r.resourceMu.Lock()
	defer r.resourceMu.Unlock()
	if use != meta.AuthorityManagement && use != meta.AuthorityData {
		return meta.ServiceInstallReceipt{}, false
	}
	receipt, found := r.installAcks[fmt.Sprintf("%d", use)]
	return receipt.Clone(), found
}

var _ context.Context
