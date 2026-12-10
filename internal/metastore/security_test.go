package metastore

import (
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bbolt "go.etcd.io/bbolt"
	"path/filepath"
	"testing"
)

func TestSecurityAuthSnapshotOwnerBindingsAreCanonicalIndependentSets(t *testing.T) {
	role := meta.RoleRecord{ID: "role-a", Revision: 1}
	cred := meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: "principal", Roles: []meta.RoleID{"role-a"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	digest, err := meta.SecurityContentDigest([]meta.CredentialRecord{cred}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	s := AuthSnapshot{ClusterUID: "c", Security: meta.SecurityState{Initialized: true, Epoch: 1, Digest: digest}, Credentials: []meta.CredentialRecord{cred}, Roles: []meta.RoleRecord{role}, Instance: meta.ServiceInstanceRecord{ClusterUID: "c", ID: meta.ServiceInstanceID{NodeUID: "n", BootID: [16]byte{1}}, PublicKey: [32]byte{1}, RegisteredPosition: queue.Position{Index: 1}}, Resources: []AuthResource{{QueueUID: "q", Found: true, LifecycleEpoch: 1, Mode: queue.ModeActive, OwnerGroups: []queue.OwnerGroupUID{"owner-a", "owner-z"}, Bindings: []OwnerBinding{{PartitionUID: "p-a", OwnerGroupUID: "owner-z"}, {PartitionUID: "p-z", OwnerGroupUID: "owner-a"}}}}}
	s.Instance.ID.ServiceEpoch = 1
	s.Instance.RegisteredPosition = queue.Position{Index: 2}
	s.Claim = meta.ServiceClaim{ClusterUID: s.ClusterUID, MetaGroupUID: "m", Instance: s.Instance.ID, PublicKey: s.Instance.PublicKey, ActionID: "binding-claim", Position: queue.Position{Index: 1}}
	s.Use = meta.AuthorityManagement
	s.ServiceSession = &meta.ServiceSessionRecord{ClusterUID: s.ClusterUID, NodeUID: s.Instance.ID.NodeUID, Epoch: 1, Instance: s.Instance.ID, PublicKey: s.Instance.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: s.Claim.ActionID, ClaimPosition: s.Claim.Position}
	if err := s.Validate(); err != nil {
		t.Fatalf("complete one-to-one canonical bindings rejected: %v", err)
	}
	s.Resources[0].Bindings = s.Resources[0].Bindings[:1]
	if err := s.Validate(); err == nil {
		t.Fatal("incomplete owner binding coverage accepted")
	}
}

func TestSecurityStoreValidatorRejectsEmptyOrRewrittenFrozenTargetsAtomically(t *testing.T) {
	for _, name := range []string{"empty new coverage", "deleted historical target"} {
		t.Run(name, func(t *testing.T) { assertFrozenCoverageForgery(t, name == "deleted historical target") })
	}
}

func TestAuthorityFieldOnlyAllowedForAuthSnapshot(t *testing.T) {
	q := Query{Kind: QueryNode, NodeUID: "n", Authority: &AuthorityQuery{Instance: meta.ServiceInstanceID{NodeUID: "n", BootID: [16]byte{1}}, PublicKey: [32]byte{1}}}
	if err := q.Validate(); err == nil {
		t.Fatal("ordinary query accepted hidden Authority target")
	}
}

func TestSecurityQueryFactoryRejectsDuplicateAuthorityQueueUIDs(t *testing.T) {
	q := AuthorityQuery{Instance: meta.ServiceInstanceID{NodeUID: "n", BootID: [16]byte{1}}, PublicKey: [32]byte{1}, QueueUIDs: []queue.QueueUID{"q", "q"}}
	if err := (Query{Kind: QueryAuthSnapshot, Authority: &q}).Validate(); err == nil {
		t.Fatal("duplicate QueueUIDs accepted")
	}
}

func TestSecurityValidatorChecksServiceAckCoverageAndFutureReceiptEvenWithoutWorkflowWrites(t *testing.T) {
	for _, tc := range []struct {
		name            string
		install, future bool
	}{
		{name: "stop must advance pending enforcement"},
		{name: "stop read index cannot be future", future: true},
		{name: "install indexes cannot be future", install: true, future: true},
	} {
		t.Run(tc.name, func(t *testing.T) { assertServiceAckForgery(t, tc.install, tc.future) })
	}
}

func TestSecurityValidatorRejectsUnregisteredOrFuturePolicyObservation(t *testing.T) {
	for _, tc := range []struct{ name, mode string }{
		{"unregistered self-signed non-voter", "unregistered"},
		{"meta read index in future", "future"},
		{"late historical v2 observation after queue v3", "late"},
	} {
		t.Run(tc.name, func(t *testing.T) { assertPolicyObservationForgery(t, tc.mode) })
	}
}

func TestSecurityValidatorRejectsLastAdminAndForeignClusterRoleCandidates(t *testing.T) {
	for _, tc := range []struct {
		name       string
		foreign    bool
		missingRef bool
	}{
		{name: "revoke last active cluster administrator"},
		{name: "grant role for foreign cluster", foreign: true},
		{name: "credential references missing candidate role", missingRef: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := bbolt.Open(filepath.Join(t.TempDir(), "security-candidate-invariants.db"), 0600, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			adminRole := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}}
			workerRole := meta.RoleRecord{ID: "worker", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}}
			credential := meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
			roles := []meta.RoleRecord{adminRole, workerRole}
			credentials := []meta.CredentialRecord{credential}
			initialDigest, err := meta.SecurityContentDigest(credentials, roles)
			if err != nil {
				t.Fatal(err)
			}
			initialSecurity := meta.SecurityState{Initialized: true, Epoch: 1, Digest: initialDigest}
			if err := db.Update(func(tx *bbolt.Tx) error {
				for _, name := range fixedStateBuckets {
					if _, e := tx.CreateBucket(name); e != nil {
						return e
					}
				}
				logical := meta.StateMeta{FormatVersion: 1, ClusterUID: "cluster", MetaGroupUID: "meta", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 2}}
				if e := putStateValue(tx.Bucket(bucketLogicalMeta), stateHeaderKey, logical); e != nil {
					return e
				}
				if e := putStateValue(tx.Bucket(bucketSecurity), stateHeaderKey, initialSecurity); e != nil {
					return e
				}
				if e := putStateValue(tx.Bucket(bucketEpochs), epochKey(1), meta.EpochRecord{Epoch: 1, Digest: initialDigest, Position: queue.Position{Index: 1}}); e != nil {
					return e
				}
				for _, r := range roles {
					if e := putStateValue(tx.Bucket(bucketRoles), []byte(r.ID), r); e != nil {
						return e
					}
				}
				return putStateValue(tx.Bucket(bucketCredentials), []byte(credential.ID), credential)
			}); err != nil {
				t.Fatal(err)
			}

			nextSecurity := initialSecurity
			nextSecurity.Epoch = 2
			batch := meta.MutationBatch{}
			audit := meta.AuditRecord{Context: meta.AdminContext{ActionID: "security-candidate"}, Result: meta.Result{Code: meta.CodeApplied}}
			if tc.foreign {
				nextRole := workerRole.Clone()
				nextRole.Revision = 2
				nextRole.Grants[0].Resource.ClusterUID = "foreign-cluster"
				audit.Kind = meta.CmdUpsertRole
				audit.BeforeSecurity = &initialSecurity
				audit.BeforeRole = &workerRole
				audit.AfterRole = &nextRole
				batch.RoleWrites = []meta.RoleRecord{nextRole}
			} else if tc.missingRef {
				nextCredential := credential.Clone()
				nextCredential.Roles = []meta.RoleID{"root", "zz-missing"}
				nextCredential.Revision = 2
				nextCredential.SecurityEpoch = 2
				audit.Kind = meta.CmdReplaceCredentialRoles
				audit.BeforeSecurity = &initialSecurity
				audit.BeforeCredential = &credential
				audit.AfterCredential = &nextCredential
				batch.CredentialWrites = []meta.CredentialRecord{nextCredential}
			} else {
				nextCredential := credential.Clone()
				nextCredential.Status = meta.CredentialRevoked
				nextCredential.Revision = 2
				nextCredential.SecurityEpoch = 2
				audit.Kind = meta.CmdRevokeCredential
				audit.BeforeSecurity = &initialSecurity
				audit.BeforeCredential = &credential
				audit.AfterCredential = &nextCredential
				batch.CredentialWrites = []meta.CredentialRecord{nextCredential}
			}
			var nextCredentials []meta.CredentialRecord
			var nextRoles []meta.RoleRecord
			if len(batch.CredentialWrites) != 0 {
				nextCredentials = batch.CredentialWrites
				nextRoles = roles
			} else {
				nextCredentials = credentials
				nextRoles = []meta.RoleRecord{adminRole, batch.RoleWrites[0]}
			}
			nextSecurity.Digest, err = meta.SecurityContentDigest(nextCredentials, nextRoles)
			if err != nil {
				t.Fatal(err)
			}
			epoch := meta.EpochRecord{Epoch: 2, Digest: nextSecurity.Digest, Position: queue.Position{Index: 3}}
			audit.AfterSecurity = &nextSecurity
			batch.SecurityWrite = &nextSecurity
			batch.EpochWrites = []meta.EpochRecord{epoch}
			batch.AuditWrites = []meta.AuditRecord{audit}
			batch.ActionWrites = []meta.ActionReceipt{{ActionID: audit.Context.ActionID, AuditSequence: 1, Fingerprint: [32]byte{1}, FirstResult: audit.Result}}
			err = db.Update(func(tx *bbolt.Tx) error {
				view := newBoltReadView(tx)
				return validateSecurityMutation(tx, view, batch, 3)
			})
			if err == nil {
				t.Fatal("独立validator接受了最后管理员撤销或 foreign-cluster grant")
			}
		})
	}
}

func TestSecurityRecoveryRejectsEnforcementStopWithoutMatchingServiceReceipt(t *testing.T) {
	assertSecurityRecoveryStopMismatch(t)
}
