package auth

import (
	"errors"
	"time"
)

const (
	MaxCredentials             = 1024
	MaxRoles                   = 128
	MaxRolesPerCredential      = 32
	MaxGrantsPerRole           = 256
	MaxGrants                  = 4096
	MaxServiceInstances        = 4096
	MaxAuthorityResources      = 1024
	MaxSecurityBytes           = 8 << 20
	MaxAuthorityBytes          = 8 << 20
	MaxOpenWorkflows           = 64
	MaxPendingAuthority        = 1
	MaxWaitTickets             = 8192
	MaxWaitTicketsPerPartition = 1024
	MaxCoordinatorOperations   = 4
	MaxTTL                     = 5 * time.Second
)

// Limits 是进程内预算；值只能收紧固定上限。
type Limits struct {
	TTL                     time.Duration
	Credentials             int
	Roles                   int
	RolesPerCredential      int
	GrantsPerRole           int
	Grants                  int
	ServiceInstances        int
	AuthorityResources      int
	SecurityBytes           int
	AuthorityBytes          int
	OpenWorkflows           int
	WaitTickets             int
	WaitTicketsPerPartition int
}

// DefaultLimits 返回协议固定默认预算。
func DefaultLimits() Limits {
	return Limits{
		TTL: MaxTTL, Credentials: MaxCredentials, Roles: MaxRoles,
		RolesPerCredential: MaxRolesPerCredential, GrantsPerRole: MaxGrantsPerRole,
		Grants: MaxGrants, ServiceInstances: MaxServiceInstances,
		AuthorityResources: MaxAuthorityResources, SecurityBytes: MaxSecurityBytes,
		AuthorityBytes: MaxAuthorityBytes, OpenWorkflows: MaxOpenWorkflows,
		WaitTickets: MaxWaitTickets, WaitTicketsPerPartition: MaxWaitTicketsPerPartition,
	}
}

// Validate 拒绝非正预算及超过协议硬上限的配置。
func (l Limits) Validate() error {
	maxima := []struct {
		name string
		got  int
		max  int
	}{
		{"credentials", l.Credentials, MaxCredentials}, {"roles", l.Roles, MaxRoles},
		{"roles per credential", l.RolesPerCredential, MaxRolesPerCredential},
		{"grants per role", l.GrantsPerRole, MaxGrantsPerRole}, {"grants", l.Grants, MaxGrants},
		{"service instances", l.ServiceInstances, MaxServiceInstances},
		{"authority resources", l.AuthorityResources, MaxAuthorityResources},
		{"security bytes", l.SecurityBytes, MaxSecurityBytes}, {"authority bytes", l.AuthorityBytes, MaxAuthorityBytes},
		{"open workflows", l.OpenWorkflows, MaxOpenWorkflows}, {"wait tickets", l.WaitTickets, MaxWaitTickets},
		{"wait tickets per partition", l.WaitTicketsPerPartition, MaxWaitTicketsPerPartition},
	}
	if l.TTL <= 0 || l.TTL > MaxTTL {
		return errors.New("安全 TTL 必须为正数且不超过 5 秒")
	}
	for _, limit := range maxima {
		if limit.got <= 0 || limit.got > limit.max {
			return errors.New("auth 预算无效或超过固定上限: " + limit.name)
		}
	}
	return nil
}
