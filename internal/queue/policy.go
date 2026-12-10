package queue

import "time"

const defaultRetryAlgorithm = "exponential_equal_jitter_v1"

type TaskPolicySnapshot struct {
	PolicyVersion           uint64
	MaxDeliveryAttempts     uint32
	LeaseDuration           time.Duration
	RetryAlgorithm          string
	RetryBaseDelay          time.Duration
	RetryMultiplier         uint32
	RetryMaxDelay           time.Duration
	TerminalResultRetention time.Duration
	RedriveCooldown         time.Duration
	MaxMessageBytes         uint32
}

func DefaultTaskPolicy(version uint64) TaskPolicySnapshot {
	return TaskPolicySnapshot{
		PolicyVersion:           version,
		MaxDeliveryAttempts:     11,
		LeaseDuration:           30 * time.Second,
		RetryAlgorithm:          defaultRetryAlgorithm,
		RetryBaseDelay:          time.Second,
		RetryMultiplier:         2,
		RetryMaxDelay:           5 * time.Minute,
		TerminalResultRetention: 10 * time.Minute,
		RedriveCooldown:         5 * time.Minute,
		MaxMessageBytes:         256 * 1024,
	}
}

func (p TaskPolicySnapshot) Validate() error {
	switch {
	case p.PolicyVersion == 0:
		return policyError("策略版本必须大于零")
	case p.MaxDeliveryAttempts == 0:
		return policyError("最大投递次数必须大于零")
	case p.LeaseDuration < 5*time.Second || p.LeaseDuration > time.Hour:
		return policyError("租约时长必须在 5 秒到 1 小时之间")
	case p.RetryAlgorithm != defaultRetryAlgorithm:
		return policyError("未知重试算法")
	case p.RetryMultiplier == 0:
		return policyError("重试乘数必须大于零")
	case p.RetryBaseDelay <= 0:
		return policyError("重试基础延迟必须大于零")
	case p.RetryMaxDelay <= 0:
		return policyError("重试最大延迟必须大于零")
	case p.RetryMaxDelay < p.RetryBaseDelay:
		return policyError("重试最大延迟不能小于基础延迟")
	case p.TerminalResultRetention <= 0:
		return policyError("终态结果保留期必须大于零")
	case p.RedriveCooldown < 0 || p.RedriveCooldown > 24*time.Hour:
		return policyError("重新投递冷却期必须在 0 到 24 小时之间")
	case p.MaxMessageBytes == 0:
		return policyError("最大消息字节数必须大于零")
	default:
		return nil
	}
}

type validationError string

func (e validationError) Error() string { return string(e) }

func policyError(message string) error { return validationError(message) }
